"""Read-only SL1 recovery proposal. Deliberately contains no database repair mode."""
import argparse
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import re

from sqlalchemy import text
from boq_slab_retrieval_trace import require, trace, verified_connection

KEY = 'master_structural_register'
TARGETS = {'Ground Floor': Decimal('170'), 'First Floor': Decimal('414')}
ALIASES = {'Ground Floor': {'groundfloor', 'gf'}, 'First Floor': {'firstfloor', '1stfloor', 'ff'}}


def normalized(value):
    return re.sub(r'[^a-z0-9]', '', str(value or '').casefold())


def positive(value):
    try:
        number = Decimal(str(value))
        return number if number.is_finite() and number > 0 else None
    except (InvalidOperation, TypeError, ValueError):
        return None


def encoded(value):
    return json.dumps(value, sort_keys=True, default=str, indent=2).encode('utf-8')


def digest(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def write_exclusive(path, value):
    path = Path(path).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = encoded(value)
    with os.fdopen(os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'wb') as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    require(path.read_bytes() == payload, 'Backup/preview read-back failed.')
    return dict(path=str(path), sha256=hashlib.sha256(payload).hexdigest())


def parse_diagnostic(path):
    raw = Path(path).read_text(encoding='utf-8-sig')
    decoder = json.JSONDecoder()
    objects = []
    cursor = 0
    while True:
        start = raw.find('{', cursor)
        if start < 0:
            break
        try:
            value, consumed = decoder.raw_decode(raw[start:])
        except json.JSONDecodeError:
            cursor = start + 1
            continue
        if isinstance(value, dict) and all(key in value for key in ('project','block','registries','sources','saved_costs')):
            return value, hashlib.sha256(raw.encode('utf-8')).hexdigest()
        objects.append(value)
        cursor = start + consumed
    masters = [value for value in objects if isinstance(value,dict) and value.get('kind')=='suspended_slab' and isinstance(value.get('id'),str)]
    arrays = {}
    for key in ('sources','saved_costs'):
        match = re.search(r'"' + key + r'"\s*:\s*\[', raw)
        require(match is not None, 'Diagnostic excerpt must include sources and saved_costs.')
        value, _ = decoder.raw_decode(raw[match.end()-1:])
        require(isinstance(value,list), 'Invalid diagnostic excerpt array.')
        arrays[key] = value
    require(masters, 'No identifiable suspended-slab masters in the supplied excerpt.')
    return dict(format='diagnostic_excerpt', master_slabs=masters, **arrays), hashlib.sha256(raw.encode('utf-8')).hexdigest()


def evidence_masters(evidence):
    if evidence.get('format') == 'diagnostic_excerpt':
        return evidence['master_slabs']
    return [item for registry in evidence['registries'] for item in registry.get('master_slabs',[])]


def matches_observed_master(current, observed):
    # The excerpt omits history and registry identity. Require an exact match on every
    # supplied capture/association field; live owner/registry identity is checked separately.
    fields = ('id','kind','reference','retired','members','levels','base','overrides','calc_levels')
    return all(current.get(field) == observed.get(field) for field in fields)


def occurrence(item, lid):
    return not item.get('retired') and item.get('levels', {}).get(lid, bool(item.get('members', {}).get(lid)))


def source_dimensions(member, lid, records, nodes):
    if not member:
        return {}, None
    owned = [r for r in records if str(r['node_id']) == lid or str(nodes.get(r['node_id'], {}).get('parent_id')) == lid]
    if member == 'layout:slab':
        layouts = [r for r in owned if 'superstructure_capture' in r['data']]
        if len(layouts) != 1:
            return {}, 'Saved layout:slab does not resolve to exactly one owned source.'
        capture = layouts[0]['data']['superstructure_capture']
        return dict(dict(area_m2=capture.get('slab_area_m2'), thickness_mm=capture.get('slab_thickness_mm')), **(capture.get('slab_schedule') or {})), None
    parts = member.split(':')
    if len(parts) == 4 and parts[0] == 'section' and parts[1].isdigit() and parts[3].isdigit():
        matches = [r for r in owned if r['id'] == int(parts[1])]
        if len(matches) == 1:
            record = matches[0]
            # Inherited/ambiguous section resolution needs an independent review, never a guessed source.
            sections = [s for s in record['data'].get('sections', []) if str(s.get('id')) == parts[2]]
            if len(sections) == 1 and not record.get('inherits_id'):
                section = sections[0]
                if int(parts[3]) < int(section.get('count', 1)):
                    dimensions = dict(section, **(section.get('structural_members') or {}).get(parts[3], {}))
                    if dimensions.get('thickness_mm') in (None, '') and not dimensions.get('height_reference'):
                        dimensions['thickness_mm'] = dimensions.get('height_mm')
                    return dimensions, None
    return {}, 'Saved source member is unavailable or requires verified inheritance resolution: ' + member


def plan_recovery(report, records, evidence):
    blockers = []
    manual = []
    project = report['project']
    block = report['block']
    nodes = {r['id']: r for r in report['nodes']}
    registries = [r for r in records if r['node_id'] == block['id'] and 'level_heights' in r['data']]
    result = dict(status='HOLD - PREVIEW ONLY; APPROVAL REQUIRED', project=project, block=block,
                  blockers=blockers, manual_confirmation=manual, targets=[], proposed_registry=None,
                  costs='PRESERVE EXACTLY; NO RECOSTING', execution_available=False)
    if len(registries) != 1:
        blockers.append('Exactly one owned Block Level Heights registry is required.')
        return result
    registry = registries[0]
    original = registry['data']
    index = original.get(KEY, {'items': []})
    proposed = deepcopy(index)
    heights = original['level_heights'].get('levels', {})
    observed = evidence_masters(evidence)
    if evidence.get('format') == 'diagnostic_excerpt':
        result['evidence_scope'] = 'Partial supplied diagnostic; production identity, registered names and registry revision must come from this live read-only snapshot.'
        live_rows = {row['id']:row for group in ('sources','saved_costs') for row in report[group]}
        for group in ('sources','saved_costs'):
            for row in evidence[group]:
                live = live_rows.get(row['id'])
                if row.get('parent_id') != block['id'] or live is None or any(row.get(key)!=live.get(key) for key in ('node_id','revision')):
                    blockers.append('Diagnostic excerpt source/cost context or revision differs from the current verified snapshot: '+str(row['id']))
    else:
        if evidence['project'] != project or evidence['block']['id'] != block['id']:
            blockers.append('Diagnostic project/owner/block does not match the verified live context.')
        signature = lambda value: sorted((row['id'],row['node_id'],row['revision']) for group in ('registries','sources','saved_costs') for row in value[group])
        if signature(evidence) != signature(report):
            blockers.append('Diagnostic revisions differ from the current read-only snapshot; obtain and review a fresh diagnostic.')
    restorations = {}
    for floor, target in TARGETS.items():
        matches = []
        for node in nodes.values():
            if node['node_type'] != 'level' or node['parent_id'] != block['id']:
                continue
            entry = heights.get(str(node['id']), {})
            name = entry.get('level_name') or node['name']
            if normalized(name) in ALIASES[floor]:
                matches.append((node, entry))
        if len(matches) != 1:
            blockers.append(floor + ': registered name does not identify exactly one level.')
            continue
        node, vertical = matches[0]
        lid = str(node['id'])
        if vertical.get('inactive_structure') or vertical.get('node_id', node['id']) != node['id'] or vertical.get('level_kind','storey')!='storey' or any(word in normalized(node['name']) for word in ('roof','plinth')):
            blockers.append(floor + ': inactive or inconsistent registered node association.')
            continue
        candidates = []
        for item in index['items']:
            if item.get('kind') != 'suspended_slab':
                continue
            for version in [item] + list(reversed(item.get('association_history', []))):
                reference = version.get('member_references', {}).get(lid, version.get('reference', item.get('reference')))
                exact_observed_capture = version is item and any(matches_observed_master(item,record) and positive(record.get('overrides',{}).get(lid,{}).get('area_m2'))==target for record in observed)
                if normalized(reference) != 'sl1' or not (occurrence(version,lid) or exact_observed_capture):
                    continue
                source, source_error = source_dimensions(version.get('members', {}).get(lid), lid, records, nodes)
                dims = dict(source or version.get('base', {}), **version.get('overrides', {}).get(lid, {}))
                if positive(dims.get('area_m2')) == target:
                    candidates.append((item, version, dims, source_error))
                    break
        if len(candidates) != 1:
            blockers.append(floor + ': SL1 area ' + str(target) + ' must match one exact evidenced Master ID; no label-only reactivation.')
            continue
        item, version, dimensions, source_error = candidates[0]
        if not any(matches_observed_master(item,record) for record in observed):
            blockers.append(floor + ': the exact selected Master capture/association preimage differs from supplied evidence.')
            continue
        if source_error:
            blockers.append(floor + ': ' + source_error)
            continue
        destination = next(row for row in proposed['items'] if row['id'] == item['id'])
        historical_member = version.get('members', {}).get(lid)
        current_member = item.get('members', {}).get(lid)
        if current_member and current_member != historical_member:
            blockers.append(floor + ': current and historical source identities disagree.')
            continue
        if historical_member and any(other['id'] != item['id'] and other.get('members', {}).get(lid) == historical_member for other in index['items']):
            blockers.append(floor + ': another Master claims the same source; reconcile explicitly.')
            continue
        live_area = positive(item.get('overrides', {}).get(lid, {}).get('area_m2'))
        if live_area is not None and live_area != target:
            blockers.append(floor + ': existing area conflicts with the requested recovery; no overwrite proposed.')
            continue
        destination.setdefault('levels', {})[lid] = True
        if historical_member:
            destination.setdefault('members', {})[lid] = historical_member
        destination.setdefault('overrides', {}).setdefault(lid, {})['area_m2'] = str(target)
        thicknesses = []
        for origin, raw in [('matched capture', dimensions.get('thickness_mm')), ('registered level', vertical.get('slab_thickness_mm')),
                            ('current override', item.get('overrides', {}).get(lid, {}).get('thickness_mm'))]:
            value = positive(raw)
            if value is not None:
                thicknesses.append(dict(origin=origin, value=str(value)))
        unique = {Decimal(v['value']) for v in thicknesses}
        if len(unique) == 1:
            thickness = str(next(iter(unique)))
            destination['overrides'][lid]['thickness_mm'] = thickness
        else:
            thickness = None
            manual.append(dict(level_id=node['id'], level=floor, field='thickness_mm', reason='Conflicting existing values' if unique else 'No verified existing value', candidates=thicknesses))
        restorations.setdefault(item['id'], set()).add(lid)
        result['targets'].append(dict(level_id=node['id'], level=floor, master_id=item['id'], reference='SL1', evidence='Exact supplied Master ID and captured dimensions, rechecked against the live owned preimage',
                                      area_m2=str(target), thickness_mm=thickness, thickness_provenance=thicknesses,
                                      was_retired=bool(item.get('retired')), original_member=current_member,
                                      proposed_member=historical_member, calc_levels=deepcopy(item.get('calc_levels', {}))))
    for master_id, lids in restorations.items():
        before = next(item for item in index['items'] if item['id'] == master_id)
        after = next(item for item in proposed['items'] if item['id'] == master_id)
        if before.get('retired'):
            other_enabled = [key for key, value in before.get('levels', {}).items() if value and key not in lids]
            if other_enabled:
                blockers.append(master_id + ': unretiring would expose other levels; no blanket reactivation proposed.')
            else:
                after['retired'] = False
        require(after.get('calc_levels', {}) == before.get('calc_levels', {}), 'Calc preservation failure.')
        for field in ('members','levels','overrides','connections','member_references','level_structures','footing_intersections'):
            require({k:v for k,v in after.get(field, {}).items() if k not in lids} == {k:v for k,v in before.get(field, {}).items() if k not in lids}, 'Unselected-level preservation failure.')
    if not blockers and len(result['targets']) == 2:
        result['proposed_registry'] = dict(geometry_id=registry['id'], revision=registry['revision'],
            before_sha256=digest(index), after_sha256=digest(proposed), before=index, after=proposed)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project-id', type=int, required=True)
    parser.add_argument('--block-id', type=int, required=True)
    parser.add_argument('--diagnostic', required=True, help='Actual production diagnostic output; never invented evidence.')
    parser.add_argument('--backup', required=True, help='New private backup filename; existing files are never overwritten.')
    parser.add_argument('--preview', required=True, help='New proposal filename. This is not an execution plan.')
    args = parser.parse_args()
    require(Path(args.backup).resolve() != Path(args.preview).resolve(), 'Use distinct backup and preview paths.')
    require(not Path(args.backup).exists() and not Path(args.preview).exists(), 'Choose new backup and preview paths.')
    evidence, evidence_hash = parse_diagnostic(args.diagnostic)
    with verified_connection() as connection:
        report = trace(connection, args.project_id, args.block_id)
        scope = dict(pid=args.project_id, uid=report['project']['user_id'])
        records = [dict(row) for row in connection.execute(text('SELECT * FROM protrade_boq_geometry WHERE project_id=:pid AND user_id=:uid ORDER BY id'), scope).mappings()]
        costs = [dict(row) for row in connection.execute(text('SELECT * FROM protrade_project_cost_item WHERE project_id=:pid AND user_id=:uid ORDER BY id'), scope).mappings()]
        backup = dict(project=report['project'], block=report['block'], nodes=report['nodes'], geometry=records, costs=costs,
                      captured_at=datetime.now(timezone.utc).isoformat(), transaction='READ ONLY / REPEATABLE READ', diagnostic_sha256=evidence_hash)
        receipt = write_exclusive(args.backup, backup)
        proposal = plan_recovery(report, records, evidence)
        proposal['backup'] = receipt
        proposal['diagnostic_sha256'] = evidence_hash
        preview = write_exclusive(args.preview, proposal)
        print(json.dumps(dict(status=proposal['status'], preview=preview, backup=receipt,
                              targets=proposal['targets'], blockers=proposal['blockers'], manual_confirmation=proposal['manual_confirmation']), indent=2))
        print('NO PRODUCTION REPAIR EXECUTED. EXECUTION REMAINS ON HOLD.')


if __name__ == '__main__':
    main()
