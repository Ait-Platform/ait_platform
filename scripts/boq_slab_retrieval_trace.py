"""Identity-guarded, read-only slab source trace. No Flask startup or calculators."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool


def require(condition, message):
    if not condition:
        raise ValueError(message)


def protocol():
    rules = (Path(__file__).resolve().parents[1] / 'AGENT.md').read_text(encoding='utf-8')
    section = rules.split('## AIT Production Database', 1)[1].split('### SQL editor', 1)[0]
    return {key.strip(): value.strip().strip('`') for key, value in
            re.findall(r'^\| ([^|]+) \| ([^|]+) \|$', section, re.M)}


def pick(value, names):
    return {key: value[key] for key in names if key in value}


def trace(connection, project_id, block_id):
    project = dict(connection.execute(text("""SELECT p.id,p.user_id,p.shop_id
        FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id
        WHERE p.id=:pid"""), dict(pid=project_id)).mappings().one())
    scope = dict(pid=project_id, uid=project['user_id'], bid=block_id)
    block = dict(connection.execute(text("""SELECT id,name FROM protrade_project_node
        WHERE id=:bid AND project_id=:pid AND user_id=:uid AND node_type='block'"""), scope).mappings().one())
    nodes = [dict(row) for row in connection.execute(text("""SELECT id,parent_id,node_type,name,component_category
        FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND
        (id=:bid OR parent_id=:bid OR parent_id IN (SELECT id FROM protrade_project_node
        WHERE project_id=:pid AND user_id=:uid AND parent_id=:bid AND node_type='level'))
        ORDER BY id"""), scope).mappings()]
    records = [dict(row) for row in connection.execute(text("""SELECT g.id,g.node_id,g.structural_id,
        g.inherits_id,g.revision,g.data-'basic_cost_history' AS data,n.node_type,n.name,n.parent_id
        FROM protrade_boq_geometry g JOIN protrade_project_node n ON n.id=g.node_id
        AND n.project_id=g.project_id AND n.user_id=g.user_id
        WHERE g.project_id=:pid AND g.user_id=:uid AND (n.id=:bid OR n.parent_id=:bid OR
        EXISTS(SELECT 1 FROM protrade_project_node l WHERE l.id=n.parent_id AND l.project_id=:pid
        AND l.user_id=:uid AND l.parent_id=:bid AND l.node_type='level')) ORDER BY g.id"""), scope).mappings()]
    dimensions = ('reference','area_m2','length_mm','width_mm','height_mm','thickness_mm',
                  'slab_area_m2','slab_thickness_mm','slab_area_override','slab_thickness_override',
                  'work_status','calc_enabled','source','key','shape','count','height_reference')
    report = dict(project=project, block=block, nodes=nodes, registries=[], sources=[], saved_costs=[])
    for record in records:
        data = record['data']
        identity = {key: record[key] for key in ('id','node_id','structural_id','inherits_id','revision','node_type','name','parent_id')}
        if 'level_heights' in data or 'master_structural_register' in data:
            slabs = [pick(item, ('id','kind','reference','retired','members','levels','base','overrides','calc_levels','member_references','association_history'))
                     for item in data.get('master_structural_register', {}).get('items', [])
                     if item.get('kind') in ('suspended_slab','ground_slab')]
            levels = {key: dict(pick(value, dimensions + ('node_id','name','level_number','registered_name','level_name','level_kind','inactive_structure','active','layout_source_node_id','measurement_source_node_id')), layout_snapshot=pick(value.get('layout_snapshot') or {}, dimensions)) for key,value in data.get('level_heights', {}).get('levels', {}).items()}
            report['registries'].append(dict(identity, has_level_heights='level_heights' in data, levels=levels, master_slabs=slabs))
        saved = data.get('basic_cost', {}).get('constituents', {}).get('suspended_slab')
        if saved:
            report['saved_costs'].append(dict(identity, constituent='suspended_slab', saved=pick(saved,
                ('amount_exact','saved_at','source_revisions','requires_regeneration','rows','overrides'))))
        capture = data.get('superstructure_capture')
        sections = data.get('sections', [])
        slab_source = data.get('structural_kind') in ('suspended_slab','ground_slab') or 'slab' in record['name'].casefold()
        if capture is not None or 'footprint' in data or slab_source:
            selected = dict(identity, keys=sorted(data), structural_kind=data.get('structural_kind'), measurement_type=data.get('measurement_type'))
            if capture is not None:
                selected['capture'] = dict(pick(capture, dimensions), slab_schedule=capture.get('slab_schedule'),
                    source_snapshot=pick(capture.get('source_snapshot') or {}, dimensions),
                    inheritance_disabled=capture.get('inheritance_disabled'))
            if 'footprint' in data:
                selected['footprint'] = data['footprint']
            if slab_source:
                selected['sections'] = [dict(pick(section, dimensions), id=section.get('id'),
                    structural_members=section.get('structural_members')) for section in sections]
                selected['heights'] = data.get('heights')
            report['sources'].append(selected)
    return report


@contextmanager
def verified_connection():
    expected = protocol()
    raw = os.environ.get('DATABASE_URL')
    require(bool(raw), 'Run only in the authenticated Render service shell using its assigned DATABASE_URL.')
    url = make_url(raw.replace('postgres://', 'postgresql://', 1))
    require(url.get_backend_name() == 'postgresql', 'PostgreSQL is required.')
    require((url.host, url.database, url.username, url.port or 5432) == (
        expected['Database hostname'], expected['Database name'], expected['Session/login user'], int(expected['Port'])),
        'Configured production identity mismatch; no application records queried.')
    options = str(url.query.get('options', '')) + ' -c default_transaction_read_only=on -c statement_timeout=15000'
    engine = create_engine(url, poolclass=NullPool, isolation_level="REPEATABLE READ", connect_args=dict(options=options))
    try:
        with engine.connect() as connection:
            try:
                driver = connection.connection.driver_connection.get_dsn_parameters()
                require(driver['host'] == url.host and int(driver['port']) == int(expected['Port']), 'Driver identity mismatch.')
                identity = dict(connection.execute(text("""SELECT current_database() AS database,
                    session_user AS login,current_user AS effective,current_setting('role') AS role,
                    current_schema() AS schema,inet_server_port() AS port,
                    current_setting('transaction_read_only') AS readonly""")).mappings().one())
                require(tuple(identity[key] for key in ('database','login','effective','role','schema','port','readonly')) == (
                    expected['Database name'], expected['Session/login user'], expected['Effective database role'],
                    expected['Active role'], expected['Schema'], int(expected['Port']), 'on'), 'Runtime identity mismatch.')
                print('PRODUCTION_IDENTITY_VERIFIED; TRANSACTION_READ_ONLY=on', flush=True)
                yield connection
            finally:
                connection.rollback()
    finally:
        engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project-id', type=int, required=True)
    parser.add_argument('--block-id', type=int, required=True)
    args = parser.parse_args()
    with verified_connection() as connection:
        print(json.dumps(trace(connection, args.project_id, args.block_id), default=str, indent=2))
        print('READ_ONLY_TRACE_COMPLETE; NO CALCULATIONS OR DATA CHANGES')


if __name__ == '__main__':
    main()
