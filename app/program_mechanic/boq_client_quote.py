"""Client projection of existing Composite Costing; never calculates or writes prices."""
from decimal import Decimal
import hashlib
import json


def apply(report, state, scope_type, scope_id, block_filter_id):
    from .boq_basic_costing import register_summary
    from .project_boq import fmt_money
    zero = Decimal(0)
    summaries = state['summaries']
    register = register_summary(state)
    blocks = []
    checks = []
    selected_levels = []
    selected_blocks = []
    def money(value):
        return Decimal(str(value or 0).replace(',', ''))
    for block in state['blocks']:
        if scope_type == 'block' and block['id'] != scope_id:
            continue
        if block_filter_id and block['id'] != block_filter_id:
            continue
        levels = [level for level in block['levels'] if scope_type != 'level' or level['id'] == scope_id]
        if scope_type == 'level' and not levels:
            continue
        selected_blocks.append(block['id'])
        rows = []
        for level in levels:
            selected_levels.append(level['id'])
            row = next(row for row in register if not row.get('unresolved') and row['level']['id'] == level['id'])
            rows.append(dict(level=level['name'], basic=row['basic'], additional=row['additional'], total=row['total']))
            expected = level['summary']['total_cost']
            if money(row['total']) != money(fmt_money(expected)):
                checks.append('Level {} (ID {}): saved register {} differs from hierarchy {}.'.format(level['name'], level['id'], row['total'], fmt_money(expected)))
            if row.get('outdated'):
                checks.append('Level {}: saved prices require review: {}.'.format(level['name'], ', '.join(row['outdated'])))
        if scope_type != 'level':
            direct = sum((c['total_cost'] for c in block['summary']['direct_components']), zero)
            if direct:
                rows.append(dict(level='Block costs', basic='', additional='', total=fmt_money(direct)))
            total = block['summary']['total_cost']
        else:
            total = sum((level['summary']['total_cost'] for level in levels), zero)
        blocks.append(dict(name=block['name'], rows=rows, total=fmt_money(total)))
    if scope_type == 'project' and not block_filter_id:
        direct = summaries['direct_components_total_cost']
        if direct:
            blocks.append(dict(name='Project costs', rows=[dict(level='Project costs', basic='', additional='', total=fmt_money(direct))], total=fmt_money(direct)))
        authoritative = summaries['project_total_cost']
    elif scope_type == 'level':
        authoritative = sum((summaries['level_by_id'][lid]['total_cost'] for lid in selected_levels), zero)
    else:
        authoritative = sum((summaries['block_by_id'][bid]['total_cost'] for bid in selected_blocks), zero)
    # Keep differences visible to the consultant, never add a balancing charge or modify prices.
    old_total = money(report['totals']['cost_2dp'])
    delta = old_total - money(fmt_money(authoritative))
    if delta:
        checks.append('Legacy Summary BOQ {} minus Composite Costing {} = {}. Review the ledger associations below before issuance.'.format(fmt_money(old_total), fmt_money(authoritative), fmt_money(delta)))
    ids = set()
    ledger_by_component = {}
    for line in state['cost_items']:
        if scope_type == 'block' and line.get('block_id') != scope_id: continue
        if scope_type == 'level' and line.get('level_id') != scope_id: continue
        if block_filter_id and line.get('block_id') != block_filter_id: continue
        cid = line.get('component_id')
        ledger_by_component.setdefault(cid, []).append(line)
        if cid not in summaries['component_by_id']:
            checks.append('Unassociated ledger line {}: component {}, level {}, amount {}.'.format(line.get('id'), cid, line.get('level_id'), fmt_money(money(line.get('amount_exact')))))
        if line.get('id') in ids:
            checks.append('Repeated ledger line ID {} requires review.'.format(line.get('id')))
        ids.add(line.get('id'))
    for component in summaries['components']:
        if scope_type == 'block' and component.get('block_id') != scope_id: continue
        if scope_type == 'level' and component.get('level_id') != scope_id: continue
        if block_filter_id and component.get('block_id') != block_filter_id: continue
        ledger = ledger_by_component.get(component['component_id'], [])
        ledger_total = sum((money(line.get('amount_exact')) for line in ledger), zero)
        if ledger_total != component['total_cost']:
            lines = ', '.join('{}={}'.format(line.get('id'), fmt_money(money(line.get('amount_exact')))) for line in ledger)
            checks.append('Component {} ({}): flat ledger {}, Composite {}. Ledger IDs/amounts: {}.'.format(component['component_id'], component['name'], fmt_money(ledger_total), fmt_money(component['total_cost']), lines or 'none'))
    displayed = sum((money(b['total']) for b in blocks), zero)
    if displayed != money(fmt_money(authoritative)):
        checks.append('Displayed block totals {} do not reconcile to Composite Costing {}.'.format(fmt_money(displayed), fmt_money(authoritative)))
    report.update(composite_quote=1, quote_blocks=blocks, quote_review=checks,
                  presentation_label='Client Quote', report_type_label='Client Quote')
    report['totals']['cost'] = fmt_money(authoritative)
    report['totals']['cost_2dp'] = str(money(fmt_money(authoritative)))
    # Bind every output action to this same saved-data projection. A stale selection must refresh.
    payload = {key: report[key] for key in ('project_id', 'project_name', 'issuer_name', 'issuer_address', 'issuer_phone', 'issuer_email', 'currency_code', 'currency_symbol', 'scope_type', 'scope_label', 'quote_blocks', 'quote_review', 'totals') if key in report}
    report['quote_fingerprint'] = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def validate(report, expected=None, issuing=False):
    from werkzeug.exceptions import Conflict
    if not report.get('composite_quote') or report.get('is_issued'):
        return
    if expected and expected != report['quote_fingerprint']:
        raise Conflict('Saved costing changed since this preview. Refresh BOQ Output and review the quotation before continuing.')
    if issuing and (report.get('quote_review') or report['totals'].get('incomplete_count')):
        raise Conflict('Review the internal costing reconciliation and outstanding items in BOQ Output before issuing or emailing this quotation.')
