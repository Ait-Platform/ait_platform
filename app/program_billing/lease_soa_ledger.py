"""Read-only PM tenant-account ledger. Signed rand amounts, no materialisation."""
from decimal import Decimal,InvalidOperation
from flask import abort
from sqlalchemy import text,inspect
from app.extensions import db
from .lease_soa_dates import effective_date


def is_opening_entry(row):
    return (row.get('kind') in ('opening_balance', 'opening_adjustment') or
            (row.get('description') or '').strip().lower() == 'opening balance')


def source_kind(row):
    """Identify source-linked Rent, Deposit, or METSOA transactions whose amounts come from external sources."""
    notes = str(row.get('posting_notes') or '').strip()
    fixed_type = str(row.get('fixed_charge_type') or '').strip().lower()
    desc_low = str(row.get('description') or '').strip().lower()
    if notes.startswith(('PMMETSOAREG:', 'PMMETSOA:')) or fixed_type == 'utilities':
        return 'metsoa'
    if notes.startswith('PMDEPOSIT:') or desc_low == 'security deposit':
        return 'deposit'
    if row.get('rent_schedule_id') is not None or fixed_type == 'rent' or notes.startswith('PMRENT:'):
        return 'rent'
    return None


def transactions(tenant_id):
    catalog=inspect(db.session.connection())
    required={'id','tenant_id','txn_date','description','kind','amount'}
    columns={row['name'] for row in catalog.get_columns('bil_tenant_ledger')} if catalog.has_table('bil_tenant_ledger') else set()
    if not required<=columns:
        abort(503,description='The existing PM tenant ledger schema is unavailable. No financial changes were made.')
    # Existing PM SOA convention: stored signed rand amounts, not shared debtor cents.
    extras=",ref" if 'ref' in columns else ',NULL AS ref'
    extras+=",posting_notes" if 'posting_notes' in columns else ',NULL AS posting_notes'
    extras+=",rent_schedule_id" if 'rent_schedule_id' in columns else ',NULL AS rent_schedule_id'
    extras+=",fixed_charge_type" if 'fixed_charge_type' in columns else ',NULL AS fixed_charge_type'
    audit={'correction_of','correction_role','correction_actor','correction_recorded_at','correction_reason'}<=columns
    if audit:
        extras+=",correction_of,correction_role,correction_actor,correction_recorded_at,correction_reason"
        extras+=",EXISTS(SELECT 1 FROM bil_tenant_ledger c WHERE c.correction_of=bil_tenant_ledger.id) AS corrected"
        extras+=",(SELECT s.ref FROM bil_tenant_ledger s WHERE s.id=bil_tenant_ledger.correction_of AND s.tenant_id=bil_tenant_ledger.tenant_id) AS original_ref"
    else:
        extras+=",NULL AS correction_of,NULL AS correction_role,NULL AS correction_actor,NULL AS correction_recorded_at,NULL AS correction_reason,false AS corrected,NULL AS original_ref"
    rows=db.session.execute(text('''SELECT id,txn_date,description,kind,amount'''+extras+'''
        FROM bil_tenant_ledger WHERE tenant_id=:t
        ORDER BY txn_date ASC NULLS LAST,
                 CASE WHEN kind IN ('opening_balance','opening_adjustment') OR lower(btrim(description))='opening balance' THEN 0 ELSE 1 END ASC,
                 id ASC'''),dict(t=tenant_id)).mappings()
    from . import lease_soa_finalisation as finalisation
    lock_state=finalisation.locked_state(tenant_id)
    balance=Decimal('0.00');result=[]
    for row in rows:
        try:
            amount=Decimal(str(row['amount']))
            if not amount.is_finite():raise InvalidOperation()
        except (InvalidOperation,ValueError,TypeError):
            abort(503,description='A PM ledger amount is invalid. The account cannot be totalled safely; no records were changed.')
        balance+=amount
        description='Reversal' if row['correction_role']=='reversal' or row['kind']=='correction_reversal' else 'Opening Balance' if row['kind']=='opening_adjustment' else row['description']
        reference=row['ref'] or ''
        if reference.startswith('PMPOST:'):reference=reference.partition(' | ')[2]
        row_dict=dict(row)
        result.append(dict(row_dict,display_date=effective_date(row['txn_date']),
            display_description=description,display_reference=reference,
            is_opening=is_opening_entry(row_dict),
            source_kind=source_kind(row_dict),
            locked=finalisation.is_locked(tenant_id,row_dict,state=lock_state),
            debit=amount if amount>0 else Decimal('0.00'),
            credit=-amount if amount<0 else Decimal('0.00'),balance=balance))
    return result
