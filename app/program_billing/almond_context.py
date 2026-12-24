"""Explicit Almond selection preference; no financial aliases, merges or data repairs."""
from sqlalchemy import text


def is_almond(session,property_id,manager_id):
    if str(property_id)!='26':return False
    name=session.execute(text('SELECT name FROM bil_property WHERE id=26 AND manager_id=:u AND is_archived=false'),dict(u=manager_id)).scalar_one_or_none()
    return ' '.join(str(name or '').casefold().split()) in ('almond','almond house')


def preferred_rows(session,property_id,manager_id,rows):
    if not is_almond(session,property_id,manager_id):return rows
    retained=[row for row in rows if str(row.get('customer_code') or row.get('account_number') or '').upper()=='MAR014' and 'marelise' in str(row.get('name','')).casefold() and not row.get('archived')]
    if len(retained)!=1:return rows
    # Keep the redundant account available for historical financial access.
    return retained+[row for row in rows if row['id']!=retained[0]['id']]


def preferred_draft_id(session,property_id,manager_id):
    if not is_almond(session,property_id,manager_id):return None
    tenants=session.execute(text("SELECT id,name,notes FROM bil_tenant t WHERE manager_id=:u AND to_jsonb(t)->>'customer_code'='MAR014' AND to_jsonb(t)->>'pm_archived_at' IS NULL"),dict(u=manager_id)).mappings().all()
    from .tenant_reference import archived
    matching=[row for row in tenants if 'marelise' in row['name'].casefold() and not archived(row.get('notes'))]
    if len(matching)!=1:return None
    from .lease_certificate import selected_tenants
    drafts=session.execute(text("""SELECT d.id,jsonb_build_object('_parties',COALESCE(d.items->'_parties','{}'::jsonb)) AS items FROM bil_lease_draft d JOIN bil_property p ON p.id=d.property_id AND p.manager_id=d.manager_id
        WHERE d.property_id=:p AND d.manager_id=:u AND p.is_archived=false
        AND d.status='draft' ORDER BY d.updated_at DESC,d.id DESC"""),dict(p=property_id,u=manager_id)).mappings()
    for draft in drafts:
        if any(str(row.get('tenant_id'))==str(matching[0]['id']) for row in selected_tenants(draft['items'])):return draft['id']
    return None
