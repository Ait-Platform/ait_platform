"""Read-only PM property -> lease tenant register. No shared debtor/job-card access."""
from sqlalchemy import text,inspect
from flask_login import current_user
from flask import abort
from app.extensions import db
from .lease_certificate import selected_tenants
from .tenant_reference import read as tenant_reference,customer_code,account_number,archived


def tenants_for(property_id, manager_id=None):
    owner=current_user.id if manager_id is None else manager_id
    # Inspect this connection, not ORM declarations: legacy production uses unit links.
    catalog=inspect(db.session.connection())
    def columns(table):
        return {row['name'] for row in catalog.get_columns(table)} if catalog.has_table(table) else set()
    lease_columns=columns('bil_lease');tenant_columns=columns('bil_tenant')
    relation=None
    if 'property_id' in lease_columns:
        relation='JOIN bil_property p ON p.id=l.property_id'
    elif 'sectional_unit_id' in lease_columns and {'id','property_id'}<=columns('bil_sectional_unit'):
        relation='JOIN bil_sectional_unit unit ON unit.id=l.sectional_unit_id JOIN bil_property p ON p.id=unit.property_id'
    elif 'property_id' in tenant_columns:
        relation='JOIN bil_tenant linked_tenant ON linked_tenant.id=l.tenant_id JOIN bil_property p ON p.id=linked_tenant.property_id'
    identifiers={}
    if relation and 'tenant_id' in lease_columns:
        identifiers={row[0]:None for row in db.session.execute(text('SELECT DISTINCT l.tenant_id FROM bil_lease l '+relation+
            ' WHERE p.id=:p AND p.manager_id=:u AND p.is_archived=false'),dict(p=property_id,u=owner))}
    # Register property links are valid independently of legacy bil_lease rows.
    if {'id','property_id','manager_id'}<=tenant_columns:
        for row in db.session.execute(text('''SELECT t.id FROM bil_tenant t
            JOIN bil_property p ON p.id=t.property_id
            WHERE p.id=:p AND p.manager_id=:u AND p.is_archived=false AND t.manager_id=:u'''),dict(p=property_id,u=owner)):
            identifiers.setdefault(row[0],None)
    unit_by_tenant={}
    if {'id','items','property_id','manager_id','status','updated_at'}<=columns('bil_lease_draft'):
        drafts=db.session.execute(text('''SELECT d.id,d.items FROM bil_lease_draft d
            JOIN bil_property p ON p.id=d.property_id
            WHERE d.property_id=:p AND d.manager_id=:u AND p.manager_id=:u
            AND p.is_archived=false AND COALESCE(d.status,'draft') NOT IN ('archived','cancelled','deleted')
            ORDER BY d.updated_at DESC,d.id DESC'''),dict(p=property_id,u=owner)).mappings()
        for draft in drafts:
            premises=(draft['items'] or {}).get('_premises') or {}
            unit_id=premises.get('unit_id')
            unit_identifier=(premises.get('unit_identifier') or '').strip()
            unit_description=(premises.get('unit_description') or '').strip()
            leased_portion=(premises.get('leased_portion_description') or '').strip()
            unit_label=(f'{unit_identifier} — {unit_description}' if (unit_identifier and unit_description) else (unit_identifier or leased_portion))
            for party in selected_tenants(draft['items']):
                value=party.get('tenant_id')
                if str(value or '').isdigit():
                    identifier=int(value)
                    # Keep the newest associated draft for existing View Lease actions.
                    if identifiers.get(identifier) is None:identifiers[identifier]=str(draft['id'])
                    if identifier not in unit_by_tenant and unit_label:
                        unit_by_tenant[identifier]={
                            'unit_id':unit_id,
                            'unit_identifier':unit_identifier or leased_portion,
                            'unit_description':unit_description,
                            'unit_label':unit_label,
                        }
    if not identifiers:return []
    result=[]
    if 'manager_id' not in tenant_columns:
        abort(503,description='Tenant manager ownership cannot be verified in the available PM register schema.')
    manager_scope=' AND manager_id=:u'
    for row in db.session.execute(text("SELECT id,name,email,phone,notes,to_jsonb(t)->>'customer_code' AS customer_code,to_jsonb(t)->>'pm_archived_at' AS archived_at,to_jsonb(t)->'pm_test_origin' AS test_origin,to_jsonb(t)->'pm_lifecycle_history' AS lifecycle_history FROM bil_tenant t WHERE id=ANY(:ids)"+manager_scope+' ORDER BY name,id'),dict(u=owner,ids=list(identifiers))).mappings():
        entry=dict(row)
        entry['archived_date']=next((e['date'] for e in reversed(entry.pop('lifecycle_history') or []) if e.get('action')=='archive' and not e.get('legacy_date_unknown')),None)
        entry['account_number']=customer_code(row['id'],row['name'],row['customer_code']) if row['customer_code'] else account_number(row['id']);entry['archived']=bool(row['archived_at']) or archived(row['notes']);entry['tenant_reference']=tenant_reference(entry.pop('notes'));entry['draft_id']=identifiers[row['id']]
        unit_info=unit_by_tenant.get(row['id'],{})
        entry['unit_id']=unit_info.get('unit_id')
        entry['unit_identifier']=unit_info.get('unit_identifier','')
        entry['unit_description']=unit_info.get('unit_description','')
        entry['unit_label']=unit_info.get('unit_label','')
        result.append(entry)
    from .almond_context import preferred_rows
    return preferred_rows(db.session,property_id,owner,result)
