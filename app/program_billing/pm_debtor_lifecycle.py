"""PM-only permanent identity, archival and explicit test provenance."""
import json
from datetime import datetime,timezone,date
from flask import abort,has_request_context,request
from flask_login import current_user
from sqlalchemy import inspect,text
from app.extensions import db
from .tenant_reference import archived


def ready(session=None):
    session=session if session is not None else db.session
    return {'customer_code','pm_archived_at','pm_lifecycle_history','pm_test_origin'} <= {
        c['name'] for c in inspect(session.connection()).get_columns('bil_tenant')}


def require_schema(session=None):
    if not ready(session):abort(503,description='PM debtor lifecycle requires the separately approved pm_debtor_lifecycle_001 migration. No migration was run automatically.')


def is_admin():return bool(getattr(current_user,'has_role',lambda role:False)('admin'))


def test_origin(property_id,form):
    if not form.get('create_test'):return None
    if not is_admin():abort(403)
    require_schema()
    if form.get('test_confirmation')!='TEST ONLY':abort(400,description='Confirm creation of an isolated test debtor.')
    return dict(kind='admin-created-test-v1',admin_id=current_user.id,manager_id=current_user.id,
        property_id=property_id,created_at=datetime.now(timezone.utc).isoformat())


def recurring_allowed(session,tenant_id,due=None):
    # Shared row lock serialises automatic posting with archive/test deletion.
    row=session.execute(text("SELECT notes,to_jsonb(t)->>'pm_archived_at' AS archived_at,to_jsonb(t)->'pm_lifecycle_history' AS history FROM bil_tenant t WHERE id=:t FOR SHARE"),{'t':tenant_id}).mappings().one_or_none()
    if row is None:return False
    if row['archived_at'] or archived(row['notes']):return False
    if due is not None:
        start=None
        for event in row['history'] or []:
            if event['action']=='archive':start=date.fromisoformat(event['date'])
            elif event['action']=='restore' and start:
                if start<=due<date.fromisoformat(event['date']):return False
                start=None
    return True


def change_archive(identifier,action):
    require_schema()
    from .lease_soa_dates import today
    row=db.session.execute(text('SELECT notes,pm_archived_at,pm_lifecycle_history FROM bil_tenant WHERE id=:t AND manager_id=:u FOR UPDATE'),dict(t=identifier,u=current_user.id)).mappings().one()
    was=bool(row['pm_archived_at']) or archived(row['notes'])
    if (action=='archive')==was:return 'Debtor is already '+('archived.' if was else 'active.')
    notes='\n'.join(line for line in (row['notes'] or '').splitlines() if line!='[AIT Debtor Archived]')
    history=list(row['pm_lifecycle_history'] or [])
    if was and not row['pm_archived_at'] and not history:
        history.append(dict(action='archive',date='0001-01-01',legacy_date_unknown=True))
    history.append(dict(action=action,actor=current_user.id,date=today().isoformat(),recorded_at=datetime.now(timezone.utc).isoformat()))
    if action=='archive':notes+='\n[AIT Debtor Archived]'
    db.session.execute(text("UPDATE bil_tenant SET notes=:notes,pm_archived_at=CASE WHEN :archive THEN CURRENT_TIMESTAMP ELSE NULL END,pm_lifecycle_history=CAST(:history AS json) WHERE id=:t AND manager_id=:u"),dict(notes=notes,archive=action=='archive',history=json.dumps(history),t=identifier,u=current_user.id))
    if action=='archive':
        catalog=inspect(db.session.connection())
        for table in ('bil_tenant_recurring','bil_recurring_item'):
            if not catalog.has_table(table):continue
            columns={c['name'] for c in catalog.get_columns(table)}
            updates=[]
            if 'is_active' in columns:updates.append('is_active=0')
            if 'pm_active' in columns:updates.append('pm_active=false')
            if 'pm_version' in columns:updates.append('pm_version=CASE WHEN pm_version IS NULL THEN NULL ELSE pm_version+1 END')
            if updates and 'tenant_id' in columns:
                db.session.execute(text('UPDATE '+table+' SET '+','.join(updates)+' WHERE tenant_id=:t'),{'t':identifier})
    return ('Debtor archived. Future recurring charges stopped; outstanding debt and history remain collectible.' if action=='archive' else 'Debtor restored. Recurring schedules remain suspended until explicitly reviewed and re-enabled.')


def mark_test_record(tenant_id,record_id):
    """Only explicit Admin simulation postings qualify, never ordinary money/imports."""
    if not has_request_context() or request.form.get('test_record')!='1' or not is_admin():return
    if not ready():return
    origin=db.session.scalar(text('SELECT pm_test_origin FROM bil_tenant WHERE id=:t AND manager_id=:u'),dict(t=tenant_id,u=current_user.id))
    if not isinstance(origin,dict) or origin.get('kind')!='admin-created-test-v1':return
    from .pm_debtor_test_cleanup import fingerprint
    row=db.session.execute(text('SELECT * FROM bil_tenant_ledger WHERE id=:id AND tenant_id=:t'),dict(id=record_id,t=tenant_id)).mappings().one()
    db.session.execute(text("INSERT INTO bil_pm_test_record(tenant_id,table_name,record_id,fingerprint) VALUES(:t,'bil_tenant_ledger',:id,:digest)"),dict(t=tenant_id,id=record_id,digest=fingerprint(dict(row))))
