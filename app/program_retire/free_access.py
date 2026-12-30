"""Read-only, operation-specific schema checks. Never creates schema or grants tokens."""
from flask import abort, current_app, render_template
from app.extensions import db
from .payment_storage import sql, SCHEMA

WAITING={'retirement_waiting_user':{'id','user_id','preferred_name','home_name_clue','discovery_consent','consent_updated_at','created_at','updated_at'},
         'retirement_join_request':{'waiting_user_id','organisation_id','relationship_kind','requested_at'}}
SETUP={'retirement_organisation':{'id','name','owner_user_id','home_country_code'},
       'retirement_role':{'id','code','name'},
       'retirement_membership':{'id','organisation_id','user_id','status','requested_role_id','approved_role_id','requested_at','reviewed_at','reviewed_by_user_id','review_reason','association_approved_at','association_approved_by_user_id'},
       'retirement_home_wallet':{'organisation_id','balance','activated_at','activation_reference','accepts_members'}}


def missing(operation):
    required=SETUP if operation=='setup' else WAITING
    schema=db.session.scalar(sql('SELECT current_schema()')) if SCHEMA=='pg_temp' else SCHEMA
    found={table:{} for table in required}
    for table,column,nullable in db.session.execute(sql('SELECT table_name,column_name,is_nullable FROM information_schema.columns WHERE table_schema=:schema AND table_name=ANY(:names)'),dict(schema=schema,names=list(required))):
        found[table][column]=nullable
    problems=[table+'.'+column for table,columns in required.items() for column in sorted(columns-set(found[table]))]
    if operation=='setup':
        for column in ('activated_at','activation_reference'):
            if column in found['retirement_home_wallet'] and found['retirement_home_wallet'][column]!='YES':problems.append('retirement_home_wallet.'+column+' must permit unfunded setup')
    if operation=='setup':
        from .subscriptions import ready
        if not ready():problems.append('rcm_home_subscription_007 schema required')
    return problems


def unavailable(operation,problems):
    current_app.logger.error('RCM free %s blocked by schema: %s',operation,', '.join(problems))
    for handler in current_app.logger.handlers:handler.flush()
    return render_template('program_retire/schema_pending.html',operation=operation),503


def require(operation):
    problems=missing(operation)
    if problems:
        current_app.logger.error('RCM free %s blocked by schema: %s',operation,', '.join(problems))
        for handler in current_app.logger.handlers:handler.flush()
        abort(503,description='RCM free access requires the prepared rcm_free_access_006 and rcm_home_subscription_007 schema updates. No payment is required. No records were saved.')


def wallet(home_id):
    return db.session.execute(sql('SELECT * FROM {schema}.retirement_home_wallet WHERE organisation_id=:home'),dict(home=home_id)).mappings().one_or_none()
