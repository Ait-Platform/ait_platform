"""RCM administration workspaces reuse existing wallets, requests and authority."""
from flask import abort, g, render_template
from app.extensions import db
from app.models.retire import STAFF_ROLE_CODES
from . import retire_bp
from .home_access import home_administrator_required,require_member_schema
from .payment_storage import sql,ready as payments_ready

ACCESS_MODULES={'staff':'Staff Management','resident':'Resident Management','family_representative':'Family / Representative Access'}


@retire_bp.get('/organisations/<int:organisation_id>/wallet')
@home_administrator_required
def home_wallet(organisation_id):
    from .subscriptions import state,ready,PLAN
    from .free_access import wallet
    if not payments_ready():abort(503,description='The existing home wallet storage is unavailable. No financial changes were made.')
    balance=wallet(organisation_id)
    if balance is None:abort(409,description='No wallet is recorded for this home. Request review; no replacement wallet was created.')
    sub_ready=ready()
    subscription=state(organisation_id) if sub_ready else None
    # Purchase credit is the accounting record. Do not also list its matching
    # Paystack receipt/order as another token transaction.
    transactions=[dict(row) for row in db.session.execute(sql("""SELECT created_at,'Token purchase' AS description,reference,tokens,NULL::numeric AS balance_after,
        currency,amount_cents FROM {schema}.retirement_home_credit WHERE organisation_id=:home"""),dict(home=organisation_id)).mappings()]
    if sub_ready:
        transactions.extend(dict(row) for row in db.session.execute(sql("""SELECT created_at,
            CASE WHEN kind='complimentary' THEN 'Complimentary allocation' ELSE 'Monthly subscription' END AS description,
            period_start::text AS reference,tokens,balance_after,NULL::text AS currency,NULL::bigint AS amount_cents
            FROM {schema}.retirement_home_token_event WHERE organisation_id=:home"""),dict(home=organisation_id)).mappings())
    transactions.sort(key=lambda row:(row['created_at'],row['reference']),reverse=True)
    return render_template('program_retire/wallet.html',organisation=g.retirement_organisation,
        wallet=balance,subscription=subscription,subscription_ready=sub_ready,plan=PLAN,transactions=transactions)


@retire_bp.get('/organisations/<int:organisation_id>/access/<kind>')
@home_administrator_required
def access_management(organisation_id,kind):
    if kind not in ACCESS_MODULES:abort(404)
    require_member_schema(True)
    from .free_access import require
    require('waiting')
    people=[dict(row) for row in db.session.execute(sql("""SELECT w.id AS waiting_id,u.id AS user_id,u.name AS registered_name,
        r.requested_at,m.id AS membership_id,m.status AS membership_status,m.association_approved_at,rel.id AS relationship_id,
        (SELECT a.decision FROM {schema}.retirement_association_review a WHERE a.organisation_id=:home AND a.waiting_user_id=w.id ORDER BY a.version DESC LIMIT 1) AS decision
        FROM {schema}.retirement_join_request r
        JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id
        JOIN {schema}."user" u ON u.id=w.user_id
        LEFT JOIN {schema}.retirement_membership m ON m.organisation_id=r.organisation_id AND m.user_id=w.user_id
        LEFT JOIN {schema}.retirement_relationship rel ON rel.membership_id=m.id AND rel.kind=r.relationship_kind AND rel.withdrawn_at IS NULL
        WHERE r.organisation_id=:home AND r.relationship_kind=:kind ORDER BY r.requested_at,u.id"""),dict(home=organisation_id,kind=kind)).mappings()]
    members=[dict(row) for row in db.session.execute(sql("""SELECT m.id AS membership_id,u.id AS user_id,u.name AS registered_name,m.status,
        rel.id AS relationship_id,rel.granted_at FROM {schema}.retirement_membership m
        JOIN {schema}."user" u ON u.id=m.user_id
        JOIN {schema}.retirement_relationship rel ON rel.membership_id=m.id AND rel.kind=:kind AND rel.withdrawn_at IS NULL
        WHERE m.organisation_id=:home ORDER BY u.name,u.id"""),dict(home=organisation_id,kind=kind)).mappings()]
    roles={}
    if kind=='staff':
        for member_id,label in db.session.execute(sql("""SELECT m.id,role.name FROM {schema}.retirement_membership m
            JOIN {schema}.retirement_relationship rel ON rel.membership_id=m.id AND rel.kind='staff' AND rel.withdrawn_at IS NULL
            JOIN {schema}.retirement_staff_role_assignment a ON a.relationship_id=rel.id AND a.withdrawn_at IS NULL
            JOIN {schema}.retirement_role role ON role.id=a.role_id WHERE m.organisation_id=:home AND role.code=ANY(:roles)"""),dict(home=organisation_id,roles=list(STAFF_ROLE_CODES))):
            roles.setdefault(member_id,[]).append(label)
    return render_template('program_retire/access_management.html',organisation=g.retirement_organisation,
        module_title=ACCESS_MODULES[kind],kind=kind,requests=people,members=members,roles=roles)
