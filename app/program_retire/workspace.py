"""RCM administration workspaces reuse existing wallets, requests and authority."""
from flask import abort, g, render_template, redirect, url_for
from app.extensions import db
from . import retire_bp
from .home_access import home_administrator_required
from .payment_storage import sql,ready as payments_ready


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
    from .authority import KINDS
    if kind not in KINDS:abort(404)
    return redirect(url_for('retire_bp.access_requests',organisation_id=organisation_id,kind=kind))
