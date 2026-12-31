"""RCM adapter for existing global country pricing and verified Paystack payments.

No PPP calculations, personal-wallet credits, startup DDL or historical backfill.
"""
import json
import os
from decimal import Decimal
from uuid import uuid4
from urllib.parse import urlsplit
from flask import abort, current_app, flash, redirect, render_template, request, session, url_for
from flask_login import current_user, login_required
from app.extensions import db
from . import retire_bp
from .token_pricing import BLOCKER

from .payment_storage import SUBJECT_ID, SUBJECT, ready, sql


def require_ready():
    if not ready():abort(503,description=BLOCKER+' The approved RCM home-payment schema is not installed.')
    row=db.session.execute(sql('SELECT id,slug FROM {schema}.auth_subject WHERE id=:id'),{'id':SUBJECT_ID}).first()
    if not row or row.slug!=SUBJECT:abort(503,description='RCM subject configuration requires Admin review.')


def order_for(order_id, lock=False):
    row=db.session.execute(sql('SELECT * FROM {schema}.retirement_registration_order WHERE id=:id'+(' FOR UPDATE' if lock else '')),{'id':order_id}).mappings().one_or_none()
    if row is None or row['owner_user_id']!=current_user.id:abort(404)
    return dict(row)


def start_registration(name, commit=True, home_id=None):
    require_ready()
    if home_id is not None:
        from .subscriptions import ready as subscription_ready
        if not subscription_ready():abort(503,description='Prepared RCM home subscription/top-up schema 007 requires approval.')
    name=' '.join(name.split());key=name.casefold()
    if not name or len(name)>200 or len(key)>200:abort(400,description='Enter a home name of at most 200 characters.')
    db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
    from .home_setup import lock_name,matching_homes,normalise
    lock_name(name)
    # Resume one in-flight home purchase; paid orders remain immutable history.
    if home_id is not None:
        matches=matching_homes(name)
        if not any(h['id']==home_id and h['owner_user_id']==current_user.id for h in matches):abort(404)
        pending=[dict(row) for row in db.session.execute(sql("SELECT * FROM {schema}.retirement_registration_order WHERE owner_user_id=:uid AND status!='paid' ORDER BY created_at"),dict(uid=current_user.id)).mappings() if row['pricing_values'].get('_setup_home_id')==home_id]
        if len(pending)>1:abort(409,description='Multiple pending purchases require review. No additional payment started.')
        if pending:return pending[0]['id']
    else:
        old=db.session.scalar(sql('SELECT id FROM {schema}.retirement_registration_order WHERE owner_user_id=:uid AND name_key=:key'),dict(uid=current_user.id,key=key))
        if old:return str(old)
        if matching_homes(name):abort(409,description='Select the existing home before purchasing tokens.')
    from .subscriptions import PLAN
    policy=dict(version=PLAN['version'],values=PLAN)
    pricing_values=dict(PLAN)
    if home_id is not None:pricing_values['_setup_home_id']=home_id
    tokens=1  # Unquoted placeholder; checkout always validates the country-priced entitlement.
    order_id=str(uuid4())
    if home_id is not None:key='home:'+str(home_id)+':purchase:'+order_id
    db.session.execute(sql("""INSERT INTO {schema}.retirement_registration_order
        (id,owner_user_id,home_name,name_key,email,tokens,policy_version,pricing_values,reference)
        VALUES (:id,:uid,:name,:key,:email,:tokens,:version,CAST(:pricing AS jsonb),:reference)"""),
        dict(id=order_id,uid=current_user.id,name=name,key=key,email=current_user.email.strip().lower(),
             tokens=tokens,version=policy['version'],pricing=json.dumps(pricing_values),reference='rcm-'+uuid4().hex))
    if commit:db.session.commit()
    return order_id



def token_metadata(value):
    amount=Decimal(str(value))
    return int(amount) if amount==amount.to_integral_value() else format(amount,'f')


def valid_token_metadata(value, expected):
    # Historical integer metadata remains byte-for-byte signature compatible.
    if type(value) is int:return value>0 and Decimal(value)==expected
    if not isinstance(value,str):return False
    try:
        amount=Decimal(value)
        return amount.is_finite() and amount>0 and amount==expected and token_metadata(amount)==value
    except Exception:return False


def quoted_tokens(quote):
    from .payment_storage import SCHEMA
    tokens=Decimal(quote['local_cents'])/100
    if tokens!=tokens.to_integral_value():
        supported=db.session.scalar(sql("""SELECT count(*)=2 AND bool_and(data_type='numeric' AND
            (numeric_scale IS NULL OR numeric_scale>=2)) FROM information_schema.columns
            WHERE table_schema=:schema AND table_name IN ('retirement_registration_order','retirement_home_credit') AND column_name='tokens'"""),
            {'schema':db.session.scalar(sql('SELECT current_schema()')) if SCHEMA=='pg_temp' else 'public'})
        if not supported:
            abort(503,description='Fractional purchase entitlements require the separately approved RCM token precision migration. No checkout was started.')
    return tokens


def configured_quote(country):
    from app.payments.country_prices import get_country_price, validate_transaction, PricingError
    from app.payments.paystack import COUNTRY_PRICE_SETTLEMENT_CURRENCY
    try:
        row = get_country_price(SUBJECT_ID, country)
        validate_transaction(row['zar_amount_cents'], COUNTRY_PRICE_SETTLEMENT_CURRENCY)
    except PricingError as exc:
        abort(409, description=str(exc))
    return dict(country_code=row['country_code'], local_currency=row['local_currency'],
        local_cents=row['local_amount_cents'], settlement_currency=COUNTRY_PRICE_SETTLEMENT_CURRENCY,
        amount_cents=row['zar_amount_cents'], price_id=row['id'], price_version=row['price_version'])



@retire_bp.route('/payments/<uuid:order_id>/review',methods=['GET','POST'])
@login_required
def payment_review(order_id):
    require_ready();order=order_for(str(order_id),lock=request.method=='POST')
    if order['status']=='paid':return redirect(url_for('retire_bp.dashboard',organisation_id=order['organisation_id']))
    if request.method=='POST':
        if order['status']!='draft':abort(409,description='Checkout is already in progress. Check payment status before retrying.')
        country=request.form.get('country',order['country_code'] or '').strip().upper()
        if order['country_code'] and country!=order['country_code']:abort(409,description='Country is already saved for this home.')
        if len(country)!=2:abort(400,description='Select a configured country.')
        quote=configured_quote(country)
        remember_country_quote(quote)
        quote['tokens']=quoted_tokens(quote)
        db.session.execute(sql('UPDATE {schema}.retirement_registration_order SET '+','.join(k+'=:'+k for k in quote)+' WHERE id=:id'),dict(quote,id=order['id']))
        db.session.commit()
        return redirect(url_for('retire_bp.payment_review',order_id=order['id']))
    if order['status']!='draft':return render_template('program_retire/payment_status.html',order=order)
    countries=available_countries()
    price=dict(has_quote=bool(order['country_code']),is_discount=False,country_code=order['country_code'],
        local_amount=Decimal(order['local_cents'])/100 if order['local_cents'] else None,
        local_currency=order['local_currency'],estimated_zar=Decimal(order['amount_cents'])/100 if order['amount_cents'] else None,
        fx_rate=Decimal(order['amount_cents'])/order['local_cents'] if order['local_cents'] else None)
    return render_template('payments/pricing.html',price=price,countries=countries,subject_id=SUBJECT_ID,
        subject_slug=SUBJECT,loss_free=False,rcm_order=order,rcm_offer=order)



@retire_bp.post('/payments/<uuid:order_id>/checkout')
@login_required
def payment_checkout(order_id):
    require_ready()
    db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
    order=order_for(str(order_id),lock=True)
    if order['status']=='paid':return redirect(url_for('retire_bp.dashboard',organisation_id=order['organisation_id']))
    if order['status']=='initialized':return redirect(order['authorization_url'])
    if order['status']!='draft':abort(409,description='Payment initialization is unresolved. Check payment status; do not start another payment.')
    if not order['country_code']:abort(400,description='Select your country and review the price first.')
    latest=configured_quote(order['country_code'])
    latest['tokens']=quoted_tokens(latest)
    if any(order[k]!=v for k,v in latest.items()):
        abort(409,description='Admin pricing changed. Refresh the saved country price on the review page before paying.')
    if os.environ.get('RENDER')=='true':
        mode=db.session.scalar(sql("SELECT value FROM {schema}.system_settings WHERE lower(key)='paystack_mode_retire'"))
        if (mode or '').lower()!='live':
            abort(503,description='Admin must enable the existing live Paystack mode for RCM before checkout. No payment was started.')
    from app.payments.paystack import get_paystack_secret
    if not get_paystack_secret(SUBJECT):abort(503,description='Shared Paystack checkout is not configured. No payment was started.')
    db.session.execute(sql("UPDATE {schema}.retirement_registration_order SET status='initializing' WHERE id=:id"),{'id':order['id']})
    # Persist the unique order/reference BEFORE any external request. A timeout
    # must never allow another initialization under a different payment reference.
    db.session.commit()
    from app.payments.paystack import create_paystack_transaction
    url,reference,error=create_paystack_transaction(order['amount_cents'],order['home_name'],SUBJECT,order['email'],
        currency_code=order['settlement_currency'],tokens_purchased=token_metadata(order['tokens']),
        reference=order['reference'],callback_url=url_for('retire_bp.payment_return',_external=True),
        order_context={'rcm_order_id':order['id']})
    if error or reference!=order['reference'] or not url:
        flash('Checkout could not be confirmed. Check payment status before retrying; no home or wallet was activated.','warning')
        return redirect(url_for('retire_bp.payment_review',order_id=order['id']))
    parsed=urlsplit(url)
    if parsed.scheme!='https' or not (parsed.hostname=='paystack.com' or (parsed.hostname or '').endswith('.paystack.com')):
        abort(503,description='Checkout URL could not be verified. Check payment status before retrying.')
    db.session.execute(sql("UPDATE {schema}.retirement_registration_order SET status='initialized',authorization_url=:url WHERE id=:id AND status='initializing'"),{'id':order['id'],'url':url})
    db.session.commit()
    current=order_for(order['id'])
    if current['status']=='paid':return redirect(url_for('retire_bp.dashboard',organisation_id=current['organisation_id']))
    return redirect(url)


@retire_bp.post('/payments/<uuid:order_id>/check')
@login_required
def payment_check(order_id):
    require_ready();order=order_for(str(order_id))
    return confirm_payment(order)


@retire_bp.get('/payments/return')
def payment_return():
    # The shared gateway verification does not rely on the browser session.
    # A signed webhook can finish activation even after a browser is closed.
    require_ready()
    reference=request.args.get('reference') or request.args.get('trxref') or ''
    order=db.session.execute(sql('SELECT * FROM {schema}.retirement_registration_order WHERE reference=:ref'),{'ref':reference}).mappings().one_or_none()
    if order is None:abort(404)
    return confirm_payment(dict(order))


def confirm_payment(order):
    from app.payments.paystack import process_verified_payment
    if order['status']!='paid':
        try:process_verified_payment(order['reference'],SUBJECT)
        except Exception as exc:
            db.session.rollback()
            original=getattr(exc,'orig',None)
            code=getattr(original,'sqlstate',None) or getattr(original,'pgcode',None) or 'none'
            current_app.logger.warning('RCM payment confirmation unresolved: class=%s sqlstate=%s',type(exc).__name__,code)
            flash('Payment is not yet confirmed. It may be cancelled, unsuccessful or still processing. Check this payment again before retrying.','warning')
    if not current_user.is_authenticated:
        return redirect(url_for('auth_bp.login',next=url_for('retire_bp.payment_return',reference=order['reference'])))
    current=order_for(order['id'])
    if current['status']=='paid':return redirect(url_for('retire_bp.dashboard',organisation_id=current['organisation_id']))
    return render_template('program_retire/payment_status.html',order=current)


@retire_bp.post('/payments/<uuid:order_id>/cancel')
@login_required
def payment_cancel(order_id):
    require_ready();order=order_for(str(order_id))
    # Leaving the page does not cancel a charge at the gateway or discard its
    # durable reference. A delayed verified webhook must still be fulfilled.
    flash('Checkout left. No new payment was started. Any existing payment remains tracked; check its status before retrying.','info')
    return render_template('program_retire/payment_status.html',order=order)


def fulfill_home_payment(email,transaction):
    from app.payments.paystack_security import metadata_for, order_signer
    require_ready()
    reference=transaction['reference'];metadata=metadata_for(transaction)
    if not metadata.get('order_token'):raise ValueError('Signed RCM checkout required')
    expected=order_signer().loads(metadata['order_token'])
    actual=dict(reference=reference,email=email,subject=SUBJECT,amount=transaction['amount'],
        currency=transaction['currency'],tokens=metadata.get('tokens_purchased'))
    if expected!=actual:raise ValueError('RCM order signature mismatch')
    db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
    db.session.execute(sql('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),{'key':'paystack-reference:'+reference})
    from .home_setup import lock_name,matching_homes,normalise
    identity_name=db.session.scalar(sql('SELECT home_name FROM {schema}.retirement_registration_order WHERE reference=:ref'),dict(ref=reference))
    if identity_name is None:raise ValueError('Unknown RCM payment reference')
    lock_name(identity_name)
    row=db.session.execute(sql('SELECT * FROM {schema}.retirement_registration_order WHERE reference=:ref FOR UPDATE'),{'ref':reference}).mappings().one_or_none()
    if row is None:raise ValueError('Unknown RCM payment reference')
    order=dict(row)
    if (metadata.get('rcm_order_id')!=order['id'] or email!=order['email']
        or not valid_token_metadata(metadata.get('tokens_purchased'),order['tokens'])
        or transaction['amount']!=order['amount_cents'] or transaction['currency']!=order['settlement_currency']):
        raise ValueError('Verified payment does not match durable home order')
    if order['status']=='paid':
        if not db.session.scalar(sql('SELECT EXISTS(SELECT 1 FROM {schema}.retirement_home_credit WHERE reference=:ref AND organisation_id=:home AND tokens=:tokens)'),
                dict(ref=reference,home=order['organisation_id'],tokens=order['tokens'])):
            raise ValueError('Paid RCM order has inconsistent wallet credit')
        db.session.rollback();return False
    if order['status'] not in ('initializing','initialized'):raise ValueError('RCM checkout has not been initialized')
    if normalise(identity_name)!=normalise(order['home_name']):raise ValueError('Home identity changed during verification')
    existing=matching_homes(order['home_name'])
    if existing:
        selected=order['pricing_values'].get('_setup_home_id')
        matched=[h for h in existing if h['id']==selected and h['owner_user_id']==order['owner_user_id']]
        if len(matched)!=1:raise ValueError('Home identity requires explicit review; no automatic association')
        home=matched[0]['id']
        # Lock the selected wallet; a purchased balance is added, never replaced.
        db.session.execute(sql('SELECT organisation_id FROM {schema}.retirement_home_wallet WHERE organisation_id=:home FOR UPDATE'),dict(home=home)).first()
    else:
        if order['pricing_values'].get('_setup_home_id') is not None:
            raise ValueError('Saved setup home is unavailable; preserve payment for review')
        # Existing pre-Setup orders keep their original verified activation path.
        home=db.session.scalar(sql('INSERT INTO {schema}.retirement_organisation(name,owner_user_id) VALUES (:name,:uid) RETURNING id'),{'name':order['home_name'],'uid':order['owner_user_id']})
    db.session.execute(sql("UPDATE {schema}.retirement_registration_order SET status='paid',organisation_id=:home,paid_at=now() WHERE id=:id"),dict(home=home,id=order['id']))
    credited_home=db.session.execute(sql('''INSERT INTO {schema}.retirement_home_wallet(organisation_id,balance,activated_at,activation_reference) VALUES (:home,:tokens,now(),:ref)
        ON CONFLICT(organisation_id) DO UPDATE SET balance=retirement_home_wallet.balance+EXCLUDED.balance,activated_at=COALESCE(retirement_home_wallet.activated_at,EXCLUDED.activated_at),activation_reference=COALESCE(retirement_home_wallet.activation_reference,EXCLUDED.activation_reference)
        RETURNING organisation_id'''),dict(home=home,tokens=order['tokens'],ref=reference)).scalar_one_or_none()
    if credited_home is None:raise ValueError('Wallet changed during payment verification; no credit committed')
    db.session.execute(sql('INSERT INTO {schema}.retirement_home_credit(reference,organisation_id,tokens,amount_cents,currency) VALUES (:ref,:home,:tokens,:amount,:currency)'),dict(ref=reference,home=home,tokens=order['tokens'],amount=order['amount_cents'],currency=order['settlement_currency']))
    db.session.execute(sql('''INSERT INTO {schema}."Paystack_payment"
        (user_id,email,subject_slug,amount_cents,currency,status,checkout_id,gateway_reference,paid_at,created_at)
        VALUES (:uid,:email,:subject,:amount,:currency,'success',:checkout,:ref,now(),now())'''),
        dict(uid=order['owner_user_id'],email=order['email'],subject=SUBJECT,amount=order['amount_cents'],currency=order['settlement_currency'],checkout='paystack:'+reference,ref=reference))
    db.session.commit()
    return True



def available_countries():
    from app.payments.pricing import countries_from_ref_with_names
    configured=set(db.session.scalars(sql("SELECT p.country_code FROM {schema}.subject_country_price p JOIN {schema}.ref_country_currency c ON c.alpha2=p.country_code WHERE p.subject_id=:id AND p.is_active=true AND c.is_active=true AND p.local_amount_cents>0 AND p.zar_amount_cents>=2000 AND p.local_currency=c.currency AND COALESCE(to_jsonb(p)->>'product_code','programme')='programme'"),{'id':SUBJECT_ID}))
    return [c for c in countries_from_ref_with_names() if c['code'] in configured]


@retire_bp.route('/setup-country',methods=['GET','POST'],endpoint='setter_country')
@login_required
def setter_country():
    """Existing commercial country screen, free home-setup mode; never checkout."""
    from .home_setup import HomeCountryForm,selected_setter_country
    from .home_access import administrator_homes
    explicit_new=request.args.get('new')=='1' or request.form.get('new_home')=='1'
    if not explicit_new:
        existing=administrator_homes()
        if existing:return redirect(url_for('retire_bp.edit_home',organisation_id=existing[0]['id']) if len(existing)==1 else url_for('retire_bp.my_homes'))
    from app.payments.pricing import countries_from_ref_with_names
    countries=countries_from_ref_with_names()
    form=HomeCountryForm();form.country.choices=[('','Select Country')]+[(c['code'],c['name']) for c in countries]
    selected=selected_setter_country()
    if form.validate_on_submit():
        session['rcm_setter_country']=dict(user_id=current_user.id,country=form.country.data)
        return redirect(url_for('retire_bp.setup_home',new=1))
    price=dict(is_discount=False,has_quote=bool(selected),country_code=selected['code'] if selected else None)
    return render_template('payments/pricing.html',rcm_free_setup=True,rcm_order=None,rcm_country_review=False,
        price=price,countries=countries,country_form=form,subject_id=SUBJECT_ID,subject_slug=SUBJECT,loss_free=False,
        rcm_offer=dict(home_name='Setup Home'))


def country_selection():
    """Public commercial price discovery on the existing AIT checkout route.

    No registration order, home, wallet, membership or login is required.
    """
    from app.payments.paystack import COUNTRY_PRICE_SETTLEMENT_CURRENCY
    subject=db.session.scalar(sql('SELECT slug FROM {schema}.auth_subject WHERE id=:id'),{'id':SUBJECT_ID})
    if subject!=SUBJECT:abort(503,description='Subject 46 configuration requires Admin review.')
    countries=available_countries()
    country=session.get('rcm_country')
    if country and country not in {r['code'] for r in countries}:
        session.pop('rcm_country',None);session.pop('rcm_purchase_quote',None);country=None
        flash('The previously selected country is unavailable for new payments. Please select an available country.','warning')
    quote=configured_quote(country) if country else None
    if quote:remember_country_quote(quote)
    from .subscriptions import PLAN
    offer=dict(home_name=None,tokens=str(Decimal(quote['local_cents'])/100) if quote else None,pricing_values=PLAN,
        settlement_currency=COUNTRY_PRICE_SETTLEMENT_CURRENCY)
    price=dict(has_quote=bool(quote),is_discount=False,country_code=country,
        local_amount=Decimal(quote['local_cents'])/100 if quote else None,
        local_currency=quote['local_currency'] if quote else None,
        estimated_zar=Decimal(quote['amount_cents'])/100 if quote else None,fx_rate=None)
    return render_template('payments/pricing.html',price=price,countries=countries,
        subject_id=SUBJECT_ID,subject_slug=SUBJECT,loss_free=False,
        rcm_country_review=True,rcm_offer=offer)



def remember_country_quote(quote):
    session['rcm_purchase_quote']=dict(quote,subject_id=SUBJECT_ID,subject=SUBJECT,
        tokens=str(Decimal(quote['local_cents'])/100))


def selected_country_quote(country):
    """Never replace a pre-authentication price silently on return from auth."""
    from app.auth.rcm_context import rcm_payment_snapshot
    snapshot=rcm_payment_snapshot(session.get('rcm_purchase_quote'),country)
    quote=configured_quote(country)
    if snapshot and any(snapshot[key]!=value for key,value in quote.items()):
        abort(409,description='Country pricing changed while you registered or signed in. Return to Select Country and review the current price before continuing. No payment was started.')
    return quote

def country_selection_lock():
    country=request.form.get('country','').strip().upper()
    if len(country)!=2:abort(400,description='Select a configured country.')
    quote=configured_quote(country) # Never trust a posted amount or token quantity.
    remember_country_quote(quote)
    session['rcm_country']=country
    return redirect(url_for('paystack_bp.checkout_review',subject_id=SUBJECT_ID,subject=SUBJECT))


def registration_summary():
    """Display only the validated server-generated selection retained through auth.

    Checkout still revalidates every term against the authoritative price row.
    """
    from app.auth.rcm_context import rcm_payment_snapshot
    snapshot=rcm_payment_snapshot(session.get('rcm_purchase_quote'),session.get('rcm_country'))
    if not snapshot:return None
    countries={row['code']:row['name'] for row in available_countries()}
    if snapshot['country_code'] not in countries:return None
    from itsdangerous import URLSafeTimedSerializer
    confirmation=URLSafeTimedSerializer(current_app.secret_key,salt='rcm-home-confirmation').dumps(
        dict(owner=current_user.id,quote=snapshot))
    return dict(confirmation=confirmation,country=countries[snapshot['country_code']],country_code=snapshot['country_code'],
        local_amount=Decimal(snapshot['local_cents'])/100,
        local_currency=snapshot['local_currency'],tokens=snapshot['tokens'],
        settlement_amount=Decimal(snapshot['amount_cents'])/100,
        settlement_currency=snapshot['settlement_currency'])


def verify_registration_confirmation():
    """Bind the submitted confirmation to the price actually displayed on this form."""
    from itsdangerous import URLSafeTimedSerializer, BadData
    from app.auth.rcm_context import rcm_payment_snapshot
    try:
        value=URLSafeTimedSerializer(current_app.secret_key,salt='rcm-home-confirmation').loads(
            request.form.get('payment_confirmation',''),max_age=1800)
    except BadData:
        abort(409,description='Payment summary expired or could not be verified. Reload the home registration page and review the selected price. No payment was started.')
    expected=dict(owner=current_user.id,quote=rcm_payment_snapshot(session.get('rcm_purchase_quote'),session.get('rcm_country')))
    if value!=expected:
        abort(409,description='The selected country or price changed in another tab. Reload the home registration page and review the selected price. No payment was started.')


def apply_selected_country(order_id):
    """Continue a commercial registration with a fresh quote for the chosen country."""
    country=session.get('rcm_country')
    if not country:return
    order=order_for(order_id,lock=True)
    if order['status']!='draft':return
    quote=selected_country_quote(country)
    quote['tokens']=quoted_tokens(quote)
    db.session.execute(sql('UPDATE {schema}.retirement_registration_order SET '+','.join(k+'=:'+k for k in quote)+' WHERE id=:id'),dict(quote,id=order_id))
    db.session.commit()


@retire_bp.get('/commercial')
@login_required
def commercial_accounts():
    require_ready()
    accounts=db.session.execute(sql("""SELECT h.id,h.name,w.balance
        FROM {schema}.retirement_registration_order o
        JOIN {schema}.retirement_organisation h ON h.id=o.organisation_id
        JOIN {schema}.retirement_home_wallet w ON w.organisation_id=h.id AND w.activation_reference=o.reference
        WHERE o.owner_user_id=:uid AND o.status='paid' ORDER BY h.id"""),{'uid':current_user.id}).mappings().all()
    pending=db.session.execute(sql("SELECT id,home_name,status FROM {schema}.retirement_registration_order WHERE owner_user_id=:uid AND status!='paid' ORDER BY created_at,id"),{'uid':current_user.id}).mappings().all()
    return render_template('program_retire/commercial_accounts.html',accounts=accounts,pending=pending)


@retire_bp.get('/commercial/<int:organisation_id>')
@login_required
def commercial_account(organisation_id):
    require_ready()
    account=db.session.execute(sql("""SELECT h.id,h.name,w.balance,w.activated_at,o.reference
        FROM {schema}.retirement_registration_order o
        JOIN {schema}.retirement_organisation h ON h.id=o.organisation_id
        JOIN {schema}.retirement_home_wallet w ON w.organisation_id=h.id AND w.activation_reference=o.reference
        WHERE h.id=:home AND o.owner_user_id=:uid AND o.status='paid'"""),
        {'home':organisation_id,'uid':current_user.id}).mappings().one_or_none()
    if account is None:abort(404)
    return redirect(url_for('retire_bp.home_wallet',organisation_id=organisation_id))
