# app/payments/paystack.py
import os
import requests
import hmac
import hashlib
import json
from uuid import uuid4
from datetime import datetime
from flask import (
    Blueprint,
    request,
    session,
    render_template,
    flash,
    current_app,
    redirect,
    url_for,
    jsonify,
    abort
)
from flask_login import current_user
from sqlalchemy import text

from app.extensions import db, csrf
from app.models.auth import User
from app.models.payment import PaystackPayment

from app.payments.quote import build_amount_quote
from app.payments.pricing import get_subject_price, countries_from_ref_with_names, _resolve_subject_from_request

paystack_bp = Blueprint("paystack_bp", __name__)

def _rcm_country_request(values):
    sid=values.get('subject_id');slug=values.get('subject')
    if sid=='46' or slug=='retire':
        if sid not in (None,'','46') or slug not in (None,'','retire'):
            abort(400,description='Subject identity mismatch.')
        return True
    return False


@paystack_bp.route("/checkout/review", endpoint="checkout_review")
def checkout_review():
    if _rcm_country_request(request.args):
        from app.program_retire.payments import country_selection
        return country_selection()
    subject_id, subject_slug = _resolve_subject_from_request()
    if not subject_slug:
        flash("Subject not specified.", "error")
        return redirect(url_for("public_bp.welcome"))

    countries = countries_from_ref_with_names()
    
    country = session.get("pp_country")
    discounted = session.get("pp_discount", False)
    if country and country not in {row['code'] for row in countries}:
        session.pop('pp_country',None);session.pop('pp_discount',None)
        country=None;discounted=False
        flash('The previously selected country is unavailable for new payments. Please select an available country.','warning')

    price_obj = {
        "has_quote": False,
        "is_discount": discounted,
        "country_code": country,
        "local_amount": None,
        "local_currency": None,
        "estimated_zar": None,
        "fx_rate": 1.0,
    }

    if country:
        quote = build_amount_quote(subject_slug, country, discounted)
        if quote:
            price_obj["has_quote"] = True
            price_obj["local_amount"] = quote.get("local_cents", 0) / 100.0 if quote.get("local_cents") else None
            price_obj["local_currency"] = quote.get("local_currency")
            
            zar_cents = quote.get("final_zar_cents") or quote.get("anchor_zar_cents") or 0
            price_obj["estimated_zar"] = zar_cents / 100.0 if zar_cents else None

            # Calculate effective FX rate for display
            if price_obj["local_amount"] and price_obj["estimated_zar"] and price_obj["local_amount"] > 0:
                price_obj["fx_rate"] = price_obj["estimated_zar"] / price_obj["local_amount"]

    return render_template(
        "payments/pricing.html",
        subject_id=subject_id,
        subject_slug=subject_slug,
        price=price_obj,
        countries=countries,
        loss_free=False
    )

@paystack_bp.post("/pricing/lock", endpoint="pricing_lock")
def pricing_lock():
    if _rcm_country_request(request.form):
        from app.program_retire.payments import country_selection_lock
        return country_selection_lock()
    subject_id = request.form.get("subject_id")
    country = request.form.get("country")
    
    if not subject_id or not country:
        flash("Please select a country to continue.", "error")
        return redirect(request.referrer or url_for("public_bp.welcome"))

    # Lock country in session
    session["pp_country"] = country.strip().upper()
    session.modified = True

    return redirect(url_for("paystack_bp.checkout_review", subject_id=subject_id))

@paystack_bp.post("/checkout/cancel", endpoint="checkout_cancel")
def checkout_cancel():
    if _rcm_country_request(request.form):
        session.pop('rcm_country',None)
        session.pop('rcm_purchase_quote',None)
        return redirect(url_for('retire_bp.pricing'))
    # Clear the quote lock
    session.pop("pp_country", None)
    session.pop("pp_discount", None)
    
    subject_slug = request.form.get("subject_slug") or session.get("pending_subject") or "loss"
    return redirect(url_for("auth_bp.bridge_dashboard", subject=subject_slug))

def get_paystack_secret(subject=None):
    is_live = False
    if subject:
        base_subject = subject.replace("_topup", "")
        val = db.session.execute(
            text("SELECT value FROM system_settings WHERE LOWER(key) = LOWER(:k)"),
            {"k": f"paystack_mode_{base_subject}"} 
        ).scalar()
        if (val or "sandbox").lower() == "live":
            is_live = True
    else:
        # Webhook / fallback
        is_live = os.environ.get("FLASK_ENV") == "production"

    if is_live:
        return os.environ.get("PAYSTACK_LIVE_KEY", os.environ.get("PAYSTACK_SECRET_KEY"))
    return os.environ.get("PAYSTACK_TEST_KEY", os.environ.get("PAYSTACK_SECRET_KEY"))

# Existing global country-price amounts use the zar_amount_cents contract.
# Expose the existing checkout default for adapters; no settlement rule changes.
COUNTRY_PRICE_SETTLEMENT_CURRENCY = "ZAR"


def create_paystack_transaction(amount_cents, display_name, subject, email, currency_code=COUNTRY_PRICE_SETTLEMENT_CURRENCY, tokens_purchased=None, *, reference=None, callback_url=None, order_context=None):
    from app.payments.country_prices import validate_transaction, PricingError
    try:
        validate_transaction(amount_cents, currency_code)
    except PricingError as exc:
        return None, None, str(exc)
    secret_key = get_paystack_secret(subject)
    if not secret_key:
        return None, None, 'Paystack credentials are not configured.'
    if subject.endswith('_topup') and tokens_purchased is None:
        tokens_purchased = int(amount_cents) // 100
    
    url = "https://api.paystack.co/transaction/initialize"
    
    headers = {
        "Authorization": f"Bearer {secret_key}",
        "Content-Type": "application/json"
    }
    
    # Paystack expects amounts in cents/kobo
    amount_in_lowest_denom = int(amount_cents)
    
    from app.payments.paystack_security import signed_order
    reference = reference or uuid4().hex
    payload = {
        "reference": reference,
        "email": email,
        "amount": amount_in_lowest_denom,
        "currency": currency_code,
        "callback_url": callback_url or url_for("paystack_bp.paystack_success", subject=subject, email=email, _external=True),
        "metadata": {
            "subject": subject,
            "email": email,
            "tokens_purchased": tokens_purchased,
            "order_token": signed_order(reference, email.strip().lower(), subject.strip().lower(),
                amount_in_lowest_denom, currency_code, tokens_purchased),
            "custom_fields": [
                {
                    "display_name": "Product Name",
                    "variable_name": "product_name",
                    "value": display_name
                }
            ]
        }
    }
    if order_context:
        if set(order_context)!={'rcm_order_id'}:
            raise ValueError('Unsupported checkout context')
        payload['metadata'].update(order_context)
    
    try:
        from flask import current_app
        current_app.logger.info("Initializing Paystack checkout")
        r = requests.post(url, json=payload, headers=headers, timeout=15)
        r.raise_for_status()
        data = r.json()
        if data.get("status"):
            return data["data"]["authorization_url"], data["data"]["reference"], None
        else:
            return None, None, data.get("message", "Unknown Paystack Error")
    except Exception as e:
        err_msg = str(e)
        if hasattr(e, "response") and getattr(e, "response") is not None:
            err_msg = e.response.text
            current_app.logger.error(f"Paystack Init Error: {err_msg}")
        return None, None, err_msg


@paystack_bp.route("/start", methods=["GET", "POST"], endpoint="paystack_start")
def start():
    current_app.logger.warning("=" * 60)
    current_app.logger.warning("PAYSTACK START ROUTE EXECUTED")
    current_app.logger.warning("=" * 60)

    email = (
        request.values.get("email") 
        or (getattr(current_user, "email", None) if current_user.is_authenticated else None)
        or session.get("pending_email") 
        or session.get("reg_ctx", {}).get("email_lower") 
        or session.get("reg_ctx", {}).get("email_in") 
        or ""
    ).strip().lower()
    subject = (request.values.get("subject") or session.get("pending_subject") or session.get("reg_ctx", {}).get("subject") or "").strip().lower()

    if subject == 'retire':
        # RCM payments require a durable home order; never use enrolment or
        # personal-wallet fallback amounts for this programme.
        return redirect(url_for('retire_bp.register'))

    if email:
        session["pending_email"] = email
    if subject:
        session["pending_subject"] = subject

    if subject.endswith('_topup'):
        if not current_user.is_authenticated:
            return redirect(url_for('auth_bp.login'))
        email = current_user.email.strip().lower()
        owner_id = session.get('topup_user_id')
        if owner_id is not None and owner_id != current_user.id:
            return redirect(url_for('payment_bp.wallet_topup', subject_slug=subject.removesuffix('_topup')))

    if not subject:
        flash("Could not determine which module to purchase.", "error")
        return redirect(url_for("public_bp.welcome"))

    # Resolve amount
    amount_cents = 0
    currency = "ZAR"
    
    if subject == "metro_billing":
        amount_cents = int(session.get("metro_billing_amount_cents", 0))

    if subject == "debtors_topup" or subject.endswith("_topup"):
        amount_cents = int(session.get("topup_amount_cents", 0))
        currency = session.get("topup_currency", "ZAR")
        
    if amount_cents <= 0:
        u = User.query.filter_by(email=email).first()
        if u:
            row = db.session.execute(
                text("""
                    SELECT local_amount_cents, local_currency, zar_amount_cents
                    FROM user_enrollment
                    WHERE user_id = :uid 
                      AND subject_id = (SELECT id FROM auth_subject WHERE lower(slug) = :s LIMIT 1)
                    ORDER BY id DESC LIMIT 1
                """),
                {"uid": u.id, "s": subject}
            ).mappings().first()
            if row:
                if row.get("zar_amount_cents") and int(row["zar_amount_cents"]) > 0:
                    amount_cents = int(row["zar_amount_cents"])

    if amount_cents <= 0:
        if session.get("subject_slug") == subject and session.get("zar_amount_cents"):
            amount_cents = int(session.get("zar_amount_cents"))

    if amount_cents <= 0:
        ctx = session.get("reg_ctx", {})
        quote = ctx.get("quote", {})
        if quote and (quote.get('subject') or ctx.get('subject')) == subject:
            fallback = quote.get("est_zar_cents") or quote.get("zar_amount_cents") or quote.get("anchor_zar_cents")
            if fallback:
                amount_cents = int(fallback)
            
    if amount_cents <= 0:
        from app.payments.country_prices import subject_country_quote, PricingError
        try:
            price = subject_country_quote(subject)
            amount_cents = price['zar_amount_cents']
        except PricingError:
            flash('Select a configured country and review the price before paying.', 'error')
            return redirect(url_for('paystack_bp.checkout_review',subject=subject))

    if session.get('is_retake'):
        retake_zar = session.get('retake_zar_cents')
        if retake_zar:
            amount_cents = int(retake_zar)
            currency = "ZAR"
        else:
            amount_cents = amount_cents // 3

    if currency == "ZAR" and amount_cents < 2000:
        flash(f"Payment cannot proceed: invalid amount (R{amount_cents/100:.2f}). Minimum is R20.00.", "error")
        return redirect(url_for("public_bp.welcome"))

    display_name = subject.replace("_", " ").title()
    
    # Retrieve explicitly set tokens if this is a token top-up
    tokens_purchased = session.get("topup_tokens")
    
    auth_url, ref, err_msg = create_paystack_transaction(amount_cents, display_name, subject, email, currency_code=currency, tokens_purchased=tokens_purchased)
    
    if not auth_url:
        flash(f"Paystack API Error: {err_msg}", "error")
        return redirect(url_for("public_bp.welcome"))

    return redirect(auth_url)


@paystack_bp.get("/success", endpoint="paystack_success")
def success():
    subject = request.args.get('subject', '').strip().lower()
    reference = request.args.get('reference') or request.args.get('trxref')
    if reference:
        try:
            applied = process_verified_payment(reference, subject)
            if applied:
                flash('Payment verified and applied successfully!', 'success')
        except Exception:
            db.session.rollback()
            current_app.logger.exception('Paystack callback verification failed')
            flash('Payment verification is pending. Please check your wallet before retrying.', 'info')
    return render_template('payments/success.html', subject=subject), 200


@paystack_bp.post("/webhook", endpoint="paystack_webhook")
@csrf.exempt
def webhook():
    from app.payments.paystack_security import metadata_for
    body = request.get_data()
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify(error='Invalid event'), 400
    try:
        transaction = payload.get('data') or {}
        metadata = metadata_for(transaction)
        subject = metadata.get('subject')
        secret = (current_app.config.get('PAYSTACK_WEBHOOK_SECRET') or
            os.environ.get('PAYSTACK_WEBHOOK_SECRET') or get_paystack_secret(subject))
        signature = request.headers.get('x-paystack-signature', '')
        digest = hmac.new(secret.encode('utf-8'), body, hashlib.sha512).hexdigest()
        if not hmac.compare_digest(digest, signature):
            return jsonify(error='Invalid signature'), 401
        if payload.get('event') == 'charge.success':
            process_verified_payment(transaction.get('reference'), subject)
    except ValueError:
        db.session.rollback()
        current_app.logger.warning('Paystack webhook rejected invalid payment data')
        return jsonify(error='Payment verification failed'), 400
    except Exception:
        db.session.rollback()
        current_app.logger.exception('Paystack webhook fulfillment failed')
        return jsonify(error='Payment verification unavailable'), 503
    return jsonify(status='ok'), 200


def process_verified_payment(reference, subject_hint=None):
    from app.payments.paystack_security import verified_transaction
    try:
        email, subject, transaction = verified_transaction(reference, get_paystack_secret(subject_hint))
        return fulfill_order(email, subject, transaction)
    except Exception:
        db.session.rollback()
        raise


def fulfill_order(email, subject, transaction=None):
    if not transaction or transaction.get('status') != 'success' or not transaction.get('reference'):
        raise ValueError('A verified successful transaction is required')
    if subject == 'retire':
        from app.program_retire.payments import fulfill_home_payment
        return fulfill_home_payment(email, transaction)
    reference = transaction['reference']
    # The reference lock covers callback/webhook races and historical receipts.
    db.session.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),
        {'key': 'paystack-reference:' + reference})
    if PaystackPayment.query.filter_by(gateway_reference=reference).first():
        db.session.rollback()
        return False
    # Serialize first-time user and wallet creation across different payments.
    db.session.execute(text('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),
        {'key': 'paystack-user:' + email})
    u = User.query.filter_by(email=email).populate_existing().with_for_update().first()
    if not u:
        u = User(email=email, name=email.split("@", 1)[0].title(), is_active=1)
        db.session.add(u)
        db.session.flush()

    if transaction:
        payment = PaystackPayment(
            user_id=u.id,
            email=email,
            subject_slug=subject,
            amount_cents=int(transaction.get("amount", 0)),
            currency=transaction.get("currency", "ZAR"),
            status=transaction.get("status", "success"),
            checkout_id="paystack:" + reference,
            gateway_reference=reference,
            paid_at=datetime.utcnow()
        )
        db.session.add(payment)
        # Flush so the ledger gets recorded before returning from any module handlers below
        db.session.flush()

    # ---------- MECHANIC TOPUP ----------
    # (Removed intercept so it falls through to Universal Token Topup)

    # ---------- UNIVERSAL TOKEN TOPUP ----------
    if subject.endswith("_topup"):
        from app.models.auth import AitTokenWallet, AitTokenTransaction
        total = int(transaction.get("amount", 0)) if transaction else 0
        if total > 0:
            tokens_purchased = transaction.get("metadata", {}).get("tokens_purchased")
            if tokens_purchased is None:
                tokens_purchased = total // 100 # Legacy fallback
            
            wallet = AitTokenWallet.query.filter_by(user_id=u.id).populate_existing().with_for_update().first()
            if not wallet:
                wallet = AitTokenWallet(user_id=u.id, balance=0)
                db.session.add(wallet)
                db.session.flush()
                
            wallet.balance += int(tokens_purchased)
            tx = AitTokenTransaction(
                wallet_id=wallet.id,
                amount=int(tokens_purchased),
                description=f"Paystack Top-Up ({subject.replace('_topup', '').replace('_', ' ').title()})"
            )
            db.session.add(tx)
            db.session.commit()
            if subject in ("billing_topup", "mechanic_topup"):
                try:
                    from app.program_subscriptions import try_restore_subscription_after_topup
                    preferred = "billing" if subject == "billing_topup" else "mechanic"
                    try_restore_subscription_after_topup(
                        int(u.id),
                        preferred_program_slug=preferred,
                        session=db.session,
                    )
                except Exception:
                    pass
        return True

    # ---------- METRO BILLING (DEBTORS) SUBSCRIPTION ----------
    if subject == "metro_billing":
        pass

    # ---------- STANDARD MODULES ----------
    lookup_subject = subject
    
    sid = db.session.execute(
        text("SELECT id FROM auth_subject WHERE lower(slug) = :s OR lower(name) = :s LIMIT 1"),
        {"s": lookup_subject},
    ).scalar()

    if sid:
        subj_paid_days = db.session.execute(
            text("SELECT paid_days FROM auth_subject WHERE id = :sid LIMIT 1"),
            {"sid": int(sid)}
        ).scalar()
        
        expires_at_val = None
        if subj_paid_days and int(subj_paid_days) > 0:
            from datetime import timedelta
            expires_at_val = datetime.utcnow() + timedelta(days=int(subj_paid_days))

        existing = db.session.execute(
            text("""
            SELECT id, status, zar_amount_cents, local_currency, local_amount_cents, country_code, price_id
              FROM user_enrollment
             WHERE user_id   = :uid
               AND subject_id = :sid
             ORDER BY id DESC LIMIT 1
            """),
            {"uid": int(u.id), "sid": int(sid)},
        ).first()

        new_status = 'paid' if expires_at_val is None else 'active'
        if existing:
            db.session.execute(
                text("""
                    UPDATE user_enrollment
                       SET status = :st,
                           trial_end = NULL,
                           expires_at = :exp
                     WHERE id = :eid
                """),
                {"eid": existing.id, "st": new_status, "exp": expires_at_val},
            )
            eid = existing.id
            zar_cents = existing.zar_amount_cents
            local_cur = existing.local_currency
            local_cents = existing.local_amount_cents
            price_id = existing.price_id
            cc = existing.country_code
        else:
            new_enr = db.session.execute(
                text("""
                    INSERT INTO user_enrollment (user_id, subject_id, status, expires_at)
                    VALUES (:uid, :sid, :st, :exp)
                    RETURNING id
                """),
                {"uid": int(u.id), "sid": int(sid), "st": new_status, "exp": expires_at_val},
            ).fetchone()
            eid = new_enr[0]
            zar_cents = 0
            local_cur = None
            local_cents = 0
            price_id = None
            cc = None
            
        db.session.execute(
            text("""
                INSERT INTO auth_payment_log (
                    user_id, program, amount, currency, transaction_id, status, 
                    valid_from, valid_until, enrollment_id, local_currency, 
                    local_amount_cents, price_id, country_code
                ) VALUES (
                    :uid, :prog, :amt, 'ZAR', :ref, 'success',
                    CURRENT_TIMESTAMP, :vu, :eid, :lcur, 
                    :l_amt, :pid, :cc
                )
            """),
            {
                "uid": int(u.id),
                "prog": subject,
                "amt": (zar_cents / 100.0) if zar_cents else 0,
                "ref": transaction.get("reference") if transaction else "paystack_tx",
                "vu": expires_at_val,
                "eid": eid,
                "lcur": local_cur,
                "l_amt": local_cents,
                "pid": price_id,
                "cc": cc
            }
        )
            
        if subject.lower() in ("billing", "metro_billing"):
            from app.program_pricing import grant_once_registration_complimentary_tokens
            grant_once_registration_complimentary_tokens(u.id, "billing", session=db.session)
        elif subject.lower() in ("cultural_fire", "culturalfire"):
            from app.models.auth import AitTokenWallet, AitTokenTransaction
            wallet = AitTokenWallet.query.filter_by(user_id=u.id).populate_existing().with_for_update().first()
            if not wallet:
                wallet = AitTokenWallet(user_id=u.id, balance=0)
                db.session.add(wallet)
                db.session.flush()
            
            wallet.balance += 200
            txn = AitTokenTransaction(
                wallet_id=wallet.id,
                amount=200,
                description="Initial Registration Bundle (200 Tokens)"
            )
            db.session.add(txn)
            
    db.session.commit()
    current_app.logger.info("Paystack order fulfilled")
    return True
