from flask import request, render_template, redirect, url_for, flash
from sqlalchemy import text

from app.extensions import db
from app.models.auth import AuthSubject
from . import payment_bp


@payment_bp.get("/pricing/base", endpoint="pricing_base")
def pricing_base():
    from flask import abort
    from app.admin.user_activity_notifications import is_authorised_platform_admin
    if not is_authorised_platform_admin():
        abort(403)
    subject = AuthSubject.query.filter_by(slug=request.args.get('subject', 'loss')).first_or_404()
    return redirect(url_for('admin_bp.manage_pricing', subject_id=subject.id))


@payment_bp.route("/pricing", methods=["GET", "POST"], endpoint="pricing_index")
def pricing_index():
    # Retire the competing writer; the existing guarded Admin route is canonical.
    from flask import abort
    from app.admin.user_activity_notifications import is_authorised_platform_admin
    if not is_authorised_platform_admin():
        abort(403)
    subject = AuthSubject.query.filter_by(slug=request.values.get('subject', 'loss')).first_or_404()
    if request.method == 'POST':
        flash('Use the Global Pricing Engine to review and save country prices.', 'info')
    return redirect(url_for('admin_bp.manage_pricing', subject_id=subject.id))

@payment_bp.route("/wallet/topup/<subject_slug>")
def wallet_topup(subject_slug):
    from flask import session
    from flask_login import current_user, login_required
    if not current_user.is_authenticated:
        return redirect(url_for("auth_bp.login"))
        
    from app.models.auth import AitTokenWallet, AuthSubject, UserEnrollment
    wallet = AitTokenWallet.query.filter_by(user_id=current_user.id).first()
    
    auth_subject = AuthSubject.query.filter_by(slug=subject_slug).first()
    if not auth_subject:
        flash(f"Invalid module: {subject_slug}", "error")
        return redirect("/")
        
    min_tokens = 50 if subject_slug == "budget" else 100
    if subject_slug in ("billing", "mechanic"):
        if subject_slug == "billing":
            from app.program_billing.pm_pricing import pm_pricing_config
            tier_cfg = pm_pricing_config(session=db.session)
        else:
            from app.program_mechanic.pt_pricing import pt_pricing_config
            tier_cfg = pt_pricing_config(session=db.session)
        min_tokens = int(tier_cfg.minimum_topup_tokens)
        raw_req_tokens = request.args.get("tokens")
        if raw_req_tokens is not None and str(raw_req_tokens).strip():
            try:
                requested_tokens = int(str(raw_req_tokens).strip())
            except ValueError:
                requested_tokens = min_tokens
            if requested_tokens < min_tokens:
                flash(f"Minimum wallet top-up is {min_tokens} tokens.", "warning")
                bundle_tokens = min_tokens
            else:
                bundle_tokens = requested_tokens
        else:
            bundle_tokens = min_tokens
    else:
        bundle_tokens = min_tokens
    base_unit_cents = bundle_tokens * 100

    currency = "ZAR"
    currency_symbol = "R"
    price_cents = base_unit_cents
    zar_price_cents = base_unit_cents
    
    enrollment = UserEnrollment.query.filter_by(user_id=current_user.id, subject_id=auth_subject.id).first()
    if enrollment:
        country_code = enrollment.country_code or session.get("country_code", "")
        # Rule: tokens = bundle_tokens, 1 token = 1 Local Currency unit
        if enrollment.local_currency and enrollment.local_amount_cents:
            currency = enrollment.local_currency
            price_cents = base_unit_cents
            if currency == "ZAR":
                zar_price_cents = base_unit_cents
            elif enrollment.zar_amount_cents:
                exchange_rate = enrollment.zar_amount_cents / enrollment.local_amount_cents
                zar_price_cents = int(price_cents * exchange_rate)
            else:
                zar_price_cents = base_unit_cents
        else:
            # Fall back to live quote if enrollment price is missing
            from app.enrollment.logic import get_quote_for_subject_country
            quote = get_quote_for_subject_country(auth_subject.id, country_code)
            if quote:
                currency = quote.local_currency or "ZAR"
                price_cents = base_unit_cents
                if currency == "ZAR":
                    zar_price_cents = base_unit_cents
                elif quote.local_amount_cents and quote.zar_amount_cents:
                    exchange_rate = quote.zar_amount_cents / quote.local_amount_cents
                    zar_price_cents = int(price_cents * exchange_rate)
                else:
                    zar_price_cents = base_unit_cents
            
    from app.payments.country_prices import enabled_product_quote, selected_country
    country = (enrollment.country_code if enrollment else None) or selected_country()
    central = enabled_product_quote(subject_slug, 'wallet_topup', country)
    if central:
        currency = central['local_currency']
        if subject_slug in ('billing', 'mechanic') and central['local_amount_cents'] > 0:
            # Preserve 1 token = 1 local currency unit with minimum top-up, scaling ZAR settlement proportionally.
            price_cents = bundle_tokens * 100
            zar_price_cents = max(
                2000,
                int(round(price_cents * (central['zar_amount_cents'] / central['local_amount_cents']))),
            )
        else:
            price_cents = central['local_amount_cents']
            zar_price_cents = central['zar_amount_cents']

    if currency == "USD": currency_symbol = "$"
    elif currency == "GBP": currency_symbol = "£"
    elif currency == "INR": currency_symbol = "₹"
    elif currency == "EUR": currency_symbol = "€"
    elif currency == "NGN": currency_symbol = "₦"
    elif currency == "GHS": currency_symbol = "₵"
    elif currency == "KES": currency_symbol = "KSh "
    elif currency == "RWF": currency_symbol = "FRw "
    elif currency != "ZAR": currency_symbol = f"{currency} " if currency else ""

    # For Property Management ('billing') and ProTrade ('mechanic'), local display currency & 1:1
    # local amount are independent of subject_country_price (1 token = 1 local currency unit).
    # Paystack ZAR settlement remains separate and unchanged.
    pm_display_currency = None
    pm_display_symbol = ""
    if subject_slug in ("billing", "mechanic"):
        if subject_slug == "billing":
            from app.program_billing.pm_pricing import resolve_pm_local_currency as _resolve_cur
        else:
            from app.program_mechanic.pt_pricing import resolve_pt_local_currency as _resolve_cur
        local_cur = _resolve_cur(
            user_id=current_user.id,
            country_code=(enrollment.country_code if enrollment and enrollment.country_code else None)
            or (session.get("country_code") or "").strip().upper() or None,
            explicit_currency=(enrollment.local_currency if enrollment and enrollment.local_currency else None),
            prefer_enrollment=True,
            session=db.session,
        )
        pm_display_currency = local_cur["currency_code"]
        pm_display_symbol = local_cur["currency_symbol"]
        if pm_display_currency:
            currency = pm_display_currency
            currency_symbol = pm_display_symbol
            price_cents = bundle_tokens * 100
        else:
            currency = ""
            currency_symbol = ""
            price_cents = bundle_tokens * 100
    
    wallet_quotes = dict(session.get('wallet_quotes', {}))
    wallet_quotes[subject_slug] = dict(user_id=current_user.id, tokens=bundle_tokens, min_tokens=min_tokens,
        allow_custom_tokens=(subject_slug in ('billing', 'mechanic')),
        local_amount_cents=price_cents,
        amount_cents=zar_price_cents, currency='ZAR', country=country,
        price_id=central['id'] if central else None, price_version=central['price_version'] if central else None)
    session['wallet_quotes'] = wallet_quotes
    pm_property_id = None
    if subject_slug == "billing":
        raw_pid = request.args.get("property_id")
        if raw_pid and str(raw_pid).isdecimal() and int(raw_pid) > 0:
            owned_pid = db.session.execute(
                text("SELECT id FROM bil_property WHERE id = :pid AND manager_id = :uid"),
                {"pid": int(raw_pid), "uid": current_user.id},
            ).scalar()
            if owned_pid:
                pm_property_id = int(owned_pid)
                session["pm_selected_property"] = {"user_id": current_user.id, "property_id": pm_property_id}
        if pm_property_id is None:
            saved_pm = session.get("pm_selected_property")
            if isinstance(saved_pm, dict) and saved_pm.get("user_id") == current_user.id and saved_pm.get("property_id"):
                pm_property_id = int(saved_pm["property_id"])

    price_display = f"{price_cents / 100:.2f}"
    pm_summary = None
    pm_subscription = None
    pt_subscription = None
    if subject_slug == "billing":
        try:
            from app.program_subscriptions import get_pm_subscription_state
            pm_subscription = get_pm_subscription_state(
                current_user.id,
                currency_code=pm_display_currency,
                evaluate_due=True,
                session=db.session,
            )
            pm_summary = pm_subscription.get("summary")
            # Refresh wallet after any automatic post-topup / due evaluation
            wallet = AitTokenWallet.query.filter_by(user_id=current_user.id).first()
        except Exception:
            try:
                from app.program_billing.pm_pricing import classify_manager_portfolio
                with db.session.begin_nested():
                    pm_summary = classify_manager_portfolio(
                        current_user.id,
                        session=db.session,
                        currency_code=pm_display_currency,
                    )
            except Exception:
                pm_summary = None
    elif subject_slug == "mechanic":
        try:
            from app.program_subscriptions import get_pt_subscription_state
            pt_subscription = get_pt_subscription_state(
                current_user.id,
                currency_code=pm_display_currency,
                evaluate_due=True,
                session=db.session,
            )
            wallet = AitTokenWallet.query.filter_by(user_id=current_user.id).first()
        except Exception:
            pt_subscription = None

    from app.program_pricing import format_tokens
    from app.program_subscriptions import build_wallet_ledger_statement
    wallet_balance_display = format_tokens(wallet.balance) if wallet else "0"

    date_from = _parse_iso_date(request.args.get("date_from"))
    date_to = _parse_iso_date(request.args.get("date_to"))
    wallet_ledger = build_wallet_ledger_statement(
        current_user.id,
        date_from=date_from,
        date_to=date_to,
        session=db.session,
    )

    return render_template(
        "wallet_topup.html",
        wallet=wallet,
        wallet_balance_display=wallet_balance_display,
        wallet_ledger=wallet_ledger,
        currency=currency,
        currency_symbol=currency_symbol,
        price_display=price_display,
        price_cents=price_cents,
        zar_price_cents=zar_price_cents,
        subject_slug=subject_slug,
        tokens=bundle_tokens,
        min_tokens=min_tokens,
        pm_property_id=pm_property_id,
        pm_summary=pm_summary,
        pm_subscription=pm_subscription,
        pt_subscription=pt_subscription,
    )

@payment_bp.route("/wallet/checkout", methods=["POST"])
def wallet_checkout():
    from flask import session
    from flask_login import current_user
    if not current_user.is_authenticated:
        return redirect(url_for("auth_bp.login"))
        
    subject_slug = request.form.get('subject_slug', 'debtors')
    quote = session.get('wallet_quotes', {}).get(subject_slug)
    if not quote or quote.get('user_id') != current_user.id:
        return redirect(url_for('payment_bp.wallet_topup', subject_slug=subject_slug))
    tokens = int(quote['tokens'])
    zar_price_cents = int(quote['amount_cents'])
    if subject_slug == 'billing' or (subject_slug == 'mechanic' and quote.get('allow_custom_tokens')):
        if subject_slug == 'billing':
            from app.program_billing.pm_pricing import pm_pricing_config
            min_tokens = int(pm_pricing_config(session=db.session).minimum_topup_tokens)
        else:
            from app.program_mechanic.pt_pricing import pt_pricing_config
            min_tokens = int(pt_pricing_config(session=db.session).minimum_topup_tokens)
        raw_posted = request.form.get('tokens')
        if raw_posted is not None and str(raw_posted).strip():
            try:
                requested_tokens = int(str(raw_posted).strip())
            except ValueError:
                flash(f"Enter a whole number of tokens (minimum {min_tokens} tokens).", "warning")
                return redirect(url_for('payment_bp.wallet_topup', subject_slug=subject_slug))
            if requested_tokens < min_tokens:
                flash(f"Minimum wallet top-up is {min_tokens} tokens.", "warning")
                return redirect(url_for('payment_bp.wallet_topup', subject_slug=subject_slug))
            if requested_tokens != tokens and tokens > 0:
                zar_price_cents = max(2000, int(round(zar_price_cents * (requested_tokens / tokens))))
                tokens = requested_tokens
    if quote.get('price_id'):
        from app.payments.country_prices import programme_product_quote
        latest = programme_product_quote(subject_slug, 'wallet_topup', quote.get('country'))
        if subject_slug == 'billing' or (subject_slug == 'mechanic' and quote.get('allow_custom_tokens')):
            if (latest['id'], latest['price_version']) != (quote['price_id'], quote['price_version']):
                flash('Country pricing changed. Review the current amount before paying.', 'warning')
                return redirect(url_for('payment_bp.wallet_topup', subject_slug=subject_slug))
            zar_price_cents = max(2000, int(round((tokens * 100) * (latest['zar_amount_cents'] / latest['local_amount_cents']))))
        elif (latest['id'],latest['price_version'],latest['zar_amount_cents']) != (quote['price_id'],quote['price_version'],quote['amount_cents']):
            flash('Country pricing changed. Review the current amount before paying.', 'warning')
            return redirect(url_for('payment_bp.wallet_topup',subject_slug=subject_slug))
    session['topup_user_id'] = current_user.id

    # For Paystack, we MUST use ZAR if the local currency isn't supported by their active channels.
    # We will just charge in ZAR across the board for wallet topups to be safe.
    session["topup_amount_cents"] = zar_price_cents
    session["topup_currency"] = "ZAR"
    session["topup_tokens"] = tokens
    
    # Send directly to the unified Paystack handler using the generic format
    checkout_subject = f"{subject_slug}_topup"
    
    return redirect(url_for('paystack_bp.paystack_start', subject=checkout_subject, email=current_user.email))


def _parse_iso_date(raw_val):
    from datetime import date
    if not raw_val:
        return None
    s = str(raw_val).strip()
    if not s:
        return None
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


@payment_bp.get("/wallet/ledger/<subject_slug>/preview", endpoint="wallet_ledger_preview")
def wallet_ledger_preview(subject_slug):
    from flask_login import current_user
    if not current_user.is_authenticated:
        return redirect(url_for("auth_bp.login"))

    auth_subject = AuthSubject.query.filter_by(slug=subject_slug).first()
    if not auth_subject:
        flash(f"Invalid module: {subject_slug}", "error")
        return redirect("/")

    from app.program_subscriptions import build_wallet_ledger_statement, billing_now
    date_from = _parse_iso_date(request.args.get("date_from"))
    date_to = _parse_iso_date(request.args.get("date_to"))
    statement = build_wallet_ledger_statement(
        current_user.id,
        date_from=date_from,
        date_to=date_to,
        session=db.session,
    )
    programme_label = (
        "Property Management" if subject_slug == "billing"
        else ("ProTrade" if subject_slug == "mechanic" else (auth_subject.name or "AIT Token Wallet"))
    )
    return render_template(
        "wallet_ledger_preview.html",
        subject_slug=subject_slug,
        programme_label=programme_label,
        statement=statement,
        generated_at=billing_now().strftime("%d %b %Y, %H:%M SAST"),
        date_from_str=date_from.isoformat() if date_from else "",
        date_to_str=date_to.isoformat() if date_to else "",
    )


@payment_bp.get("/wallet/ledger/<subject_slug>/pdf", endpoint="wallet_ledger_pdf")
def wallet_ledger_pdf(subject_slug):
    from flask import Response
    from flask_login import current_user
    if not current_user.is_authenticated:
        return redirect(url_for("auth_bp.login"))

    auth_subject = AuthSubject.query.filter_by(slug=subject_slug).first()
    if not auth_subject:
        flash(f"Invalid module: {subject_slug}", "error")
        return redirect("/")

    from app.program_subscriptions import build_wallet_ledger_statement, render_wallet_ledger_pdf
    date_from = _parse_iso_date(request.args.get("date_from"))
    date_to = _parse_iso_date(request.args.get("date_to"))
    statement = build_wallet_ledger_statement(
        current_user.id,
        date_from=date_from,
        date_to=date_to,
        session=db.session,
    )
    programme_label = (
        "Property Management" if subject_slug == "billing"
        else ("ProTrade" if subject_slug == "mechanic" else (auth_subject.name or "AIT Token Wallet"))
    )
    pdf_bytes = render_wallet_ledger_pdf(
        statement,
        user_name=getattr(current_user, "name", None) or getattr(current_user, "email", "AIT User"),
        user_email=getattr(current_user, "email", ""),
        programme_label=programme_label,
    )
    safe_slug = "".join(ch for ch in subject_slug if ch.isalnum() or ch in ("_", "-")) or "wallet"
    return Response(
        pdf_bytes,
        mimetype="application/pdf",
        headers={
            "Content-Disposition": f'attachment; filename="ait_wallet_ledger_{safe_slug}.pdf"',
            "Cache-Control": "private, no-store",
        },
    )


from app.extensions import csrf as _payment_csrf


@payment_bp.post("/internal/cron/pm-subscriptions", endpoint="cron_pm_subscriptions")
@_payment_csrf.exempt
def cron_pm_subscriptions():
    """Secret-authenticated daily renewal sweep endpoint for external/Render cron triggers.

    Disabled (HTTP 503) unless ``AIT_SUBSCRIPTION_CRON_SECRET`` (>= 16 chars) is configured.
    Never logs or echoes the secret in responses.
    """
    import hmac
    import os
    from flask import current_app, jsonify

    configured = (
        current_app.config.get("AIT_SUBSCRIPTION_CRON_SECRET")
        or os.environ.get("AIT_SUBSCRIPTION_CRON_SECRET")
        or ""
    ).strip()
    if len(configured) < 16:
        resp = jsonify({"error": "disabled", "message": "Scheduled cron endpoint is not configured."})
        resp.status_code = 503
        resp.headers["Cache-Control"] = "private, no-store, max-age=0"
        return resp

    provided = (request.headers.get("X-AIT-Cron-Secret") or "").strip()
    if not provided or not hmac.compare_digest(provided, configured):
        resp = jsonify({"error": "forbidden"})
        resp.status_code = 403
        resp.headers["Cache-Control"] = "private, no-store, max-age=0"
        return resp

    body = request.get_json(silent=True) if request.is_json else None
    raw_dry = request.args.get("dry_run")
    if raw_dry is None and isinstance(body, dict):
        raw_dry = body.get("dry_run")
    dry_run = str(raw_dry).strip().lower() in ("1", "true", "yes") if raw_dry is not None else False

    from app.program_subscriptions import run_pm_monthly_subscription_sweep
    summary = run_pm_monthly_subscription_sweep(
        trigger="scheduled",
        dry_run=dry_run,
        session=db.session,
    )
    resp = jsonify({"ok": True, **summary})
    resp.headers["Cache-Control"] = "private, no-store, max-age=0"
    return resp

