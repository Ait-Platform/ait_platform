from app.models.auth import DirectMessage
from app.models.mechanic import MechShop, MechCatalogPart


from flask import render_template, redirect, url_for, flash, request, session, current_app
from flask_login import login_required, current_user
from sqlalchemy import text
from app.extensions import db
from . import mechanic_bp

AVAILABLE_TRADES = [
    ('mechanic', 'General Mechanic'),
    ('carpentry', 'Carpentry'),
    ('boq', 'Bill of Quantities'),
    ('plumbing', 'Plumbing'),
    ('electrical', 'Electrical'),
    ('painting', 'Painting'),
    ('building', 'Building'),
    ('general', 'General Works'),
    ('panel', 'Panel Beater'),
    ('auto_elec', 'Auto Electrician'),
    ('generic', 'Generic Business'),
    ('protrade', 'ProTrade Default')
]


def ensure_sender_profile_synced(shop):
    """Sync active shop profile with SenderProfile for Debtors/Company Register."""
    if not shop or not shop.business_name:
        return
    try:
        from app.models.debtors import SenderProfile
        sp = SenderProfile.query.filter_by(user_id=shop.user_id, business_name=shop.business_name).first()
        if not sp:
            sp = SenderProfile.query.filter_by(user_id=shop.user_id, is_default=True).first()
        if not sp:
            sp = SenderProfile(user_id=shop.user_id, is_default=True)
            db.session.add(sp)
        sp.business_name = shop.business_name
        sp.address = shop.address
        sp.phone = shop.phone
        sp.email = shop.email
        sp.logo_url = shop.logo_url
        sp.letterhead_url = shop.letterhead_url
        sp.use_custom_letterhead = shop.use_custom_letterhead
        db.session.commit()
    except Exception as e:
        db.session.rollback()


def registered_trade_name(shop):
    trade = (shop.trade or 'mechanic') if shop else 'mechanic'
    return dict(AVAILABLE_TRADES).get(trade, trade.replace('_', ' ').title())


def price_list_shop():
    """Validate explicit shop context; a posted trade cannot change scope."""
    from flask import abort
    raw_id = request.form.get('shop_id') if request.method == 'POST' else request.args.get('shop_id')
    if raw_id is not None:
        try:
            shop_id = int(raw_id)
        except (ValueError, TypeError):
            abort(404)
        shop = MechShop.query.filter_by(id=shop_id, user_id=current_user.id).first()
        if not shop:
            abort(404)
        return shop
    return get_active_shop(current_user.id, shop_id=session.get('active_shop_id'))


def price_list_query(shop):
    """Scoped items plus the unchanged legacy mechanic baseline."""
    from sqlalchemy import and_, or_
    trade = shop.trade or 'mechanic'
    scoped = and_(MechCatalogPart.user_id == shop.user_id,
                  MechCatalogPart.shop_id == shop.id, MechCatalogPart.trade == trade)
    legacy = and_(MechCatalogPart.shop_id.is_(None),
                  or_(MechCatalogPart.trade.is_(None), MechCatalogPart.trade == 'mechanic'))
    if trade != 'mechanic':
        return MechCatalogPart.query.filter(scoped)
    # Pre-scope custom prices belong to the owner's first mechanic profile.
    legacy_shop = MechShop.query.filter(
        MechShop.user_id == shop.user_id,
        or_(MechShop.trade == 'mechanic', MechShop.trade.is_(None), MechShop.trade == '')
    ).order_by(MechShop.id).first()
    legacy_owner = MechCatalogPart.user_id == shop.user_id if legacy_shop and legacy_shop.id == shop.id else False
    return MechCatalogPart.query.filter(or_(scoped, and_(legacy, or_(MechCatalogPart.user_id.is_(None), legacy_owner))))


def selected_price_list(shop):
    # Shop prices override owner legacy prices, which override global defaults.
    parts = price_list_query(shop).order_by(MechCatalogPart.id).all()
    parts.sort(key=lambda p: (p.user_id is not None, p.shop_id is not None))
    by_name = {p.part_name.lower().strip(): p for p in parts}
    return sorted(by_name.values(), key=lambda p: p.part_name.lower())


def shop_register_rows(user_id):
    """Display canonical saved shops without creating customer or shop copies."""
    shops = MechShop.query.filter(
        MechShop.user_id == user_id,
        MechShop.business_name.isnot(None),
        MechShop.business_name != ''
    ).order_by(MechShop.created_at.desc(), MechShop.id.desc()).all()
    biz_map = {}
    try:
        from app.program_mechanic.pt_pricing import get_shop_business_map
        biz_map = get_shop_business_map(user_id, session=db.session)
    except Exception:
        biz_map = {}
    return [{
        'shop': shop,
        'contact': ' | '.join(p for p in (shop.phone, shop.email) if p),
        'service': dict(AVAILABLE_TRADES).get(shop.trade, shop.trade or 'General Mechanic'),
        'status': 'Saved shop',
        'status_badge_class': 'bg-emerald-100 text-emerald-800',
        'business_id': biz_map.get(shop.id, {}).get('business_id'),
        'business_group_name': biz_map.get(shop.id, {}).get('business_name'),
    } for shop in shops if shop.business_name.strip()]


def get_active_shop(user_id, trade=None, shop_id=None):
    """Resolve the active shop profile for the operator and selected trade.

    Self-healing & Resilience:
    - If a specific trade or shop_id is requested, prioritize it.
    - If a completed profile exists with business_name but non-active status, heals onboarding_status to 'active'.
    - If no MechShop is found, checks Debtors SenderProfile (Company Register) and backfills.
    - Synchronizes to SenderProfile so it appears in the Company Register without duplicating records.
    """
    from app.models.mechanic import MechShop
    from app.models.debtors import SenderProfile

    # 1. By explicit shop_id
    if shop_id:
        shop = MechShop.query.filter_by(id=shop_id, user_id=user_id).first()
        if shop:
            return shop

    # 2. By explicit trade
    target_trade = trade or session.get("active_trade")
    if target_trade:
        shop = MechShop.query.filter_by(user_id=user_id, trade=target_trade).first()
        if shop:
            if shop.onboarding_status != 'active' and shop.business_name:
                shop.onboarding_status = 'active'
                try:
                    db.session.commit()
                except Exception:
                    db.session.rollback()
            return shop

    # 3. By session active_shop_id
    sess_shop_id = session.get("active_shop_id")
    if sess_shop_id:
        shop = MechShop.query.filter_by(id=sess_shop_id, user_id=user_id).first()
        if shop:
            return shop

    # 4. Standard active shop
    shop = MechShop.query.filter_by(user_id=user_id, onboarding_status='active').first()
    if shop:
        return shop

    # 5. Happiness profile repair: check any shop record where business_name was completed
    shop = MechShop.query.filter(
        MechShop.user_id == user_id,
        MechShop.business_name.isnot(None),
        MechShop.business_name != ''
    ).first()
    if shop:
        shop.onboarding_status = 'active'
        if not getattr(shop, 'trade', None):
            shop.trade = 'mechanic'
        try:
            db.session.commit()
        except Exception:
            db.session.rollback()
        return shop

    # 6. Fallback from Debtors SenderProfile (Company Register)
    sp = SenderProfile.query.filter_by(user_id=user_id).order_by(SenderProfile.is_default.desc(), SenderProfile.id.desc()).first()
    if sp and sp.business_name:
        shop = MechShop.query.filter_by(user_id=user_id).first()
        if not shop:
            shop = MechShop(user_id=user_id)
            db.session.add(shop)
        shop.business_name = sp.business_name
        shop.address = sp.address
        shop.phone = sp.phone
        shop.email = sp.email
        shop.logo_url = sp.logo_url
        shop.letterhead_url = sp.letterhead_url
        shop.use_custom_letterhead = sp.use_custom_letterhead
        shop.onboarding_status = 'active'
        shop.trade = getattr(shop, 'trade', None) or 'mechanic'
        try:
            db.session.commit()
        except Exception:
            db.session.rollback()
        return shop

    # 7. Fallback to any existing record
    return MechShop.query.filter_by(user_id=user_id).first()


from app.models.mechanic import MechClient, MechVehicle, MechJobCard, MechInvoice
from datetime import datetime, timedelta
import os
import time
from werkzeug.utils import secure_filename


@mechanic_bp.context_processor
def inject_currency():
    if current_user.is_authenticated:
        from app.models.auth import AuthSubject, UserEnrollment
        subject = AuthSubject.query.filter_by(slug='mechanic').first()
        if subject:
            enrollment = UserEnrollment.query.filter_by(
                user_id=current_user.id, subject_id=subject.id).first()
            if enrollment and enrollment.local_currency:
                curr = enrollment.local_currency.upper()
                sym_map = {'ZAR': 'R ', 'USD': '$ ', 'EUR': '€ ', 'GBP': '£ ',
                           'AUD': '$ ', 'CAD': '$ ', 'NGN': '₦ ', 'KES': 'KSh ', 'GHS': 'GH₵ '}
                sym = sym_map.get(curr, curr + ' ') if curr else ''
                return dict(currency_sym=sym)
    # Default fallback for unauthenticated or un-enrolled
    return dict(currency_sym='R ')


@mechanic_bp.before_request
def enforce_pt_subscription_readonly_guard():
    """Server-side read-only enforcement when a ProTrade subscription is suspended.

    Retains full read access to existing shops, debtors, Price Lists, quotations, invoices,
    statements, BOQs, Preview, Print, Download, Wallet, and Purchase Tokens.
    Blocks operational data creation and modification strictly at the server level when
    status is ``suspended`` and global PT monthly billing is ON.
    """
    from flask import jsonify
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return None
    if not current_user or not getattr(current_user, "is_authenticated", False):
        return None

    ep = request.endpoint or ""
    if ep in (
        "mechanic_bp.about",
        "mechanic_bp.price_page",
        "mechanic_bp.protrade_pricing",
        "mechanic_bp.protrade_vat_settings",
        "mechanic_bp.boq_preparation_report",
    ):
        return None

    # Allow strictly read-only preview/print/download paths if ever invoked via POST
    path_lower = (request.path or "").lower()
    readonly_segments = ("/preview", "/download", "/pdf", "/print")
    mutating_segments = ("/save", "/create", "/delete", "/post", "/update", "/edit", "/add", "/remove", "/archive", "/generate", "/invoice", "/issue")
    if any(seg in path_lower for seg in readonly_segments) and not any(mut in path_lower for mut in mutating_segments):
        return None

    try:
        from app.program_subscriptions import get_pt_subscription_state, is_pt_monthly_billing_enabled
        if not is_pt_monthly_billing_enabled(session=db.session):
            return None
        st = get_pt_subscription_state(int(current_user.id), evaluate_due=True, session=db.session)
    except Exception:
        return None

    if not st.get("is_read_only"):
        return None

    msg = (
        f"Monthly subscription due — your ProTrade workspace is currently read-only. "
        f"Required: {st['required_tariff_display']} tokens. "
        f"Available: {st['available_balance_display']} tokens. "
        f"Shortfall: {st['shortfall_display']} tokens. "
        f"Purchase tokens in your Token Wallet to restore full access."
    )
    wants_json = request.is_json or (
        "application/json" in (request.headers.get("Accept") or "")
        and "text/html" not in (request.headers.get("Accept") or "")
    )
    if wants_json:
        return jsonify({
            "error": "subscription_suspended_readonly",
            "message": msg,
            "required_tokens": str(st["required_tariff"]),
            "available_tokens": str(st["available_balance"]),
            "shortfall_tokens": str(st["shortfall"]),
            "wallet_url": url_for("payment_bp.wallet_topup", subject_slug="mechanic"),
        }), 402
    flash(msg, "warning")
    return redirect(url_for("payment_bp.wallet_topup", subject_slug="mechanic"))


@mechanic_bp.route("/mechanic/about")
def about():
    return render_template("program_mechanic/about.html")


@mechanic_bp.route("/mechanic/communication-logs")
@login_required
def communication_logs():
    from app.models.auth import InviteLog
    logs = InviteLog.query.filter_by(
        sender_id=current_user.id, program_slug="mechanic").order_by(InviteLog.sent_at.desc()).all()
    return render_template("shared/invite_logs_page.html", logs=logs, is_admin_view=False, back_url=url_for("mechanic_bp.mechanic_dashboard"))


@mechanic_bp.route("/mechanic/price")
def price_page():
    from app.models.auth import AuthSubject
    from app.geo_service import DEFAULT_COUNTRY_CODE, list_active_countries
    from app.program_pricing import CURRENCY_SYMBOLS
    from app.program_mechanic.pt_pricing import (
        pt_pricing_config,
        resolve_pt_local_currency,
    )
    from app.protrade_pricing import LABELS as PROTRADE_TX_LABELS, current_prices as protrade_current_prices

    subject = AuthSubject.query.filter(
        db.func.lower(AuthSubject.slug) == 'mechanic').first()
    if not subject:
        flash("Subject not found.", "warning")
        return redirect(url_for('public_bp.welcome'))

    countries = list_active_countries(db_session=db.session)
    valid_codes = {c["alpha2"]: c for c in countries}

    is_enrolled = False
    enrolled_cc = ""
    if current_user.is_authenticated:
        ent = db.session.execute(text("""
            SELECT ue.country_code
              FROM user_enrollment ue
              JOIN auth_subject s ON s.id = ue.subject_id
             WHERE ue.user_id = :uid AND lower(s.slug) = 'mechanic'
             ORDER BY ue.id DESC
             LIMIT 1
        """), {"uid": current_user.id}).mappings().first()
        if ent:
            is_enrolled = True
            enrolled_cc = (ent["country_code"] or "").strip().upper()

    requested_cc = (
        request.args.get("country_code")
        or request.args.get("country")
        or ""
    ).strip().upper()
    session_cc = (session.get("country_code") or "").strip().upper()

    if requested_cc and (not valid_codes or requested_cc in valid_codes):
        selected_country_code = requested_cc
    elif enrolled_cc and (not valid_codes or enrolled_cc in valid_codes):
        selected_country_code = enrolled_cc
    elif session_cc and (not valid_codes or session_cc in valid_codes):
        selected_country_code = session_cc
    else:
        selected_country_code = DEFAULT_COUNTRY_CODE

    session["country_code"] = selected_country_code

    pt_currency = resolve_pt_local_currency(
        country_code=selected_country_code,
        session=db.session,
    )
    pt_pricing = pt_pricing_config(session=db.session).to_dict(
        currency_code=pt_currency["currency_code"]
    )

    if not countries:
        countries = [{
            "alpha2": selected_country_code,
            "name": "South Africa" if selected_country_code == "ZA" else selected_country_code,
            "currency": pt_currency["currency_code"] or "ZAR",
        }]

    # Current transaction tariffs remain applicable while PT monthly subscription activation is OFF.
    tx_values = protrade_current_prices()
    current_transaction_charges = [
        {"key": key, "label": label, "tokens": int(tx_values["tokens"].get(key, 0))}
        for key, label in PROTRADE_TX_LABELS.items()
    ]
    pt_subscription_active = False
    try:
        from app.program_subscriptions import is_pt_monthly_billing_enabled
        pt_subscription_active = bool(is_pt_monthly_billing_enabled(session=db.session))
    except Exception:
        pt_subscription_active = False

    return render_template(
        "program_mechanic/price.html",
        subject=subject,
        countries=countries,
        selected_country_code=selected_country_code,
        pt_pricing=pt_pricing,
        pt_currency=pt_currency,
        currency_symbols_map=CURRENCY_SYMBOLS,
        is_enrolled=is_enrolled,
        pt_subscription_active=pt_subscription_active,
        current_transaction_charges=current_transaction_charges,
    )


@mechanic_bp.route("/mechanic/mock_bill")
@login_required
def mock_bill():
    active_shop = get_active_shop(current_user.id)
    if not active_shop:
        return redirect(url_for('mechanic_bp.mechanic_dashboard'))
    return render_template("program_mechanic/mock_bill.html", shop=active_shop)


@mechanic_bp.route("/mechanic/document_preview")
@login_required
def document_preview():
    active_shop = get_active_shop(current_user.id)
    if not active_shop:
        flash("You must complete your shop setup first.", "warning")
        return redirect(url_for('mechanic_bp.mechanic_dashboard'))

    from datetime import datetime

    mock_job = {
        'id': 0,
        'job_number': 'PREVIEW-001',
        'created_at': datetime.utcnow(),
        'invoices': [{'status': 'Unpaid'}],
        'vehicle': {
            'client': {
                'id': 0,
                'name': 'John Doe',
                'phone': '555-0192',
                'email': 'john@example.com'
            },
            'make': 'Toyota',
            'model': 'Corolla',
            'year': 2019,
            'registration_number': 'ABC 123',
            'vin': 'JT1234567890'
        },
        'part_lines': [
            {'part_name': 'Brake Pads (Front)',
             'quantity': 1, 'markup_price': 850.0}
        ],
        'labor_lines': [
            {'description': 'Replace front brake pads',
                'hours': 1.5, 'rate_per_hour': 450.0}
        ]
    }

    return render_template("program_mechanic/invoice_view.html", job_card=mock_job, shop=active_shop)


@mechanic_bp.route("/mechanic/dashboard", methods=["GET", "POST"])
@login_required
def mechanic_dashboard():
    if request.args.get('shop_id') is not None:
        from flask import abort
        selected_id=request.args.get('shop_id',type=int)
        if selected_id is None or not MechShop.query.filter_by(id=selected_id,user_id=current_user.id).first():
            abort(404)
    # Auto-migrate payment_method column if it doesn't exist
    from sqlalchemy import inspect, text, func
    from app.models.mechanic import MechClient, MechVehicle
    from app.models.debtors import Debtor, SenderProfile

    if request.method == "POST":
        name = request.form.get("name", "").strip()
        if not name or len(name) > 150:
            flash("Please enter a valid client name.", "danger")
            return redirect(url_for("mechanic_bp.mechanic_dashboard"))

        existing = MechClient.query.filter(
            MechClient.user_id == current_user.id,
            func.lower(MechClient.name) == func.lower(name)
        ).first()

        if existing:
            flash("That client is already in your register. Use their existing record below.", "info")
            return redirect(url_for("mechanic_bp.mechanic_dashboard"))

        contact = request.form.get("contact", "").strip()
        phone = request.form.get("phone", "").strip()
        email = request.form.get("email", "").strip()
        if contact and not phone and not email:
            if "@" in contact:
                email = contact
            else:
                phone = contact
        service = request.form.get("service", "").strip()

        client = MechClient(
            user_id=current_user.id,
            name=name,
            phone=phone or None,
            email=email or None
        )
        db.session.add(client)
        db.session.flush()

        # Sync to Debtor record
        sender_profile = SenderProfile.query.filter_by(user_id=current_user.id, is_default=True).first()
        debtor = Debtor(
            user_id=current_user.id,
            name=client.name,
            phone=client.phone,
            email=client.email,
            slug_reference='mechanic',
            reference_id=client.id,
            sender_profile_id=sender_profile.id if sender_profile else None
        )
        db.session.add(debtor)

        if service:
            vehicle = MechVehicle(
                client_id=client.id,
                make=service[:50]
            )
            db.session.add(vehicle)
            db.session.flush()
            import uuid
            job_card = MechJobCard(
                job_number=f"JOB-{uuid.uuid4().hex[:6].upper()}",
                vehicle_id=vehicle.id,
                status='Active',
                description=service
            )
            db.session.add(job_card)

        db.session.commit()
        flash(f"Client '{name}' added successfully.", "success")
        return redirect(url_for("mechanic_bp.mechanic_dashboard"))

    try:
        inspector = inspect(db.engine)
        columns = [col['name'] for col in inspector.get_columns('mech_job_cards')]
        if 'payment_method' not in columns:
            # Handle SQLite vs Postgres
            if db.engine.dialect.name == 'sqlite':
                db.session.execute(text("ALTER TABLE mech_job_cards ADD COLUMN payment_method VARCHAR(50) DEFAULT 'EFT'"))
            else:
                db.session.execute(text("ALTER TABLE mech_job_cards ADD COLUMN payment_method VARCHAR(50) DEFAULT 'EFT'"))
            db.session.commit()
    except Exception as e:
        current_app.logger.error(f"Migration error: {e}")

    # Attempt to auto-upgrade the table if missing
    try:
        db.session.execute(text('ALTER TABLE mech_job_cards ADD COLUMN next_service_due VARCHAR(100);'))
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        
    try:
        db.session.execute(text('ALTER TABLE mech_job_cards ADD COLUMN IF NOT EXISTS next_service_due VARCHAR(100);'))
        db.session.commit()
    except Exception as e:
        db.session.rollback()

    # Multi-trade handling: determine selected trade or shop
    selected_trade = request.args.get("trade")
    selected_shop_id = request.args.get("shop_id", type=int)
    if selected_trade:
        session["active_trade"] = selected_trade
    elif selected_shop_id:
        session["active_shop_id"] = selected_shop_id

    # Auto-migrate trade column on mech_shops if needed
    try:
        inspector = inspect(db.engine)
        columns = [col['name'] for col in inspector.get_columns('mech_shops')]
        if 'trade' not in columns:
            db.session.execute(text("ALTER TABLE mech_shops ADD COLUMN trade VARCHAR(50) DEFAULT 'mechanic'"))
            db.session.commit()
    except Exception as e:
        db.session.rollback()

    active_shop = get_active_shop(current_user.id, trade=selected_trade, shop_id=selected_shop_id)
    if active_shop:
        ensure_sender_profile_synced(active_shop)
        current_trade = getattr(active_shop, 'trade', 'mechanic') or 'mechanic'
    else:
        current_trade = selected_trade or session.get("active_trade") or "mechanic"

    session["active_trade"] = current_trade
    if active_shop:
        session["active_shop_id"] = active_shop.id

    # Query all user shops for trade switcher
    user_shops = MechShop.query.filter_by(user_id=current_user.id).all()
    shops_by_trade = {}
    for s in user_shops:
        t = getattr(s, 'trade', None) or 'mechanic'
        if t not in shops_by_trade or s.onboarding_status == 'active':
            shops_by_trade[t] = s

    draft_shop = MechShop.query.filter(
        MechShop.user_id == current_user.id,
        MechShop.onboarding_status.like('draft_%')
    ).first()

    job_cards = MechJobCard.query.order_by(
        MechJobCard.created_at.desc()).limit(10).all()

    # Consultancy clients are shops; their debtors live in the shop register.
    client_rows = shop_register_rows(current_user.id)

    # Seed some default parts if none exist
    if MechCatalogPart.query.count() == 0:
        default_parts = [
            MechCatalogPart(part_name='Brake Pads',
                            category='Brakes', default_price=450.0),
            MechCatalogPart(part_name='Oil Filter',
                            category='Engine', default_price=120.0),
            MechCatalogPart(part_name='Spark Plug',
                            category='Engine', default_price=80.0),
            MechCatalogPart(part_name='Air Filter',
                            category='Engine', default_price=150.0),
            MechCatalogPart(part_name='Wiper Blades',
                            category='Exterior', default_price=200.0),
            MechCatalogPart(part_name='Battery',
                            category='Electrical', default_price=1200.0)
        ]
        db.session.bulk_save_objects(default_parts)
        db.session.commit()

    from app.models.auth import AitTokenWallet
    wallet = AitTokenWallet.query.filter_by(user_id=current_user.id).first()

    business_identity_ready = False
    user_businesses = []
    shop_business_map = {}
    try:
        from app.program_mechanic.pt_pricing import (
            business_identity_schema_ready,
            get_shop_business_map,
            list_user_businesses,
        )
        business_identity_ready = business_identity_schema_ready(db.session)
        if business_identity_ready:
            user_businesses = list_user_businesses(current_user.id, session=db.session)
            shop_business_map = get_shop_business_map(current_user.id, session=db.session)
    except Exception:
        business_identity_ready = False

    pt_subscription = None
    try:
        from app.program_subscriptions import get_pt_subscription_state
        pt_subscription = get_pt_subscription_state(
            int(current_user.id),
            evaluate_due=True,
            session=db.session,
        )
        wallet = AitTokenWallet.query.filter_by(user_id=current_user.id).first()
    except Exception:
        try:
            db.session.rollback()
        except Exception:
            pass
        pt_subscription = None

    return render_template("program_mechanic/dashboard.html",
                           job_cards=job_cards,
                           draft_shop=draft_shop,
                           active_shop=active_shop,
                           wallet=wallet,
                           pt_subscription=pt_subscription,
                           clients=client_rows,
                           client_rows=client_rows,
                           available_trades=AVAILABLE_TRADES,
                           current_trade=current_trade,
                           active_trade_name=registered_trade_name(active_shop),
                           shops_by_trade=shops_by_trade,
                           user_shops=user_shops,
                           business_identity_ready=business_identity_ready,
                           user_businesses=user_businesses,
                           shop_business_map=shop_business_map)


@mechanic_bp.route("/mechanic/client/<int:client_id>", methods=["GET"])
@login_required
def view_client(client_id):
    from app.models.mechanic import MechClient
    from app.models.debtors import Debtor, SenderProfile

    client = MechClient.query.filter_by(id=client_id, user_id=current_user.id).first_or_404()

    debtor = Debtor.query.filter_by(reference_id=client.id, slug_reference='mechanic', user_id=current_user.id).first()
    if not debtor:
        debtor = Debtor.query.filter_by(name=client.name, slug_reference='mechanic', user_id=current_user.id).first()
    if not debtor:
        sender_profile = SenderProfile.query.filter_by(user_id=current_user.id, is_default=True).first()
        debtor = Debtor(
            user_id=current_user.id,
            name=client.name,
            phone=client.phone,
            email=client.email,
            slug_reference='mechanic',
            reference_id=client.id,
            sender_profile_id=sender_profile.id if sender_profile else None
        )
        db.session.add(debtor)
        db.session.commit()
    elif not debtor.reference_id:
        debtor.reference_id = client.id
        db.session.commit()

    return redirect(url_for('mechanic_bp.client_ledger', debtor_id=debtor.id))


@mechanic_bp.route("/mechanic/client/add", methods=["POST"])
@login_required
def add_client():
    return mechanic_dashboard()


@mechanic_bp.route("/mechanic/onboarding/start", methods=["POST"])
@login_required
def onboarding_start():
    import time
    time.sleep(2)  # Simulate AI processing

    draft_shop = MechShop.query.filter(
        MechShop.user_id == current_user.id,
        MechShop.onboarding_status.like('draft_%')
    ).first()

    if not draft_shop:
        draft_shop = MechShop(
            user_id=current_user.id,
            business_name="Extracted Business Name",
            address="123 Extracted Street",
            phone="555-1234",
            email="extracted@example.com",
            terms_and_conditions="Payment strictly within 30 days.",
            onboarding_status='draft_review'
        )
        db.session.add(draft_shop)
        db.session.commit()

    return redirect(url_for("mechanic_bp.mechanic_dashboard", view='review'))


@mechanic_bp.route("/mechanic/onboarding/process", methods=["POST"])
@login_required
def onboarding_process():
    from flask import abort
    trade = (request.form.get("trade") or session.get("active_trade") or "mechanic").strip()
    business_mode = (request.form.get("business_mode") or "").strip().lower()
    raw_business_id = (request.form.get("business_id") or "").strip()
    target_business_id = None
    if business_mode == "existing" or raw_business_id:
        if raw_business_id:
            try:
                target_business_id = int(raw_business_id)
            except (TypeError, ValueError):
                abort(400, description="Select a valid independent business.")
        elif business_mode == "existing":
            abort(400, description="Select an existing independent business to link this shop to.")
    create_new_business = business_mode == "new"

    # An edited register row keeps its identity and owner. Explicit business_mode='new'
    # creates a separate independent business/shop even if another business already uses
    # the same trade. Explicit business_mode='existing' links an additional trade/branch
    # under an existing owned independent business without creating a duplicate client.
    shop = None
    shop_id = request.form.get("shop_id", type=int)
    if request.form.get("shop_id") and not create_new_business:
        selected = MechShop.query.filter_by(id=shop_id, user_id=current_user.id).first()
        if not selected:
            abort(404)
        if (selected.trade or 'mechanic') == trade:
            shop = selected
    if not shop and not create_new_business and target_business_id is None:
        shop = MechShop.query.filter_by(user_id=current_user.id, trade=trade).first()
    if not shop and not create_new_business and target_business_id is None:
        shop = MechShop.query.filter(
            MechShop.user_id == current_user.id,
            (MechShop.trade.is_(None)) | (MechShop.trade == '')
        ).first()
    if not shop:
        shop = MechShop(
            user_id=current_user.id,
            trade=trade,
            onboarding_status='active'
        )
        db.session.add(shop)

    shop.trade = trade
    shop.business_name = request.form.get("business_name") or shop.business_name or "My Mechanic Shop"
    shop.address = request.form.get("address")
    shop.phone = request.form.get("phone")
    shop.email = request.form.get("email")
    if "registration_number" in request.form:
        shop.registration_number = (request.form.get("registration_number") or "").strip() or None
    shop.tax_number = request.form.get("tax_number")

    if request.form.get('vat_registered') in ('yes','no'):
        shop.vat_registered=request.form['vat_registered']=='yes'
    from app.protrade_vat import rate_for,vat_number,today
    if shop.vat_registered:
        if not vat_number(shop.tax_number):
            db.session.rollback();abort(400,description='Enter a valid VAT registration number starting with 4 (10 digits).')
        shop.vat_rate=float(rate_for(today()).rate)
    elif shop.vat_registered is False:
        shop.vat_rate=0

    shop.terms_and_conditions = request.form.get("terms_and_conditions")
    shop.bank_details = request.form.get("bank_details")
    shop.onboarding_status = 'active'
    # Default to true if a checkbox is checked, but we'll override it later if they actually have a letterhead url
    shop.use_custom_letterhead = True if request.form.get("use_custom_letterhead") else False

    logo_file = request.files.get("logo_file")
    if logo_file and logo_file.filename:
        import os
        import time
        from werkzeug.utils import secure_filename
        from flask import current_app

        filename = secure_filename(
            f"mechanic_{current_user.id}_{int(time.time())}_{logo_file.filename}")
        upload_folder = os.path.join(
            current_app.root_path, "static", "uploads", "mechanic")
        os.makedirs(upload_folder, exist_ok=True)
        logo_file.save(os.path.join(upload_folder, filename))
        shop.logo_url = filename

    letterhead_file = request.files.get("letterhead_file")
    if letterhead_file and letterhead_file.filename:
        import os
        import time
        from werkzeug.utils import secure_filename
        from flask import current_app

        lh_filename = secure_filename(
            f"mechanic_lh_{current_user.id}_{int(time.time())}_{letterhead_file.filename}")
        upload_folder = os.path.join(
            current_app.root_path, "static", "uploads", "mechanic")
        os.makedirs(upload_folder, exist_ok=True)
        letterhead_file.save(os.path.join(upload_folder, lh_filename))
        shop.letterhead_url = lh_filename
        
    if shop.letterhead_url:
        shop.use_custom_letterhead = True
    else:
        shop.use_custom_letterhead = False

    db.session.flush()
    try:
        from app.program_mechanic.pt_pricing import (
            business_identity_schema_ready,
            create_or_link_shop_business,
        )
        if business_identity_schema_ready(db.session):
            create_or_link_shop_business(
                user_id=current_user.id,
                shop_id=shop.id,
                business_name=shop.business_name,
                registration_number=getattr(shop, "registration_number", None),
                tax_number=shop.tax_number,
                contact_email=shop.email,
                contact_phone=shop.phone,
                target_business_id=target_business_id,
                create_new_business=create_new_business,
                session=db.session,
            )
    except LookupError as exc:
        db.session.rollback()
        abort(404, description=str(exc))

    if trade == "boq":
        from app.program_mechanic.project_boq import initialise_shop_boq
        if initialise_shop_boq(current_user.id, shop.id, session=db.session) is None:
            flash("BOQ workspace is unavailable until its existing tables are available. Save Shop Setup again once available to initialise it.", "warning")

    db.session.commit()

    # Commence ProTrade monthly subscription on first qualifying independent business
    # (no-op when global PT monthly billing activation is OFF).
    try:
        from app.program_subscriptions import commence_pt_subscription_on_first_business
        from app.program_pricing import format_tokens
        sub_res = commence_pt_subscription_on_first_business(int(current_user.id), session=db.session)
        outcome = (sub_res or {}).get("outcome")
        if outcome == "paid":
            flash(
                f"ProTrade monthly subscription activated ({sub_res['classification_label']}: "
                f"{format_tokens(sub_res['tariff_tokens'])} tokens deducted; next renewal "
                f"{sub_res['period_end'].strftime('%d %b %Y')}).",
                "info",
            )
        elif outcome == "grace_period":
            flash(
                f"ProTrade monthly subscription due ({format_tokens(sub_res['required_tokens'])} tokens required, "
                f"{format_tokens(sub_res['available_tokens'])} available). 7-day grace period active until "
                f"{sub_res['grace_until'].strftime('%d %b %Y')}.",
                "warning",
            )
        elif outcome == "already_commenced" and sub_res.get("tariff_changed"):
            flash(
                f"Portfolio update recorded: {sub_res['upcoming_classification_label']} "
                f"({format_tokens(sub_res['upcoming_tariff'])} tokens/month) will apply at your next renewal.",
                "info",
            )
    except Exception:
        pass

    # Track selected trade & profile in session
    session["active_trade"] = trade
    session["active_shop_id"] = shop.id

    # Sync with SenderProfile for Debtors module / Company Register
    ensure_sender_profile_synced(shop)
    trade_name = dict(AVAILABLE_TRADES).get(trade, trade)
    flash(f"Shop profile for {trade_name} successfully saved!", "success")

    # Folder Management is suspended: shop registration ends independently.
    return redirect(url_for("mechanic_bp.mechanic_dashboard", trade=trade))


@mechanic_bp.route("/mechanic/intake", methods=["GET", "POST"])
@login_required
def mechanic_intake():
    # Placeholder for new vehicle intake
    if request.method == "POST":
        # Handle form submission for new client + vehicle
        flash("Vehicle intake successful (Mock)", "success")
        return redirect(url_for('mechanic_bp.mechanic_dashboard'))
    return render_template("program_mechanic/intake.html")



@mechanic_bp.route("/mechanic/client/<int:client_id>/update", methods=["POST"])
@login_required
def update_client(client_id):
    from app.models.mechanic import MechClient
    from app.models.debtors import Debtor
    client = MechClient.query.get_or_404(client_id)
    job_id = request.args.get('job_id')
    
    name = request.form.get("name")
    phone = request.form.get("phone")
    email = request.form.get("email")
    
    if name:
        client.name = name
    client.phone = phone
    client.email = email
    
    vin = request.form.get("vin")
    if job_id and vin:
        job_card = MechJobCard.query.get(job_id)
        if job_card and job_card.vehicle:
            job_card.vehicle.vin = vin
    
    # Sync with Debtors profile if it exists
    debtor = Debtor.query.filter_by(
        reference_id=client.id, slug_reference='mechanic', user_id=current_user.id).first()
    if debtor:
        if name:
            debtor.name = name
        debtor.phone = phone
        debtor.email = email
        
    db.session.commit()
    flash("Client details updated successfully.", "success")
    
    return_url = request.args.get('return_url')
    if return_url:
        return redirect(return_url)
    
    if job_id:
        return redirect(url_for('mechanic_bp.job_card_detail', id=job_id))
    return redirect(url_for('mechanic_bp.mechanic_dashboard'))

@mechanic_bp.route("/mechanic/job_card/<int:id>")
@login_required
def job_card_detail(id):
    from datetime import datetime
    from app.models.mechanic import MechCommunication
    from app.models.debtors import Debtor
    job_card = MechJobCard.query.get_or_404(id)
    from flask import abort
    if not job_card.vehicle or job_card.vehicle.client.user_id != current_user.id:
        abort(404)
    if job_card.status in ('Quote','Rejected') and job_card.shop_id is not None and job_card.debtor_id is not None and request.args.get('view')!='operations':
        if request.args.get('shop_id') is not None and request.args.get('shop_id',type=int)!=job_card.shop_id:
            abort(404)
        return redirect(url_for('mechanic_bp.mechanic_quote_items',shop_id=job_card.shop_id,debtor_id=job_card.debtor_id,quote_id=job_card.id))
    today_date = datetime.utcnow().strftime('%Y-%m-%d')
    communications = MechCommunication.query.filter_by(job_card_id=id).order_by(MechCommunication.created_at.desc()).all()
    
    client_debtor = None
    if job_card.vehicle and job_card.vehicle.client:
        client_debtor = Debtor.query.filter(
            Debtor.user_id == current_user.id,
            Debtor.slug_reference == 'mechanic',
            Debtor.name == job_card.vehicle.client.name
        ).first()

    from app.models.mechanic import MechShop
    if request.args.get('shop_id') is not None:
        from flask import abort
        active_shop = MechShop.query.filter_by(id=request.args.get('shop_id', type=int), user_id=current_user.id).first()
        if not active_shop or job_card.shop_id != active_shop.id or not job_card.vehicle or not job_card.vehicle.client or job_card.vehicle.client.user_id != current_user.id:
            abort(404)
    else:
        active_shop = get_active_shop(current_user.id)
    
    from app.models.debtors import BusinessBankAccount
    bank_account = BusinessBankAccount.query.filter_by(user_id=current_user.id).order_by(BusinessBankAccount.is_default.desc()).first()
    
    return render_template("program_mechanic/job_card.html", job_card=job_card, today_date=today_date, communications=communications, client_debtor=client_debtor, shop=active_shop, bank_account=bank_account)



@mechanic_bp.route("/mechanic/download/<int:id>", methods=["GET"])
@login_required
def download_document(id):
    from app.utils.pdf_render import html_to_pdf_bytes
    from datetime import datetime
    import io
    from flask import send_file
    
    job_card = MechJobCard.query.get_or_404(id)
    from flask import abort
    if not job_card.vehicle or job_card.vehicle.client.user_id != current_user.id:
        abort(404)
    from app.protrade_vat import invoice_output
    issued=invoice_output(job_card)
    if issued is not None:return issued

    
    client = job_card.vehicle.client if job_card.vehicle else None
    if (client and (not client.email or not client.phone)) or (job_card.vehicle and not job_card.vehicle.vin):
        flash("Please fill in the client's email, phone, and vehicle VIN before generating documents.", "warning")
        return redirect(url_for('mechanic_bp.job_card_detail', id=job_card.id))
        
    active_shop = MechShop.query.filter_by(id=job_card.shop_id,user_id=current_user.id).first_or_404() if job_card.shop_id is not None else get_active_shop(current_user.id)
    from app.models.debtors import BusinessBankAccount
    bank_account = BusinessBankAccount.query.filter_by(user_id=(active_shop.user_id if "active_shop" in locals() and active_shop else shop.user_id)).order_by(BusinessBankAccount.is_default.desc()).first()
    
    today_date = datetime.utcnow().strftime('%Y-%m-%d')
    pdf_html_content = render_template("program_mechanic/public_job_card.html", job_card=job_card, shop=active_shop, today_date=today_date, bank_account=bank_account)
    
    try:
        pdf_bytes = html_to_pdf_bytes(pdf_html_content, base_url=request.host_url)
        doc_type = "Tax_Invoice" if job_card.status not in ['Quote', 'Rejected'] else "Quote"
        file_name = f"{doc_type}_{job_card.display_document_number}.pdf"
        
        return send_file(
            io.BytesIO(pdf_bytes),
            mimetype='application/pdf',
            as_attachment=True,
            download_name=file_name
        )
    except Exception as e:
        current_app.logger.error(f"Failed to generate PDF: {e}")
        flash("Failed to generate PDF. Please try again.", "danger")
        return redirect(url_for('mechanic_bp.job_card_detail', id=id))

@mechanic_bp.route("/mechanic/email/<int:id>", methods=["GET", "POST"])
@login_required
def email_document(id):
    from app.utils.mailer import send_email, send_pdf_email
    from app.utils.pdf_render import html_to_pdf_bytes
    from datetime import datetime
    from flask_mail import Message
    from app.extensions import mail
    
    job_card = MechJobCard.query.get_or_404(id)
    from flask import abort
    if not job_card.vehicle or job_card.vehicle.client.user_id != current_user.id:
        abort(404)
    from app.protrade_vat import invoice_output
    issued=invoice_output(job_card)
    if issued is not None:return issued

    
    client = job_card.vehicle.client if job_card.vehicle else None
    if (client and (not client.email or not client.phone)) or (job_card.vehicle and not job_card.vehicle.vin):
        flash("Please fill in the client's email, phone, and vehicle VIN before generating documents.", "warning")
        return redirect(url_for('mechanic_bp.job_card_detail', id=job_card.id))

    doc_type = "SOA" if job_card.status == 'Billed' else "Quote"
    default_email = ""
    if job_card.vehicle and job_card.vehicle.client and job_card.vehicle.client.email:
        default_email = job_card.vehicle.client.email

    if request.method == "POST":
        target_email = request.form.get("email")
        if not target_email:
            flash("Please provide an email address.", "warning")
            return redirect(url_for('mechanic_bp.email_document', id=id))

        active_shop = MechShop.query.filter_by(id=job_card.shop_id,user_id=current_user.id).first_or_404() if job_card.shop_id is not None else get_active_shop(current_user.id)
        subject = f"Your {doc_type} #{job_card.display_document_number} from {active_shop.business_name if active_shop else 'AIT ProTrade'}"
        
        # VERY IMPORTANT: doc_url must be the public job card URL
        doc_url = url_for('mechanic_bp.public_job_card', job_number=job_card.job_number, _external=True)

        body = f"Hello,\n\nYour {doc_type} #{job_card.display_document_number} is ready. We have attached a PDF copy for your records.\n\nThank you for choosing us!"
        
        # Prepare HTML Email Body
        letterhead_html = ""
        if active_shop and active_shop.use_custom_letterhead and active_shop.letterhead_url:
            lh_url = url_for('static', filename=f'uploads/mechanic/{active_shop.letterhead_url}', _external=True)
            letterhead_html = f'<div style="text-align: center; margin-bottom: 20px;"><img src="{lh_url}" alt="Shop Letterhead" style="max-width: 100%; height: auto; max-height: 150px; border-radius: 8px;"></div><hr style="border: 0; border-top: 1px solid #e2e8f0; margin-bottom: 20px;">'

        html = f"""{letterhead_html}
        <div style="font-family: sans-serif; color: #334155; max-width: 600px; margin: 0 auto;">
            <p>Hello,</p>
            <p>Your {doc_type} <strong>#{job_card.display_document_number}</strong> is ready. We have attached a PDF copy for your records.</p>
            <br>
            <p>Thank you for choosing us!</p>
        </div>"""

        # Generate PDF Attachment
        today_date = datetime.utcnow().strftime('%Y-%m-%d')
        from app.models.debtors import BusinessBankAccount
        bank_account = BusinessBankAccount.query.filter_by(user_id=(active_shop.user_id if "active_shop" in locals() and active_shop else shop.user_id)).order_by(BusinessBankAccount.is_default.desc()).first()
        pdf_html_content = render_template("program_mechanic/public_job_card.html", job_card=job_card, shop=active_shop, today_date=today_date, bank_account=bank_account)
        
        success = False
        try:
            pdf_bytes = html_to_pdf_bytes(pdf_html_content, base_url=request.host_url)
            file_name = f"{'Invoice' if job_card.status == 'Billed' else 'Quote'}_{job_card.display_document_number}.pdf"
            
            msg = Message(subject=subject, recipients=[target_email], body=body, html=html)
            msg.sender = current_app.config.get("MAIL_DEFAULT_SENDER")
            msg.attach(file_name, "application/pdf", pdf_bytes)
            mail.send(msg)
            success = True
        except Exception as e:
            current_app.logger.error(f"Failed to generate/send PDF: {e}")
            # Fallback to standard email without attachment
            success = send_email(subject=subject, recipients=[target_email], body=body, html=html)

        if success:
            from app.models.mechanic import MechCommunication
            from app.models.auth import InviteLog
            
            comm = MechCommunication(
                job_card_id=job_card.id,
                comm_type="Email",
                recipient=target_email,
                message=f"Sent {doc_type} #{job_card.display_document_number}",
                status="Success"
            )
            db.session.add(comm)
            
            phone = "Unknown Client"
            if job_card.vehicle and job_card.vehicle.client:
                phone = job_card.vehicle.client.phone or f"{job_card.vehicle.client.name} (Client)"
            
            ilog = InviteLog(
                sender_id=current_user.id,
                recipient_phone=phone,
                program_slug="mechanic",
                invite_type=f"Email {doc_type} #{job_card.display_document_number}",
                status="Sent"
            )
            db.session.add(ilog)
            db.session.commit()
            
            flash(f"{doc_type} successfully emailed to {target_email}", "success")
        else:
            flash("Failed to send email. Please check server logs.", "danger")

        return redirect(url_for('mechanic_bp.job_card_detail', id=id))

    return render_template("program_mechanic/email_preview.html", job_card=job_card, doc_type=doc_type, default_email=default_email)


@mechanic_bp.route("/mechanic/job/<int:id>/approve", methods=["POST"])
@login_required
def approve_quote(id):
    from datetime import datetime
    job_card = MechJobCard.query.filter_by(id=id).populate_existing().with_for_update().first_or_404()
    from flask import abort
    if not job_card.vehicle or job_card.vehicle.client.user_id != current_user.id:
        abort(404)

    if job_card.status != 'Quote':
        flash("Only Quotes can be approved.", "warning")
        return redirect(url_for("mechanic_bp.job_card_detail", id=id))

    pop_amount_str = request.form.get("pop_amount", "0")
    pop_ref = request.form.get("pop_ref", f"POP-{job_card.job_number}")
    pop_date_str = request.form.get("pop_date")
    
    try:
        pop_amount = float(pop_amount_str) if pop_amount_str else 0.0
    except ValueError:
        pop_amount = 0.0
        
    pop_date = datetime.utcnow()
    if pop_date_str:
        try:
            pop_date = datetime.strptime(pop_date_str, '%Y-%m-%d')
        except ValueError:
            pass

    job_card.status = 'Approved'
    if pop_amount > 0:
        job_card.deposit_amount = pop_amount

    # Ensure Debtors account exists
    from app.models.debtors import Debtor, DebtorLedger
    client = job_card.vehicle.client
    debtor = Debtor.query.filter_by(id=job_card.debtor_id,shop_id=job_card.shop_id,user_id=current_user.id).first() if job_card.debtor_id is not None else Debtor.query.filter_by(reference_id=client.id,slug_reference='mechanic',user_id=current_user.id).first()

    if not debtor:
        debtor = Debtor(
            user_id=current_user.id,
            name=client.name,
            email=client.email,
            phone=client.phone,
            reference_id=client.id,
            slug_reference='mechanic'
        )
        db.session.add(debtor)
        db.session.flush()

    # Step 1: Charge the full quote amount as a Debit (if not already charged)
    existing_charge = DebtorLedger.query.filter_by(
        debtor_id=debtor.id, 
        ref=f"JOB-{job_card.job_number}", 
        kind='debit'
    ).first()
    
    # Calculate total
    labor_total = sum(l.hours * l.rate_per_hour for l in job_card.labor_lines)
    parts_total = sum(p.quantity * p.markup_price for p in job_card.part_lines)
    subtotal = labor_total + parts_total
    vat_amount = subtotal * (job_card.vat_rate / 100.0)
    job_card_total = subtotal + vat_amount

    if not existing_charge and job_card_total > 0:
        charge_ledger = DebtorLedger(
            debtor_id=debtor.id,
            txn_date=datetime.utcnow(),
            kind='debit',
            amount=int(job_card_total * 100),
            description=f'Quotation for Job #{job_card.job_number}',
            ref=f"JOB-{job_card.job_number}"
        )
        db.session.add(charge_ledger)

    # Step 2: Record the POP deposit as a Credit
    if pop_amount > 0:
        payment_ledger = DebtorLedger(
            debtor_id=debtor.id,
            txn_date=pop_date,
            kind='credit',
            amount=int(pop_amount * 100),
            description=f'Proof of Payment Deposit',
            ref=pop_ref
        )
        db.session.add(payment_ledger)

    db.session.commit()
    flash("Quotation accepted and payment recorded. Use Convert to Invoice to issue a separate invoice.", "success")
    return redirect(url_for("mechanic_bp.job_cards_list"))


@mechanic_bp.route('/mechanic/messages', methods=['GET', 'POST'])
@login_required
def messages():
    if request.method == 'POST':
        message_text = request.form.get('message')
        if message_text:
            new_msg = DirectMessage(
                user_id=current_user.id, subject='mechanic', message=message_text)
            db.session.add(new_msg)
            db.session.commit()
            flash('Message sent to Admin', 'success')
        return redirect(url_for('mechanic_bp.messages'))

    msgs = DirectMessage.query.filter_by(user_id=current_user.id, subject='mechanic').order_by(
        DirectMessage.created_at.desc()).all()
    return render_template('program_mechanic/messages.html', messages=msgs)


@mechanic_bp.route('/mechanic/output', methods=['GET','POST'])
@login_required
def protrade_output():
    from app.protrade_output import output_page
    return output_page()


@mechanic_bp.route('/mechanic/shop/<int:shop_id>/debtor/<int:debtor_id>/mechanic-quotes/<int:quote_id>/items',methods=['GET','POST'])
@login_required
def mechanic_quote_items(shop_id,debtor_id,quote_id):
    from app.protrade_mechanic_quotes import items_page
    return items_page(shop_id,debtor_id,quote_id)


@mechanic_bp.route('/mechanic/folders', methods=['GET'])
@login_required
def protrade_folders():
    from app.protrade_folders import folders_page
    return folders_page()


@mechanic_bp.route('/mechanic/folders/access', methods=['GET'])
@login_required
def protrade_folder_access():
    from app.protrade_folders import access_context
    return access_context()


@mechanic_bp.route('/mechanic/folders/email', methods=['POST'])
@login_required
def protrade_folder_email():
    from app.protrade_folders import email_history
    return email_history()


@mechanic_bp.route('/mechanic/help', methods=['GET'])
@login_required
def protrade_help():
    from app.protrade_output import support_page
    return support_page('help')


@mechanic_bp.route('/mechanic/debtors', methods=['GET'])
@login_required
def debtor_register_entry():
    from flask import abort
    identifier = request.args.get('shop_id', session.get('active_shop_id'))
    if identifier is not None:
        try:
            identifier = int(identifier)
        except (ValueError, TypeError):
            abort(404)
        return redirect(url_for('mechanic_bp.shop_debtor_register', shop_id=identifier))
    shops = MechShop.query.filter_by(user_id=current_user.id).order_by(MechShop.id).all()
    return render_template('program_mechanic/shop_debtors.html', shop=None, shops=shops, debtors=[], edit_debtor=None, documents=[], error=None)


@mechanic_bp.route('/mechanic/shop/<int:shop_id>/debtors', methods=['GET','POST'])
@login_required
def shop_debtor_register(shop_id):
    from flask import abort
    from sqlalchemy import func
    from app.models.debtors import Debtor
    from app.models.mechanic import MechClient, ProTradeBoqQuote, MechJobCard
    shop = MechShop.query.filter_by(id=shop_id, user_id=current_user.id).first()
    if not shop:
        abort(404)
    scoped = Debtor.query.filter_by(shop_id=shop.id, user_id=current_user.id)
    edit_id = request.values.get('debtor_id', type=int)
    debtor = scoped.filter_by(id=edit_id).first() if edit_id else None
    if request.values.get('debtor_id') is not None and debtor is None:
        abort(404)
    directory = Debtor.query.filter_by(user_id=current_user.id, identity_debtor_id=None)
    existing_debtors = directory.order_by(Debtor.name,Debtor.id).all()
    error, status = None, 200
    values = {}
    if request.method == 'POST':
        from app.models.auth import User
        # Serialize directory additions, linking and contact edits for this owner.
        User.query.filter_by(id=current_user.id).with_for_update().first()
        source = None
        if request.form.get('existing_debtor_id'):
            if debtor is not None:
                abort(400)
            selected = Debtor.query.filter_by(id=request.form.get('existing_debtor_id',type=int),
                user_id=current_user.id).populate_existing().first()
            if selected is None:
                abort(404)
            source = directory.filter_by(id=selected.identity_debtor_id or selected.id).populate_existing().first()
            if source is None:
                abort(404)
        values = {field: (getattr(source,field) or '') if source else request.form.get(field, '').strip()
            for field in ('name','phone','email','address')}
        if not values['name'] or len(values['name']) > 150 or len(values['phone']) > 50 or len(values['email']) > 150 or len(values['address']) > 4000:
            error, status = 'Enter a name (up to 150 characters) and valid contact details.', 400
        elif debtor is not None:
            from app.protrade_debtor_directory import update_directory_details
            identity = directory.filter_by(id=debtor.identity_debtor_id or debtor.id).populate_existing().first()
            if identity is None:
                abort(409)
            if not update_directory_details(identity, values):
                error, status = 'Another debtor with these identification details already exists in the central directory or a linked business.', 409
            else:
                db.session.commit()
                flash('Central debtor details updated for linked business accounts.', 'success')
                return redirect(url_for('mechanic_bp.shop_debtor_register',shop_id=shop.id,debtor_id=debtor.id))
        else:
            if source is None:
                source = directory.filter(func.lower(Debtor.name) == values['name'].lower(),
                    func.coalesce(Debtor.phone, '') == values['phone'],
                    func.coalesce(Debtor.email, '') == values['email']).order_by(Debtor.id).populate_existing().first()
            if source:
                linked = scoped.filter((Debtor.id==source.id) | (Debtor.identity_debtor_id==source.id)).first()
                if linked:
                    return redirect(url_for('mechanic_bp.shop_debtor_register',shop_id=shop.id,debtor_id=linked.id))
                values = {field:getattr(source,field) or '' for field in ('name','phone','email','address')}
            duplicate = scoped.filter(func.lower(Debtor.name) == values['name'].lower(),
                func.coalesce(Debtor.phone, '') == values['phone'],
                func.coalesce(Debtor.email, '') == values['email']).first()
            if duplicate:
                # An explicit directory selection can attach an independent legacy
                # account without replacing its client ID or financial history.
                if source and request.form.get('existing_debtor_id') and duplicate.identity_debtor_id is None:
                    dependants = Debtor.query.filter_by(user_id=current_user.id,identity_debtor_id=duplicate.id).first()
                    if dependants is None:
                        client = MechClient.query.filter_by(id=duplicate.reference_id,shop_id=shop.id,user_id=current_user.id).first()
                        if client is None:
                            abort(409)
                        duplicate.identity_debtor_id = source.id
                        for record in (duplicate,client):
                            for field,value in values.items():
                                setattr(record,field,value)
                        db.session.commit()
                flash('This debtor already has an account in this business.', 'info')
                return redirect(url_for('mechanic_bp.shop_debtor_register',shop_id=shop.id,debtor_id=duplicate.id))
            debtor = Debtor(user_id=current_user.id, shop_id=shop.id, slug_reference='protrade',
                opening_balance=0, identity_debtor_id=source.id if source else None)
            client = MechClient(user_id=current_user.id, shop_id=shop.id, name=values['name'])
            db.session.add(client)
            db.session.flush()
            debtor.reference_id = client.id
            db.session.add(debtor)
            for field, value in values.items():
                setattr(debtor, field, value)
                setattr(client, field, value)
            db.session.commit()
            flash('Debtor linked to this business.', 'success')
            return redirect(url_for('mechanic_bp.shop_debtor_register',shop_id=shop.id,debtor_id=debtor.id))
    documents = []
    if debtor:
        for quote in ProTradeBoqQuote.query.filter_by(shop_id=shop.id, user_id=current_user.id, debtor_id=debtor.id).order_by(ProTradeBoqQuote.id.desc()).all():
            documents.append(dict(number=quote.display_quote_number, label='Draft quotation' if quote.is_draft else 'Quotation',
                                  href=url_for('mechanic_bp.carpentry_quote_view', shop_id=shop.id, quote_id=quote.id)))
        for job in MechJobCard.query.filter_by(shop_id=shop.id, debtor_id=debtor.id).join(MechVehicle).join(MechClient).filter(MechClient.user_id==current_user.id).order_by(MechJobCard.id.desc()).all():
            documents.append(dict(number=job.job_number, label='Draft quotation' if job.is_draft and job.status=='Quote' else job.status, href=url_for('mechanic_bp.job_card_detail',id=job.id,shop_id=shop.id)))
    return render_template('program_mechanic/shop_debtors.html', shop=shop, shops=[], debtors=scoped.order_by(Debtor.name,Debtor.id).all(),
                           edit_debtor=debtor, documents=documents, values=values, error=error, existing_debtors=existing_debtors), status


@mechanic_bp.route('/mechanic/shop/<int:shop_id>/debtor/<int:debtor_id>/quote', methods=['GET','POST'])
@login_required
def debtor_quote(shop_id, debtor_id):
    from flask import abort
    from app.models.debtors import Debtor
    shop = MechShop.query.filter_by(id=shop_id, user_id=current_user.id).first()
    debtor = Debtor.query.filter_by(id=debtor_id, shop_id=shop_id, user_id=current_user.id).first()
    if not shop or not debtor:
        abort(404)
    return register_trade_quote(shop_id, debtor.reference_id, debtor_id=debtor.id)


@mechanic_bp.route('/mechanic/shop/<int:shop_id>/debtor/<int:debtor_id>/quotes/new', methods=['POST'])
@login_required
def new_debtor_quote(shop_id, debtor_id):
    from flask import abort
    from app.models.debtors import Debtor
    from app.models.mechanic import ProTradeBoqQuote, MechJobCard
    shop = MechShop.query.filter_by(id=shop_id, user_id=current_user.id).first()
    debtor = Debtor.query.filter_by(id=debtor_id, shop_id=shop_id, user_id=current_user.id).first()
    if not shop or not debtor:
        abort(404)
    # Serialize concurrent explicit New Quote requests for this debtor.
    Debtor.query.filter_by(id=debtor.id).with_for_update().first()
    if (shop.trade or 'mechanic') != 'mechanic':
        drafts = ProTradeBoqQuote.query.filter_by(user_id=current_user.id,shop_id=shop.id,debtor_id=debtor.id,is_draft=True).all()
    else:
        drafts = MechJobCard.query.filter_by(shop_id=shop.id,debtor_id=debtor.id,is_draft=True,status='Quote').all()
    for draft in drafts:
        draft.is_draft = False
        if shop.trade == 'boq':
            from app.protrade_boq_time import complete_quote
            complete_quote(draft)
    db.session.commit()
    return redirect(url_for('mechanic_bp.debtor_quote',shop_id=shop.id,debtor_id=debtor.id,area='new'))


@mechanic_bp.route('/mechanic/quote-invoice', methods=['GET'])
@login_required
def quote_invoice_register():
    from flask import abort
    from decimal import Decimal
    from app.models.mechanic import (MechClient, MechVehicle, MechJobCard, MechInvoice,
                                      MechLaborLine, MechPartLine, ProTradeBoqQuote)
    shops = MechShop.query.filter_by(user_id=current_user.id).order_by(MechShop.business_name, MechShop.id).all()
    raw_shop_id = request.args.get('shop_id', session.get('active_shop_id'))
    shop = None
    if raw_shop_id is not None:
        try:
            identifier = int(raw_shop_id)
        except (ValueError, TypeError):
            abort(404)
        shop = MechShop.query.filter_by(id=identifier, user_id=current_user.id).first()
        if not shop:
            abort(404)
    rows = []
    legacy_count = 0
    if shop and (shop.trade or 'mechanic')!='mechanic':
        quotes = ProTradeBoqQuote.query.filter_by(user_id=current_user.id, shop_id=shop.id, trade=shop.trade).all()
        for quote in quotes:
            rows.append(dict(kind='Quotation', number=quote.display_quote_number, client=quote.client_name,
                             status='Draft' if quote.is_draft else 'Saved', amount=quote.grand_total, date=quote.created_at,
                             href=url_for('mechanic_bp.carpentry_quote_view', shop_id=shop.id, quote_id=quote.id)))
        for quote in quotes:
            for invoice in MechInvoice.query.filter_by(boq_quote_id=quote.id).all():
                rows.append(dict(kind='Invoice',number=invoice.invoice_number,client=quote.client_name,status=invoice.status,
                    amount=Decimal(str(invoice.total or 0)),date=invoice.created_at,
                    href=url_for('mechanic_bp.protrade_output',shop_id=shop.id,selection=f'invoice:converted-{invoice.id}',preview=1)))
    elif shop and (shop.trade or 'mechanic') == 'mechanic':
        owned_jobs = MechJobCard.query.join(MechVehicle).join(MechClient).filter(MechClient.user_id == current_user.id)
        legacy_count = owned_jobs.filter(MechJobCard.shop_id.is_(None)).count()
        for job in owned_jobs.filter(MechJobCard.shop_id == shop.id).all():
            href = url_for('mechanic_bp.job_card_detail', id=job.id, shop_id=shop.id)
            invoices = MechInvoice.query.filter_by(job_card_id=job.id).all()
            if not invoices or job.status != 'Billed':
                labour = MechLaborLine.query.filter_by(job_card_id=job.id).all()
                parts = MechPartLine.query.filter_by(job_card_id=job.id).all()
                subtotal = sum((line.hours or 0) * (line.rate_per_hour or 0) for line in labour)
                subtotal += sum((line.quantity or 0) * (line.markup_price or 0) for line in parts)
                amount = subtotal * (1 + (job.vat_rate or 0) / 100)
                rows.append(dict(kind='Invoice (legacy)' if job.status == 'Billed' and not job.tax_snapshot else 'Quotation',
                                 number=job.job_number if job.status=='Billed' and not job.tax_snapshot else job.display_quote_number, client=job.vehicle.client.name, status=job.status,
                                 amount=Decimal(str(amount)), date=job.created_at, href=href))
            for invoice in invoices:
                rows.append(dict(kind='Invoice', number=invoice.invoice_number or job.job_number, client=job.vehicle.client.name,
                                 status=invoice.status, amount=Decimal(str(invoice.total or 0)),
                                 date=invoice.created_at, href=url_for('mechanic_bp.protrade_output',shop_id=shop.id,selection=f'invoice:converted-{invoice.id}',preview=1) if invoice.source_data else href))
    rows.sort(key=lambda row: (row['date'].isoformat() if row['date'] else '', row['number']), reverse=True)
    return render_template('program_mechanic/quote_invoice_register.html', shop=shop,
                           user_shops=shops, documents=rows, legacy_count=legacy_count)


@mechanic_bp.route('/mechanic/client/<int:client_id>/quote', methods=['GET', 'POST'])
@login_required
def client_register_quote(client_id):
    shop_id = request.values.get('shop_id', type=int)
    if not shop_id:
        flash('Select a shop before opening Quote for this customer.', 'warning')
        return redirect(url_for('mechanic_bp.mechanic_dashboard'))
    return register_trade_quote(shop_id, client_id)


@mechanic_bp.route('/mechanic/shop/<int:shop_id>/quote', methods=['GET', 'POST'])
@login_required
def shop_register_quote(shop_id):
    from flask import abort
    raw_client = request.values.get('client_id')
    client_id = request.values.get('client_id', type=int)
    if raw_client is not None and not client_id:
        abort(404)
    return register_trade_quote(shop_id, client_id)


def register_trade_quote(shop_id, client_id=None, debtor_id=None):
    from flask import abort
    from app.models.debtors import Debtor
    from app.models.mechanic import MechClient, MechJobCard
    shop = MechShop.query.filter_by(id=shop_id, user_id=current_user.id).first()
    if not shop:
        abort(404)
    debtor_id = debtor_id or request.values.get('debtor_id', type=int)
    if debtor_id is None:
        return redirect(url_for('mechanic_bp.shop_debtor_register', shop_id=shop.id))
    debtor = Debtor.query.filter_by(id=debtor_id, shop_id=shop.id, user_id=current_user.id).first()
    if not debtor or (client_id is not None and client_id != debtor.reference_id):
        abort(404)
    customer = MechClient.query.filter_by(id=debtor.reference_id, shop_id=shop.id, user_id=current_user.id).first()
    if not customer:
        abort(404)
    if (shop.trade or 'mechanic') == 'mechanic':
        from app.protrade_mechanic_quotes import register_page
        return register_page(shop,debtor)
    return carpentry_quote_form(shop, customer, debtor)


def carpentry_quote_form(shop, customer, debtor, editing_quote=None):
    from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
    from uuid import uuid4, UUID
    from app.models.mechanic import ProTradeBoqItem, ProTradeBoqQuote
    from sqlalchemy.exc import IntegrityError
    from app.models.debtors import Debtor
    # A row lock serializes saves; GET only reads and never allocates a quote.
    if request.method == 'POST':
        Debtor.query.filter_by(id=debtor.id,shop_id=shop.id,user_id=current_user.id).with_for_update().first()
    from flask import abort
    raw_quote_id = request.values.get('quote_id')
    scoped_quotes = ProTradeBoqQuote.query.filter_by(user_id=current_user.id,shop_id=shop.id,debtor_id=debtor.id,trade=shop.trade)
    if editing_quote is not None:
        draft = editing_quote
    elif raw_quote_id is not None:
        identifier = request.values.get('quote_id',type=int)
        draft = scoped_quotes.filter_by(id=identifier).first() if identifier else None
        if draft is None:
            abort(404)
    elif request.values.get('area') == 'new':
        draft = None
    else:
        draft = scoped_quotes.filter_by(is_draft=True).first()
    if editing_quote is None and draft is not None and raw_quote_id is not None and request.method == 'GET':
        # Older Register links targeted the whole editor. Saved quotation navigation
        # now opens its item register (or the explicitly identified item).
        target = dict(shop_id=shop.id, debtor_id=debtor.id, quote_id=draft.id)
        if request.args.get('item_id') is not None:
            target['item_id'] = request.args['item_id']
        return redirect(url_for('mechanic_bp.carpentry_quote_items', **target))
    initial_area = 'quote' if editing_quote is not None or raw_quote_id is not None or request.method=='POST' else request.args.get('area','register')
    if initial_area not in ('hub','debtor','new','quote','register'):
        abort(404)
    if initial_area == 'new':
        initial_area = 'quote'
    if request.method=='POST' and draft:
        from app.models.mechanic import MechInvoice
        if MechInvoice.query.filter_by(boq_quote_id=draft.id).filter(MechInvoice.source_data.isnot(None)).first():
            abort(409,description='This quotation has been invoiced. Create a new quotation for changes.')
    from app.protrade_boq_catalog import quotation_catalogue, unified_shop
    if unified_shop(shop):
        items, catalogues = quotation_catalogue(current_user.id, shop, ProTradeBoqItem, MechShop, MechCatalogPart, legacy_parts=selected_price_list(shop))
    else:
        from types import SimpleNamespace
        items = [SimpleNamespace(id='template:WORK-001',code='WORK-001',description='General services',unit='Each',material_rate=None,labour_rate=None)]
        catalogues = []
    fresh_items = list(items)
    details = dict(name=debtor.name,phone=debtor.phone,email=debtor.email,address=debtor.address)
    if draft:
        from types import SimpleNamespace
        by_id = {str(item.id):item for item in items}
        for line in draft.items:
            by_id[str(line['source_item_id'])] = SimpleNamespace(id=line['source_item_id'], code=line['code'], description=line['description'],
                unit=line['unit'], material_rate=Decimal(line['material_rate']) if line.get('material_rate') not in (None,'') else None,
                labour_rate=Decimal(line['labour_rate']) if line.get('labour_rate') not in (None,'') else None,combined_rate=line.get('combined_rate'),
                catalogue_key=line.get('catalogue_key',getattr(by_id.get(str(line['source_item_id'])), 'catalogue_key', 'saved')),
                catalogue_trade=line.get('trade',shop.trade),rate_basis=line.get('rate_basis','split'))
        items = sorted(by_id.values(),key=lambda item:item.code)
    selected_ids = {line['source_item_id'] for line in draft.items} if draft else set()
    quantities = {line['source_item_id']:line['quantity'] for line in draft.items} if draft else {}
    quoted_rates = {}
    error, status = None, 200
    quote_key = draft.quote_number.removeprefix('CAR-Q-').lower() if draft else uuid4().hex
    if request.method == 'POST':
        selected_ids, quantities = set(), {}
        try:
            try:
                quote_key = UUID(request.form.get('quote_key', '')).hex
            except (ValueError, AttributeError):
                raise ValueError('Reopen the quote form before saving.') from None
            number = 'CAR-Q-' + quote_key.upper()
            saved = ProTradeBoqQuote.query.filter_by(quote_number=number, user_id=current_user.id,
                                                     shop_id=shop.id, trade=shop.trade,
                                                     client_id=customer.id if customer else None, debtor_id=debtor.id).first()
            if raw_quote_id is not None and draft and number != draft.quote_number:
                raise ValueError('Reopen the selected quotation before saving.')
            if saved and saved.id != (draft.id if draft else None):
                return redirect(url_for('mechanic_bp.carpentry_quote_view', shop_id=shop.id, quote_id=saved.id))
            raw_ids = request.form.getlist('item_id[]')
            if not raw_ids or len(raw_ids) != len(set(raw_ids)):
                raise ValueError('Select at least one BOQ item without duplicates.')
            available = {str(item.id): item for item in items}
            if not set(raw_ids) <= available.keys():
                raise ValueError('Select valid work items for this shop.')
            selected_ids = {available[value].id for value in raw_ids}
            allowed = {item.id: item for item in items}
            if len({allowed[identifier].code for identifier in selected_ids}) != len(selected_ids):
                raise ValueError('Select each work item only once.')
            quantities = {identifier: request.form.get(f'quantity_{identifier}', '').strip() for identifier in selected_ids}
            from app.protrade_boq_catalog import decimal_value, line_amount
            quoted_rates = {}
            lines, grand_total = [], Decimal('0.00')
            for identifier in sorted(selected_ids,key=lambda value:(isinstance(value,str),value)):
                item = allowed[identifier]
                quantity = decimal_value(quantities[identifier], quantity=True)
                combined = getattr(item,'combined_rate',None)
                fields = ('combined_rate',) if combined is not None else ('material_rate','labour_rate')
                rates = {}
                for kind in fields:
                    default = getattr(item,kind,None)
                    entered = request.form.get(f'{kind}_{identifier}',str(default) if default is not None else '').strip()
                    rates[kind] = decimal_value(entered,combined=kind=='combined_rate')
                quoted_rates[identifier] = {key:format(value,'f') for key,value in rates.items()}
                amount = line_amount(quantity,**rates)
                description = request.form.get(f'description_{identifier}',item.description).strip()
                if not description or len(description)>4000:
                    raise ValueError('Enter a work description (up to 4000 characters).')
                lines.append(dict(source_item_id=item.id,code=item.code,description=description,unit=item.unit,
                    trade=getattr(item,'catalogue_trade',shop.trade),catalogue_key=getattr(item,'catalogue_key',''),
                    rate_basis='combined' if combined is not None else 'split',quantity=format(quantity,'f'),
                    material_rate=format(rates['material_rate'],'.2f') if 'material_rate' in rates else '',
                    labour_rate=format(rates['labour_rate'],'.2f') if 'labour_rate' in rates else '',
                    **({'combined_rate':format(rates['combined_rate'],'f')} if combined is not None else {}),total=str(amount)))
                grand_total += amount
            if grand_total > Decimal('99999999999999999999999999.99'):
                raise ValueError('Quotation total is too large to save.')
            from app.protrade_vat import from_form
            tax_snapshot=from_form(grand_total,shop)
            grand_total=Decimal(tax_snapshot['total'])
            if draft is None:
                # Only an actual new save retires the prior open draft. Hub navigation is read-only.
                for previous in scoped_quotes.filter_by(is_draft=True).all():
                    previous.is_draft = False
                    if shop.trade == 'boq':
                        from app.protrade_boq_time import complete_quote
                        complete_quote(previous)
                db.session.flush()
            quote = draft or ProTradeBoqQuote(user_id=current_user.id, shop_id=shop.id,
                                    client_id=customer.id if customer else None, trade=shop.trade, quote_number=number,
                                    client_name=details['name'], client_phone=details['phone'], client_email=details['email'],
                                    client_address=details['address'], items=lines, grand_total=grand_total)
            quote.debtor_id = debtor.id
            quote.client_name = details['name']
            quote.client_phone = details['phone']
            quote.client_email = details['email']
            quote.client_address = details['address']
            if draft is None:
                quote.is_draft = True
            quote.items = lines
            quote.grand_total = grand_total
            quote.tax_snapshot = tax_snapshot
            db.session.add(quote)
            if shop.trade == 'boq':
                from app.protrade_boq_time import attach_quote
                db.session.flush()
                attach_quote(quote)
            if draft is None and shop.trade != 'boq':
                from app.protrade_documents import charge_document
                db.session.flush()
                charge_document(current_user.id,shop.id,debtor.id,'boq-quote:'+str(quote.id),'quote')
            db.session.commit()
            flash('Quotation saved.', 'success')
            if draft is not None:
                return redirect(url_for('mechanic_bp.debtor_quote',shop_id=shop.id,debtor_id=debtor.id,area='register'))
            return redirect(url_for('mechanic_bp.carpentry_quote_view', shop_id=shop.id, quote_id=quote.id))
        except ValueError as exc:
            error, status = str(exc), 400
        except IntegrityError:
            db.session.rollback()
            error, status = 'This quote could not be saved. Reopen the form and try again.', 409
    from app.protrade_boq_catalog import work_items_for
    def work_choice(spec, item=None):
        return dict(label=spec['code']+' \u2014 '+(item.description if item else spec['description']), code=spec['code'],
                    aliases=[spec['code']+' \u2014 '+spec['description'],spec['description']],
                    combined_rate=str(item.combined_rate) if item and getattr(item,'combined_rate',None) is not None else '',
                    description=item.description if item else spec['description'],
                    unit=item.unit if item else spec['unit'], source_id=item.id if item else 'template:'+spec['code'],
                    catalogue_key=getattr(item,'catalogue_key',''),
                    catalogue_trade=getattr(item,'catalogue_trade',shop.trade),rate_basis=getattr(item,'rate_basis','split'),
                    material_rate=format(item.material_rate,'.2f') if item and item.material_rate is not None else '',
                    labour_rate=format(item.labour_rate,'.2f') if item and item.labour_rate is not None else '',
                    rate_cents=str(int((item.material_rate+item.labour_rate)*100)) if item and item.material_rate is not None and item.labour_rate is not None else '')
    definitions = work_items_for(shop.trade)
    predefined_codes = {definition['code'] for definition in definitions}
    def choices_for(source):
        by_code = {item.code:item for item in source}
        choices = [work_choice(definition,by_code.get(definition['code'])) for definition in definitions]
        choices.extend(work_choice(dict(code=item.code,description=item.description,unit=item.unit),item)
                       for item in source if item.code not in predefined_codes)
        return choices
    choices = choices_for(items)
    fresh_choices = choices_for(fresh_items)
    history = scoped_quotes.order_by(ProTradeBoqQuote.created_at.desc(),ProTradeBoqQuote.id.desc()).all()
    expanded_quote_id = request.args.get('expanded_quote_id',type=int)
    if 'expanded_quote_id' in request.args:
        if expanded_quote_id not in {quote.id for quote in history}:
            abort(404)
        if request.method == 'GET':
            return redirect(url_for('mechanic_bp.carpentry_quote_items',shop_id=shop.id,debtor_id=debtor.id,quote_id=expanded_quote_id))

    from datetime import timezone
    from zoneinfo import ZoneInfo
    quote_dates = {quote.id: (quote.created_at if quote.created_at.tzinfo else quote.created_at.replace(tzinfo=timezone.utc)).astimezone(ZoneInfo('Africa/Johannesburg')).strftime('%Y-%m-%d') for quote in history if quote.created_at}
    initial_lines = [dict(work_choice(dict(code=item.code,description=item.description,unit=item.unit),item),
                          quantity=quantities.get(item.id,''), **quoted_rates.get(item.id,{})) for item in items if item.id in selected_ids]
    if draft is not None and request.method != 'POST':
        # Edit the saved snapshot directly, retaining every line and its original order.
        # The current Price List provides choices for additions, not replacement values.
        initial_lines = [dict(source_id=line['source_item_id'], code=line['code'], description=line['description'],
                              catalogue_trade=line.get('trade',shop.trade),catalogue_key=line.get('catalogue_key',''),
                              unit=line['unit'], quantity=line['quantity'], combined_rate=line.get('combined_rate',''),rate_basis=line.get('rate_basis','split'),material_rate=line['material_rate'],
                              labour_rate=line['labour_rate']) for line in draft.items]
    return render_template('program_mechanic/carpentry_quote.html', shop=shop, customer=customer,
                           details=details, debtor=debtor, draft=draft, boq_items=items, quote_key=quote_key, selected_ids=selected_ids,
                           quantities=quantities, error=error, saved_quote=None, work_choices=choices, initial_lines=initial_lines, fresh_choices=fresh_choices, fresh_quote_key=uuid4().hex,
                           initial_area=initial_area, quote_history=history, quote_dates=quote_dates, catalogues=catalogues), status


def carpentry_quote_item_id(quote, line):
    # Legacy snapshots have no item row/UUID. Derive a stable quotation-scoped ID
    # without changing records on GET; retain it in the JSON when that item is saved.
    from uuid import uuid5, NAMESPACE_URL
    return line.get('quote_item_id') or uuid5(NAMESPACE_URL,
        f"protrade/quotation/{quote.id}/{quote.quote_number}/item/{line['source_item_id']}").hex


@mechanic_bp.route('/mechanic/shop/<int:shop_id>/debtor/<int:debtor_id>/quotes/<int:quote_id>/items', methods=['GET','POST'])
@login_required
def carpentry_quote_items(shop_id, debtor_id, quote_id):
    """Edit one saved quotation snapshot line, without resubmitting other lines."""
    from flask import abort
    from app.models.debtors import Debtor
    from app.models.mechanic import ProTradeBoqQuote
    from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
    from hashlib import sha256
    import json
    shop = MechShop.query.filter_by(id=shop_id,user_id=current_user.id).first()
    debtor_query = Debtor.query.filter_by(id=debtor_id,shop_id=shop_id,user_id=current_user.id)
    # Use the same debtor lock as the full editor, then refresh the saved snapshot.
    debtor = (debtor_query.with_for_update() if request.method=='POST' else debtor_query).first()
    if not shop or (shop.trade or 'mechanic')=='mechanic' or not debtor:
        abort(404)
    query = ProTradeBoqQuote.query.filter_by(id=quote_id,shop_id=shop_id,debtor_id=debtor_id,user_id=current_user.id)
    quote = (query.populate_existing().with_for_update() if request.method=='POST' else query).first()
    if not quote or quote.trade != shop.trade:
        abort(404)
    item_save_url = url_for('mechanic_bp.carpentry_quote_items',shop_id=shop_id,debtor_id=debtor_id,quote_id=quote_id)
    register_url = item_save_url
    line_ids = [carpentry_quote_item_id(quote,item) for item in quote.items]
    item_id = request.values.get('item_id')
    if 'item' in request.values:
        # Resolve old positional bookmarks once; saves must identify a stable item.
        old_index = request.args.get('item',type=int)
        if request.method!='GET' or old_index is None or not 0 <= old_index < len(line_ids):
            abort(404)
        return redirect(url_for('mechanic_bp.carpentry_quote_items',shop_id=shop_id,
                                debtor_id=debtor_id,quote_id=quote_id,item_id=line_ids[old_index]))
    if item_id is not None and line_ids.count(item_id)!=1:
        abort(404)
    if request.method=='POST' and item_id is None:
        abort(400)
    index = line_ids.index(item_id) if item_id is not None else None
    line = quote.items[index] if index is not None else None
    token = sha256(json.dumps(line,sort_keys=True,separators=(',',':')).encode()).hexdigest() if line else ''
    values = {key:str(line[key]) for key in ('description','unit','quantity','material_rate','labour_rate')} if line else {}
    if line and line.get('combined_rate') is not None:
        values['combined_rate'] = str(line['combined_rate'])
    error,status = None,200
    if request.method=='POST':
        values = {key:request.form.get(key,'').strip() for key in values}
        from app.models.mechanic import MechInvoice
        if MechInvoice.query.filter_by(boq_quote_id=quote.id).filter(MechInvoice.source_data.isnot(None)).first():
            abort(409,description='This quotation has been invoiced. Create a new quotation for changes.')
        try:
            if request.form.get('line_token') != token:
                status=409
                raise ValueError('This item has changed. Cancel and reopen it before saving.')
            if not values['description'] or len(values['description'])>4000 or values['unit'] not in ('Each','m','m\u00b2','m\u00b3','Hour'):
                raise ValueError('Enter a description and select a valid unit.')
            from app.protrade_boq_catalog import decimal_value, line_amount
            fields = ('combined_rate',) if line.get('combined_rate') is not None else ('material_rate','labour_rate')
            numbers = {key:decimal_value(values[key],quantity=key=='quantity',combined=key=='combined_rate') for key in ('quantity',)+fields}
            with localcontext() as ctx:
                ctx.prec=60
                total=line_amount(**numbers)
                updated=dict(line,quote_item_id=item_id,description=values['description'],unit=values['unit'],quantity=format(numbers['quantity'],'f'),total=str(total))
                updated.update({key:format(numbers[key],'f' if key=='combined_rate' else '.2f') for key in fields})
                lines=list(quote.items)
                lines[index]=updated
                grand_total=sum((Decimal(item['total']) for item in lines),Decimal('0.00'))
            if grand_total>Decimal('99999999999999999999999999.99'):
                raise ValueError('Quotation total is too large to save.')
            quote.items=lines
            if quote.tax_snapshot:
                from app.protrade_vat import refresh_snapshot
                quote.tax_snapshot=refresh_snapshot(quote.tax_snapshot,grand_total)
                grand_total=Decimal(quote.tax_snapshot['total'])
            quote.grand_total=grand_total
            db.session.commit()
            flash('Quote item updated.','success')
            return redirect(register_url)
        except (ValueError,InvalidOperation) as exc:
            error=str(exc) if isinstance(exc,ValueError) else 'Enter valid numeric amounts.'
            status=409 if status==409 else 400
    return render_template('program_mechanic/carpentry_quote_items.html',shop=shop,debtor=debtor,quote=quote,
                           line=line,item_id=item_id,line_ids=line_ids,values=values,line_token=token,error=error,
                           register_url=register_url,item_save_url=item_save_url),status


@mechanic_bp.route('/mechanic/shop/<int:shop_id>/quotes/<int:quote_id>')
@login_required
def carpentry_quote_view(shop_id, quote_id):
    from flask import abort
    from app.models.mechanic import ProTradeBoqQuote
    shop = MechShop.query.filter_by(id=shop_id, user_id=current_user.id).first()
    quote = ProTradeBoqQuote.query.filter_by(id=quote_id, shop_id=shop_id, user_id=current_user.id).first()
    if not shop or not quote or quote.trade != shop.trade or (shop.trade or 'mechanic')=='mechanic':
        abort(404)
    if quote.debtor_id is not None:
        from app.models.debtors import Debtor
        from app.models.mechanic import MechClient
        debtor = Debtor.query.filter_by(id=quote.debtor_id,shop_id=shop.id,user_id=current_user.id).first()
        customer = MechClient.query.filter_by(id=quote.client_id,shop_id=shop.id,user_id=current_user.id).first()
        if not debtor or not customer or debtor.reference_id != customer.id:
            abort(404)
        return carpentry_quote_form(shop,customer,debtor,editing_quote=quote)
    details = dict(name=quote.client_name, phone=quote.client_phone, email=quote.client_email, address=quote.client_address)
    return render_template('program_mechanic/carpentry_quote.html', shop=shop, details=details,
                           saved_quote=quote)


def carpentry_boq_price_list(shop):
    """Shared construction Price List: one owned client, one selected category."""
    from flask import abort
    from sqlalchemy.exc import IntegrityError
    from app.models.mechanic import ProTradeBoqItem, ProTradeBoqQuote
    from app.protrade_boq_catalog import (category_options, default_category, work_items_for,
        custom_boq_code, decimal_value, client_price_rows, UNITS)
    options = category_options(shop)
    category = request.values.get('category',default_category(shop))
    if category not in {option['key'] for option in options}:
        abort(404)
    query = ProTradeBoqItem.query.filter_by(user_id=current_user.id,shop_id=shop.id,trade=category)
    legacy_rows = client_price_rows(current_user.id,shop,category,ProTradeBoqItem,selected_price_list(shop))
    raw_id = request.values.get('item_id') if request.method=='POST' else request.args.get('edit_id')
    item = None
    legacy_item = False
    if raw_id is not None:
        try:
            if str(raw_id).startswith('legacy:'):
                item = next((row for row in legacy_rows if str(row.id)==str(raw_id)),None)
                legacy_item = item is not None
            else:
                item = query.filter_by(id=int(raw_id)).first()
        except (ValueError,TypeError):
            abort(404)
        if item is None:
            abort(404)
    fields = ('code','description','unit','material_rate','labour_rate','quantity','combined_rate')
    values = {key:getattr(item,key) for key in fields} if item else {}
    error,status = None,200
    definitions = work_items_for(category)
    if request.method=='POST':
        if request.form.get('action') != 'save_boq':
            abort(400)
        values = {key:request.form.get(key,'').strip() for key in fields}
        values['quantity'] = request.form.get('quantity',str(item.quantity) if item else '1').strip()
        try:
            # Serialise first-save and duplicate checks on this authenticated client.
            MechShop.query.filter_by(id=shop.id,user_id=current_user.id).with_for_update().one()
            selected = next((entry for entry in definitions if entry['code']==request.form.get('preset_code')),None)
            if request.form.get('preset_code') and selected is None:
                raise ValueError('Select a valid catalogue item.')
            if not selected and item is None:
                selected = next((entry for entry in definitions if entry['description'].casefold()==values['description'].casefold()),None)
            if selected and item is not None and selected['code'] != item.code:
                status = 409
                raise ValueError('An existing item keeps its catalogue code. Edit the matching item instead.')
            if selected and not values['unit']:
                values['unit'] = selected['unit']
            # Codes identify definitions permanently, including when descriptions are edited.
            code = item.code if item else selected['code'] if selected else custom_boq_code(category)
            if not values['description'] or len(values['description'])>4000 or values['unit'] not in UNITS:
                raise ValueError('Enter a description and select a valid unit.')
            quantity = decimal_value(values['quantity'],quantity=True)
            if values['unit']=='Each' and quantity!=quantity.to_integral_value():
                raise ValueError('Each requires a whole-number quantity.')
            if item is not None and item.combined_rate is not None and request.form.get('replace_combined')!='yes':
                rates = dict(material_rate=None,labour_rate=None,combined_rate=decimal_value(values['combined_rate'],combined=True))
            else:
                rates = dict(material_rate=decimal_value(values['material_rate']),labour_rate=decimal_value(values['labour_rate']),combined_rate=None)
            duplicate = query.filter_by(code=code,unit=values["unit"])
            if item is not None and not legacy_item:
                duplicate = duplicate.filter(ProTradeBoqItem.id!=item.id)
            if duplicate.first() is not None:
                error,status = 'That catalogue code already exists. Edit the existing item.',409
            else:
                from sqlalchemy import func
                named = query.filter(func.lower(func.trim(ProTradeBoqItem.description))==values['description'].lower(),ProTradeBoqItem.unit==values['unit'])
                if item is not None and not legacy_item:
                    named = named.filter(ProTradeBoqItem.id!=item.id)
                if named.first() is not None:
                    raise ValueError('That description already exists in this category. Edit the existing item.')
                if item is None or legacy_item:
                    source_id = item.legacy_part_id if legacy_item else None
                    item = ProTradeBoqItem(user_id=current_user.id,shop_id=shop.id,trade=category,code=code,legacy_part_id=source_id)
                    db.session.add(item)
                from app.program_mechanic.boq_dynamic_prices import UNIT_IDS
                item.unit_id = UNIT_IDS[values['unit']]
                item.description,item.unit,item.quantity = values['description'],values['unit'],quantity
                for key,value in rates.items():
                    setattr(item,key,value)
                db.session.commit()
                flash('Price List item saved.','success')
                return redirect(url_for('mechanic_bp.catalog_manage',shop_id=shop.id,category=category))
        except ValueError as exc:
            error,status = str(exc),409 if status==409 else 400
        except IntegrityError:
            db.session.rollback()
            error,status = 'This item could not be saved. Check for an existing code and try again.',409
    saved = client_price_rows(current_user.id,shop,category,ProTradeBoqItem,selected_price_list(shop))
    by_code = {entry.code:entry for entry in saved}
    rows = [variant for entry in definitions for variant in ([row for row in saved if row.code==entry['code']] or [dict(entry,material_rate=None,labour_rate=None,total_rate=None,combined_rate=None)])]
    rows += [entry for entry in saved if entry.code not in {definition['code'] for definition in definitions}]
    return render_template('program_mechanic/boq_price_list.html',shop=shop,category=category,categories=options,
        boq_items=rows,edit_item=item,values=values,units=UNITS,work_items=definitions,error=error),status


@mechanic_bp.route('/mechanic/catalog', methods=['GET', 'POST'])
@login_required
def catalog_manage():
    active_shop = price_list_shop()
    if not active_shop:
        flash('You must complete your shop setup first.', 'warning')
        return redirect(url_for('mechanic_bp.mechanic_dashboard'))

    if active_shop.trade=='boq' and request.args.get('legacy_prices')!='1':
        from .boq_working_prices import workspace
        return workspace(active_shop)

    from app.protrade_boq_catalog import unified_shop, construction_shop
    # Preserve legacy POST contracts for already-open old forms; every GET uses the unified interface.
    if unified_shop(active_shop) and (construction_shop(active_shop) or request.method=='GET' or request.form.get('action')=='save_boq'):
        return carpentry_boq_price_list(active_shop)

    if request.method == 'POST':
        action = request.form.get('action')
        own_parts = price_list_query(active_shop).filter(MechCatalogPart.user_id == current_user.id)
        if action == 'add':
            part_name = (request.form.get('part_name') or '').strip()
            category = request.form.get('category', 'Custom')
            price = request.form.get('price', type=float, default=0.0)
            if part_name:
                from sqlalchemy import func
                existing = own_parts.filter(func.lower(func.trim(MechCatalogPart.part_name)) == part_name.lower()).order_by(MechCatalogPart.shop_id.desc().nullslast(), MechCatalogPart.id).first()
                if existing:
                    existing.default_price = price
                    existing.category = category
                    flash(f'Updated price for {part_name}', 'success')
                else:
                    db.session.add(MechCatalogPart(
                        user_id=current_user.id, shop_id=active_shop.id,
                        trade=active_shop.trade or 'mechanic', part_name=part_name,
                        category=category, default_price=price))
                    flash(f'Added {part_name} to your price list', 'success')
                db.session.commit()
        elif action == 'delete':
            part = own_parts.filter(MechCatalogPart.id == request.form.get('part_id', type=int)).first()
            if part:
                db.session.delete(part)
                db.session.commit()
                flash('Item removed from your price list.', 'success')
        return redirect(url_for('mechanic_bp.catalog_manage', shop_id=active_shop.id))

    return render_template('program_mechanic/catalog_manage.html',
                           catalog_parts=selected_price_list(active_shop), shop=active_shop,
                           active_trade_name=registered_trade_name(active_shop))


@mechanic_bp.route('/mechanic/client_soa/<int:client_id>')
@login_required
def client_soa(client_id):
    from app.models.debtors import Debtor
    debtor = Debtor.query.filter_by(
        reference_id=client_id, slug_reference='mechanic', user_id=current_user.id).first()
    if not debtor:
        flash('No Statement of Account exists for this client yet.', 'info')
        return redirect(url_for('mechanic_bp.mechanic_dashboard'))
    return redirect(url_for('mechanic_bp.job_card_detail', id=job_card.id))


@mechanic_bp.route("/mechanic/quote/<int:id>/edit", methods=["GET", "POST"])
@login_required
def edit_quote(id):
    from app.models.mechanic import MechJobCard, MechLaborLine, MechPartLine, MechCatalogPart, MechShop
    
    from flask import abort
    job_card = MechJobCard.query.join(MechVehicle).join(MechClient).filter(MechJobCard.id==id,MechClient.user_id==current_user.id).first()
    if not job_card:
        abort(404)
    if job_card.status != 'Quote':
        flash("Only Quotes can be edited. This job card has already progressed.", "warning")
        return redirect(url_for('mechanic_bp.job_card_detail', id=id))
        
    active_shop = price_list_shop()
    if job_card.shop_id is not None and (not active_shop or job_card.shop_id != active_shop.id):
        abort(404)
    
    if request.method == "POST":
        # Process dynamic labor and parts arrays
        labor_descs = request.form.getlist('labor_desc[]')
        labor_ins = request.form.getlist('labor_in[]')
        labor_outs = request.form.getlist('labor_out[]')
        labor_rates = request.form.getlist('labor_rate[]')

        part_qtys = request.form.getlist('part_qty[]')
        part_descs = request.form.getlist('part_desc[]')
        part_rates = request.form.getlist('part_rate[]')
        
        # Clear existing lines
        for l in job_card.labor_lines:
            db.session.delete(l)
        for p in job_card.part_lines:
            db.session.delete(p)
            
        # Add new lines
        for i in range(len(labor_descs)):
            desc = labor_descs[i].strip()
            if not desc:
                continue
            t_in = labor_ins[i] if i < len(labor_ins) else ""
            t_out = labor_outs[i] if i < len(labor_outs) else ""
            rate_str = labor_rates[i] if i < len(labor_rates) else "0"
            rate = float(rate_str) if rate_str else 0.0
            
            hours = 0.0
            if t_in and t_out:
                try:
                    h1, m1 = map(int, t_in.split(':'))
                    h2, m2 = map(int, t_out.split(':'))
                    diff = (h2 + m2/60.0) - (h1 + m1/60.0)
                    if diff < 0:
                        diff += 24.0
                    hours = round(diff, 2)
                except Exception:
                    pass

            labor = MechLaborLine(
                job_card_id=job_card.id,
                mechanic_name="Shop Tech",
                description=desc,
                time_in=t_in,
                time_out=t_out,
                hours=hours,
                rate_per_hour=rate
            )
            db.session.add(labor)
        
        for i in range(len(part_descs)):
            desc = part_descs[i].strip()
            if not desc:
                continue
            qty_str = part_qtys[i] if i < len(part_qtys) else "1"
            qty = int(qty_str) if qty_str else 1
            rate_str = part_rates[i] if i < len(part_rates) else "0"
            rate = float(rate_str) if rate_str else 0.0
            
            pline = MechPartLine(
                job_card_id=job_card.id,
                part_number="Custom/Selected",
                description=desc,
                quantity=qty,
                unit_cost=rate,
                markup_price=rate
            )
            db.session.add(pline)
            
        # Update vehicle details
        vehicle = job_card.vehicle
        if vehicle:
            vin_number = request.form.get("vin_number")
            make = request.form.get("make")
            model = request.form.get("model")
            year_str = request.form.get("year")
            year = int(year_str) if year_str and year_str.isdigit() else None
            mileage = request.form.get("mileage")
            
            if vin_number: vehicle.vin = vin_number
            if make: vehicle.make = make
            if model: vehicle.model = model
            if year: vehicle.year = year
            if mileage and mileage.isdigit(): vehicle.mileage = int(mileage)
            
            # Client details
            customer_name = request.form.get("customer_name")
            if job_card.debtor_id is not None:
                from app.models.debtors import Debtor
                quote_debtor = Debtor.query.filter_by(id=job_card.debtor_id,shop_id=job_card.shop_id,user_id=current_user.id).first()
                if not quote_debtor:
                    abort(404)
                customer_name = quote_debtor.name
            if customer_name and vehicle.client:
                vehicle.client.name = customer_name
                
        try:
            db.session.commit()
            flash("Quote updated successfully!", "success")
            return redirect(url_for('mechanic_bp.job_card_detail', id=job_card.id))
        except Exception as e:
            db.session.rollback()
            flash(f"An error occurred while updating the quote. Error: {str(e)[:100]}", "danger")
            
    # GET Request: render form
    from app.protrade_boq_catalog import mechanic_quote_catalogue
    from app.models.mechanic import ProTradeBoqItem
    catalog_parts = mechanic_quote_catalogue(current_user.id,active_shop,ProTradeBoqItem,MechShop,MechCatalogPart,selected_price_list(active_shop))
    
    return render_template("program_mechanic/quote_form.html", catalog_parts=catalog_parts, shop=active_shop, edit_card=job_card)



@mechanic_bp.route("/mechanic/quote/new", methods=["GET", "POST"])
@login_required
def new_quote():
    active_shop = price_list_shop()
    if not active_shop:
        flash("You must complete your shop setup first.", "warning")
        return redirect(url_for("mechanic_bp.mechanic_dashboard"))
        
    from app.models.debtors import Debtor
    debtor = Debtor.query.filter_by(id=request.values.get('debtor_id',type=int),shop_id=active_shop.id,user_id=current_user.id).first()
    if not debtor:
        return redirect(url_for('mechanic_bp.shop_debtor_register',shop_id=active_shop.id))
    if (active_shop.trade or 'mechanic') != 'mechanic':
        return redirect(url_for('mechanic_bp.debtor_quote',shop_id=active_shop.id,debtor_id=debtor.id))
    if request.method == 'POST':
        Debtor.query.filter_by(id=debtor.id,shop_id=active_shop.id,user_id=current_user.id).with_for_update().first()
    existing_draft = MechJobCard.query.filter_by(shop_id=active_shop.id,debtor_id=debtor.id,status='Quote',is_draft=True).first()
    if existing_draft:
        return redirect(url_for('mechanic_bp.mechanic_quote_items',quote_id=existing_draft.id,shop_id=active_shop.id,debtor_id=debtor.id))
    from app.models.mechanic import MechClient
    from flask import abort
    quote_client = None
    selected_client = None
    raw_client = str(debtor.reference_id)
    if raw_client is not None:
        selected_client = MechClient.query.filter_by(id=debtor.reference_id, shop_id=active_shop.id, user_id=current_user.id).first()
        if not selected_client:
            abort(404)
        quote_client = selected_client
    elif request.values.get('register_shop_id'):
        if request.values.get('register_shop_id', type=int) != active_shop.id:
            abort(404)
        from types import SimpleNamespace
        quote_client = SimpleNamespace(name=active_shop.business_name, phone=active_shop.phone,
                                       email=active_shop.email, address=active_shop.address)
    from app.protrade_boq_catalog import mechanic_quote_catalogue
    from app.models.mechanic import ProTradeBoqItem
    catalog_parts = mechanic_quote_catalogue(current_user.id,active_shop,ProTradeBoqItem,MechShop,MechCatalogPart,selected_price_list(active_shop))
    
    if request.method == "POST":
        vehicle_reg = request.form.get("vehicle_reg", "Unknown")
        import uuid
        job_number = f"JOB-{uuid.uuid4().hex[:6].upper()}"
        
        customer_name = request.form.get("customer_name")
        
        if not customer_name or not customer_name.strip():
            flash("Customer Name is required.", "danger")
            return redirect(url_for('mechanic_bp.new_quote'))
            
        if not vehicle_reg or not vehicle_reg.strip():
            flash("Vehicle Registration is required.", "danger")
            return redirect(url_for('mechanic_bp.new_quote'))
        vin_number = request.form.get("vin_number")
        make = request.form.get("make")
        model = request.form.get("model")
        year_str = request.form.get("year")
        year = int(year_str) if year_str and year_str.isdigit() else None
        mileage = request.form.get("mileage")
        # Process dynamic labor and parts arrays
        labor_descs = request.form.getlist('labor_desc[]')
        labor_ins = request.form.getlist('labor_in[]')
        labor_outs = request.form.getlist('labor_out[]')
        labor_rates = request.form.getlist('labor_rate[]')

        part_qtys = request.form.getlist('part_qty[]')
        part_descs = request.form.getlist('part_desc[]')
        part_rates = request.form.getlist('part_rate[]')
        
        from app.models.mechanic import MechPartLine, MechLaborLine
        import uuid
        
        # Mock finding or creating client
        client = selected_client or MechClient.query.filter_by(name=customer_name, user_id=current_user.id).first()
        if not client:
            client = MechClient(name=customer_name, user_id=current_user.id)
            db.session.add(client)
            db.session.flush()
        elif not client.user_id:
            client.user_id = current_user.id
            db.session.flush()
            
        vehicle = MechVehicle.query.filter_by(license_plate=vehicle_reg, client_id=client.id).first()
        if not vehicle:
            vehicle = MechVehicle(license_plate=vehicle_reg, make="Unknown", client_id=client.id)
            db.session.add(vehicle)
            db.session.flush()

        import os
        from werkzeug.utils import secure_filename
        
        license_disk_image = request.files.get("license_disk_image")
        filename = None
        if license_disk_image and license_disk_image.filename:
            upload_folder = os.path.join(current_app.root_path, "static", "uploads", "mechanic")
            os.makedirs(upload_folder, exist_ok=True)
            filename = secure_filename(license_disk_image.filename)
            import time
            filename = f"{int(time.time())}_{filename}"
            license_disk_image.save(os.path.join(upload_folder, filename))
            
        if vin_number: vehicle.vin = vin_number
        if make: vehicle.make = make
        if model: vehicle.model = model
        if year: vehicle.year = year
        if mileage and mileage.isdigit(): vehicle.mileage = int(mileage)
        # Check if an AJAX-uploaded filename was passed as hidden input
        hidden_filename = request.form.get("uploaded_disk_filename")
        if hidden_filename:
            vehicle.license_disk_url = hidden_filename
        elif filename: 
            vehicle.license_disk_url = filename

            
        job_card = MechJobCard(
            job_number=job_number,
            shop_id=active_shop.id,
            debtor_id=debtor.id,
            is_draft=True,
            vehicle_id=vehicle.id,
            status='Quote',
            vat_rate=0
        )
        db.session.add(job_card)
        db.session.flush()
        
        # Process Labor Lines
        for i in range(len(labor_descs)):
            desc = labor_descs[i].strip()
            if not desc:
                continue
            t_in = labor_ins[i] if i < len(labor_ins) else ""
            t_out = labor_outs[i] if i < len(labor_outs) else ""
            rate_str = labor_rates[i] if i < len(labor_rates) else "0"
            rate = float(rate_str) if rate_str else 0.0
            
            hours = 0.0
            if t_in and t_out:
                try:
                    h1, m1 = map(int, t_in.split(':'))
                    h2, m2 = map(int, t_out.split(':'))
                    diff = (h2 + m2/60.0) - (h1 + m1/60.0)
                    if diff < 0:
                        diff += 24.0
                    hours = round(diff, 2)
                except Exception:
                    pass

            labor = MechLaborLine(
                job_card_id=job_card.id,
                mechanic_name="Shop Tech",
                description=desc,
                time_in=t_in,
                time_out=t_out,
                hours=hours,
                rate_per_hour=rate
            )
            db.session.add(labor)
        
        # Process Part Lines
        for i in range(len(part_descs)):
            desc = part_descs[i].strip()
            if not desc:
                continue
            qty_str = part_qtys[i] if i < len(part_qtys) else "1"
            qty = int(qty_str) if qty_str else 1
            rate_str = part_rates[i] if i < len(part_rates) else "0"
            rate = float(rate_str) if rate_str else 0.0
            
            pline = MechPartLine(
                job_card_id=job_card.id,
                part_number="Custom/Selected",
                description=desc,
                quantity=qty,
                unit_cost=rate,
                markup_price=rate
            )
            db.session.add(pline)
            
        from app.models.auth import InviteLog
        phone = "Unknown Client"
        if vehicle.client:
            phone = vehicle.client.phone or f"{vehicle.client.name} (Client)"
            
        ilog = InviteLog(
            sender_id=current_user.id,
            recipient_phone=phone,
            program_slug="mechanic",
            invite_type=f"Created Job Card #{job_card.job_number}",
            status="Logged"
        )
        db.session.add(ilog)
                
        from app.protrade_documents import charge_document
        db.session.flush()
        from app.protrade_vat import from_form
        from decimal import Decimal
        raw_total=sum((Decimal(str(p.quantity or 0))*Decimal(str(p.markup_price or 0)) for p in job_card.part_lines),Decimal(0))
        raw_total+=sum((Decimal(str(l.hours or 0))*Decimal(str(l.rate_per_hour or 0)) for l in job_card.labor_lines),Decimal(0))
        try:
            job_card.tax_snapshot=from_form(raw_total,active_shop)
        except ValueError as exc:
            db.session.rollback();abort(400,description=str(exc))
        # Existing ledger triggers apply an uplift; inclusive prices already contain VAT.
        job_card.vat_rate=0 if job_card.tax_snapshot['inclusive'] else float(job_card.tax_snapshot['rate'])
        charge_document(current_user.id,active_shop.id,debtor.id,'mechanic-quote:'+str(job_card.id),'quote')
        try:
            db.session.commit()
            flash("Quote created and Job Card generated successfully!", "success")
            return redirect(url_for("mechanic_bp.job_card_detail", id=job_card.id))
        except Exception as e:
            db.session.rollback()
            flash(f"An error occurred while saving the quote. Your tokens were refunded. Error: {str(e).split('DETAIL:')[0].strip()[:100]}", "danger")
            return redirect(url_for('mechanic_bp.new_quote'))
        
    return render_template("program_mechanic/quote_form.html", catalog_parts=catalog_parts, shop=active_shop, quote_client=quote_client)

from app.models.auth import DirectMessage

@mechanic_bp.route("/mechanic/help")
@login_required
def help_center():
    flash("Help Center is coming soon!", "info")
    return redirect(url_for('mechanic_bp.mechanic_dashboard'))



@mechanic_bp.route("/mechanic/api/tracker/<reg_number>")
@login_required
def repair_tracker_api(reg_number):
    from app.models.mechanic import MechJobCard, MechVehicle
    from app.models.debtors import Debtor, DebtorLedger
    from flask import jsonify
    
    
    # Standardize reg number search (remove spaces, uppercase)
    search_reg = reg_number.strip().upper().replace(" ", "")
    
    # Find vehicles matching reg, client name, or job number
    from app.models.mechanic import MechClient
    # Support datalist selections like "XYZ123 - Graham"
    actual_search = reg_number.split(" - ")[0].strip()
    search_term = f"%{actual_search}%"
    clean_reg = actual_search.replace(" ", "")
    search_term_clean = f"%{clean_reg}%"
    
    vehicles = MechVehicle.query.join(MechJobCard).join(MechClient).filter(
        db.or_(
            MechVehicle.license_plate.ilike(search_term),
            MechVehicle.license_plate.ilike(search_term_clean),
            db.func.replace(MechVehicle.license_plate, ' ', '').ilike(search_term_clean),
            MechClient.name.ilike(search_term),
            MechJobCard.job_number.ilike(search_term)
        ),
        MechClient.user_id == current_user.id
    ).all()
    
    if not vehicles:
        return jsonify({"error": "Vehicle not found"}), 404
        
    # We will aggregate all history for this vehicle's job cards
    timeline = []
    client = vehicles[0].client
    
    for v in vehicles:
        if v.client.user_id != current_user.id:
            continue
            
        for job in v.job_cards:
            # 1. Quote Created (Time In)
            timeline.append({
                "timestamp": job.created_at,
                "date": job.created_at.strftime('%Y-%m-%d'),
                "time": job.created_at.strftime('%H:%M %p'),
                "event": f"Vehicle Received (Quote #{job.job_number})",
                "color": "blue",
                "icon": "fa-car-side"
            })
            
            # 2. Spares Bought/Assigned
            if job.part_lines:
                part_names = ", ".join([f"{p.quantity}x {p.description}" for p in job.part_lines])
                timeline.append({
                    "timestamp": job.created_at, # Approximate since we don't timestamp parts individually yet
                    "date": job.created_at.strftime('%Y-%m-%d'),
                    "time": "Parts Dept",
                    "event": f"Spares Assigned: {part_names}",
                    "color": "emerald",
                    "icon": "fa-cogs"
                })
                
            # 3. Payments Received
            # To get payments for this specific job, we look at the client's ledger around the job date
            # Since ledger is client-level, we'll just grab the client's credits and show them
            # if they occurred after the job card was created.
            

            # 4. Job Completed (Billed)
            if job.status == 'Billed':
                timeline.append({
                    "timestamp": job.completed_at or job.created_at,
                    "date": (job.completed_at or job.created_at).strftime('%Y-%m-%d'),
                    "time": "Workshop",
                    "event": f"Job Card #{job.job_number} Marked as Completed/Billed",
                    "color": "green",
                    "icon": "fa-check-double"
                })
    # Add Payments from the Client Ledger
    if client:
        debtor = Debtor.query.filter_by(name=client.name, user_id=current_user.id).first()
        if debtor:
            for l in debtor.ledgers:
                if l.kind == 'credit':
                    # Add artificial timestamp (midnight) since ledger only has date
                    from datetime import datetime
                    dt = datetime.combine(l.txn_date, datetime.min.time())
                    timeline.append({
                        "timestamp": dt,
                        "date": l.txn_date.strftime('%Y-%m-%d'),
                        "time": "Finance",
                        "event": f"Payment Received: R {l.amount/100.0:.2f} ({l.description})",
                        "color": "indigo",
                        "icon": "fa-money-bill-wave"
                    })
                    
    # Sort timeline by timestamp
    timeline.sort(key=lambda x: x["timestamp"])
    
    # Remove datetime objects before jsonify
    for t in timeline:
        del t["timestamp"]
        
    return jsonify({
        "vehicle": f"{vehicles[0].make or ''} {vehicles[0].model or ''}".strip() or "Vehicle",
        "client": client.name,
        "reg": vehicles[0].license_plate,
        "timeline": timeline
    })

@mechanic_bp.route("/mechanic/jobs")
@login_required
def job_cards_list():
    # Auto-migrate payment_method column if it doesn't exist
    from sqlalchemy import inspect, text
    try:
        inspector = inspect(db.engine)
        columns = [col['name'] for col in inspector.get_columns('mech_job_cards')]
        if 'payment_method' not in columns:
            db.session.execute(text("ALTER TABLE mech_job_cards ADD COLUMN payment_method VARCHAR(50) DEFAULT 'EFT'"))
            db.session.commit()
    except Exception as e:
        current_app.logger.error(f"Migration error: {e}")

    active_shop = get_active_shop(current_user.id)
    job_cards = []
    if active_shop:
        job_cards = MechJobCard.query.join(MechVehicle).join(MechClient).filter(
            MechClient.user_id == current_user.id
        ).order_by(MechJobCard.created_at.desc()).all()
            
    # Get debtors with balances
    from app.models.debtors import Debtor
    debtors_with_balances = []
    try:
        all_debtors = Debtor.query.filter_by(user_id=current_user.id).all()
        for d in all_debtors:
            total_debits = sum(l.amount for l in d.ledgers if l.kind == 'debit')
            total_credits = sum(l.amount for l in d.ledgers if l.kind == 'credit')
            bal = total_debits - total_credits
            if bal > 0:
                d.current_balance = bal / 100.0
                debtors_with_balances.append(d)
    except Exception as e:
        current_app.logger.error(f"Error loading debtors: {e}")
            
    
    # FIX: Ensure every MechClient has a matching Debtor profile (backfill for old clients)
    from app.models.debtors import SenderProfile
    
    clients = MechClient.query.filter_by(user_id=current_user.id).all()
    debtor_names = {d.name for d in all_debtors} if "all_debtors" in locals() else set()
    
    new_debtors_added = False
    for c in clients:
        if c.name not in debtor_names:
            sender_profile = SenderProfile.query.filter_by(user_id=current_user.id, is_default=True).first()
            new_d = Debtor(
                user_id=current_user.id,
                name=c.name,
                phone=c.phone,
                email=c.email,
                slug_reference='mechanic',
                sender_profile_id=sender_profile.id if sender_profile else None
            )
            db.session.add(new_d)
            new_debtors_added = True
            
    if new_debtors_added:
        db.session.commit()
        # Re-fetch all debtors
        all_debtors = Debtor.query.filter_by(user_id=current_user.id).all()
        
    total_debtors_count = len(all_debtors) if "all_debtors" in locals() else 0

    all_vehicles = []
    if active_shop:
        all_vehicles = MechVehicle.query.join(MechClient).filter(MechClient.user_id == current_user.id).all()
    
    return render_template("program_mechanic/job_cards_list.html", job_cards=job_cards, debtors_with_balances=debtors_with_balances, total_debtors_count=total_debtors_count, all_debtors=all_debtors if "all_debtors" in locals() else [], all_vehicles=all_vehicles)


@mechanic_bp.route("/upload_business_card", methods=["POST"])
@login_required
def upload_business_card():
    import os
    import json
    from werkzeug.utils import secure_filename
    import google.genai as genai
    from google.genai import types
    from flask import current_app, request, jsonify

    image_file = request.files.get("business_card_image")
    if not image_file or not image_file.filename:
        return jsonify({"error": "No image uploaded"}), 400

    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        return jsonify({"error": "Gemini AI API key not configured on server"}), 500

    try:
        # Save temp file
        temp_dir = os.path.join(current_app.root_path, "static", "uploads", "temp")
        os.makedirs(temp_dir, exist_ok=True)
        filename = secure_filename(image_file.filename)
        filepath = os.path.join(temp_dir, filename)
        image_file.save(filepath)

        client = genai.Client(api_key=api_key)
        
        prompt = """
        Analyze this business card, letterhead, or storefront sign. Extract the following details for the business:
        - "business_name": The Name of the business.
        - "address": The physical address of the business.
        - "phone": The primary contact phone number.
        - "email": The primary contact email address.
        
        Return the result strictly as a valid JSON object with the exact keys: "business_name", "address", "phone", "email".
        If a detail cannot be clearly read or found, return an empty string "" for that key. Do not include markdown formatting like `json.
        """

        uploaded_file = client.files.upload(file=filepath)
        response = client.models.generate_content(
            model='gemini-2.5-flash',
            contents=[uploaded_file, prompt],
            config=types.GenerateContentConfig(response_mime_type="application/json")
        )
        
        try:
            os.remove(filepath)
        except Exception:
            pass

        parsed_data = json.loads(response.text.strip())
        
        return jsonify({"ai_data": parsed_data})

    except Exception as e:
        print(f"Gemini AI Error: {e}")
        print(f"Gemini AI Error: {e}")
        return jsonify({"error": str(e)}), 500

@mechanic_bp.route("/mechanic/api/upload_disk", methods=["POST"])
@login_required
def upload_disk():
    import os
    import time
    from werkzeug.utils import secure_filename
    from flask import jsonify

    if "license_disk_image" not in request.files:
        return jsonify({"error": "No file part"}), 400

    file = request.files["license_disk_image"]
    if file.filename == "":
        return jsonify({"error": "No selected file"}), 400

    if file:
        upload_folder = os.path.join(current_app.root_path, "static", "uploads", "mechanic")
        os.makedirs(upload_folder, exist_ok=True)
        filename = secure_filename(file.filename)
        filename = f"{int(time.time())}_{filename}"
        file_path = os.path.join(upload_folder, filename)
        file.save(file_path)
        
        # AI Extraction
        ai_data = None
        try:
            from google import genai
            from google.genai import types
            from dotenv import load_dotenv
            import json
            
            dotenv_path = os.path.join(current_app.root_path, '..', '.env')
            load_dotenv(dotenv_path, override=True)
            
            api_key = os.environ.get("GEMINI_API_KEY") or current_app.config.get("GEMINI_API_KEY")
            if not api_key:
                try:
                    with open(dotenv_path, 'r', encoding='utf-8') as ef:
                        for line in ef:
                            if line.startswith('GEMINI_API_KEY='):
                                api_key = line.split('=', 1)[1].strip().strip('"').strip("'")
                                break
                except Exception:
                    pass
            
            if api_key:
                client = genai.Client(api_key=api_key)
                
                with open(file_path, "rb") as f_img:
                    file_bytes = f_img.read()
                    
                mime_type = file.mimetype
                if mime_type not in ['image/jpeg', 'image/png']:
                    mime_type = 'image/jpeg' # Fallback
                
                prompt = """
                Analyze this South African vehicle license disk. Extract the following details:
                - "vin": The 17-character VIN Number
                - "reg": The Vehicle Registration Number (License Plate)
                - "make": The Make of the vehicle (e.g., NISSAN)
                - "model": The Model or Description (e.g., Pick-up / Bakkie, or specific model if found)
                - "year": The year of the vehicle. You can often infer this from the "Date of test", "Date of liability", or the expiry date minus 1 year.
                - "engine_no": The Engine Number (Enjinnr.)
                - "gvm": The GVM / BVM value
                - "tare": The Tare / Tarra value
                - "disk_license_no": The printed License number (Lisensienr.) usually at the top or near the VIN.
                
                Return the result strictly as a valid JSON object with the exact keys: "vin", "reg", "make", "model", "year", "engine_no", "gvm", "tare", "disk_license_no".
                If a detail cannot be clearly read or found, return an empty string "" for that key. Do not include markdown formatting like `json.
                """
                
                response = client.models.generate_content(
                    model='gemini-2.5-flash',
                    contents=[types.Part.from_bytes(data=file_bytes, mime_type=mime_type), prompt],
                    config=types.GenerateContentConfig(response_mime_type="application/json")
                )
                
                ai_data = json.loads(response.text.strip())
        except Exception as e:
            current_app.logger.error(f"Failed to extract VIN details via AI: {e}")
        
            ai_error = str(e)
        # Return URL for preview and the filename for saving
        file_url = url_for('static', filename=f'uploads/mechanic/{filename}')
        return jsonify({"url": file_url, "filename": filename, "ai_data": ai_data, "error": ai_error if 'ai_error' in locals() else None})

    return jsonify({"error": "Upload failed"}), 500

@mechanic_bp.route("/mechanic/log_call/<int:job_id>", methods=["POST"])
@login_required
def log_call(job_id):
    from app.models.mechanic import MechJobCard, MechCommunication
    job_card = MechJobCard.query.get_or_404(job_id)
    
    # Ensure they own it
    active_shop = get_active_shop(current_user.id)
    if not active_shop or job_card.vehicle.client.user_id != current_user.id:
        return {"error": "Unauthorized"}, 403
        
    phone = job_card.vehicle.client.phone or "Unknown"
    
    from app.models.auth import InviteLog
    ilog = InviteLog(
        sender_id=current_user.id,
        recipient_phone=phone,
        program_slug="mechanic",
        invite_type="Phone Call",
        status="Logged"
    )
    db.session.add(ilog)
    
    comm = MechCommunication(
        job_card_id=job_card.id,
        comm_type="Phone Call",
        recipient=phone,
        message="Initiated phone call",
        status="Logged"
    )
    db.session.add(comm)
    db.session.commit()
    
    return {"status": "success"}










@mechanic_bp.route('/mechanic/public/job_card/<job_number>')
def public_job_card(job_number):
    from app.models.mechanic import MechJobCard, MechShop
    from datetime import datetime
    
    job_card = MechJobCard.query.filter_by(job_number=job_number).first_or_404()
    shop = None
    if job_card.vehicle and job_card.vehicle.client and job_card.vehicle.client.user_id:
        shop = MechShop.query.filter_by(id=job_card.shop_id,user_id=job_card.vehicle.client.user_id).first_or_404() if job_card.shop_id is not None else MechShop.query.filter_by(user_id=job_card.vehicle.client.user_id).first()
        
    today_date = datetime.utcnow().strftime('%Y-%m-%d')
    from app.models.debtors import BusinessBankAccount
    bank_account = BusinessBankAccount.query.filter_by(user_id=(active_shop.user_id if "active_shop" in locals() and active_shop else shop.user_id)).order_by(BusinessBankAccount.is_default.desc()).first()
    return render_template('program_mechanic/public_job_card.html', job_card=job_card, shop=shop, today_date=today_date, bank_account=bank_account)


@mechanic_bp.route("/mechanic/job_card/<int:id>/bill", methods=["POST"])
@login_required
def mark_billed(id):
    from app.models.mechanic import MechJobCard
    job_card = MechJobCard.query.get_or_404(id)
    from flask import abort
    if not job_card.vehicle or job_card.vehicle.client.user_id != current_user.id:
        abort(404)
    if job_card.status in ['Approved', 'Awaiting Deposit']:
        job_card.status = 'Billed'
        db.session.commit()
        flash("Job Card marked as Completed / Billed!", "success")
    else:
        flash("Only approved jobs can be billed.", "warning")
    return redirect(request.referrer or url_for('mechanic_bp.job_card_detail', id=id))


@mechanic_bp.route("/mechanic/job_card/<int:id>/accept", methods=["POST"])
@login_required
def accept_quote(id):
    from flask import abort
    job_card = MechJobCard.query.filter_by(id=id).populate_existing().with_for_update().first_or_404()
    if not job_card.vehicle or job_card.vehicle.client.user_id != current_user.id:
        abort(404)
    if job_card.status == 'Quote':
        job_card.status = 'Awaiting Deposit'
        db.session.commit()
        flash('Quotation accepted. Use Convert to Invoice when ready to issue an invoice.', 'success')
    return redirect(url_for('mechanic_bp.job_card_detail',id=id))


@mechanic_bp.route("/mechanic/job_card/<int:id>/record_deposit", methods=["POST"])
@login_required
def record_deposit(id):
    from app.models.debtors import Debtor, SenderProfile, DebtorLedger
    from app.models.mechanic import MechShop
    
    job_card = MechJobCard.query.get_or_404(id)
    from flask import abort
    if not job_card.vehicle or job_card.vehicle.client.user_id != current_user.id:
        abort(404)
    deposit_amount = request.form.get("deposit_amount", type=float)
    
    if deposit_amount and deposit_amount > 0:
        job_card.deposit_amount = (job_card.deposit_amount or 0) + deposit_amount
        if job_card.status == 'Awaiting Deposit':
            job_card.status = 'Approved' # Moving forward if it was awaiting
        
        # Move to debtors!
        client = job_card.vehicle.client
        if client:
            debtor = Debtor.query.filter_by(id=job_card.debtor_id,shop_id=job_card.shop_id,user_id=current_user.id).first() if job_card.debtor_id is not None else Debtor.query.filter_by(user_id=current_user.id, slug_reference='mechanic', name=client.name).first()
            if not debtor:
                sender_profile = SenderProfile.query.filter_by(user_id=current_user.id, is_default=True).first()
                debtor = Debtor(
                    user_id=current_user.id,
                    name=client.name,
                    phone=client.phone,
                    email=client.email,
                    slug_reference='mechanic',
                    sender_profile_id=sender_profile.id if sender_profile else None
                )
                db.session.add(debtor)
                db.session.flush() # get id
                

            # Step 1: Charge the full quote amount as a Debit (if not already charged)
            existing_charge = DebtorLedger.query.filter_by(
                debtor_id=debtor.id, 
                ref=f"JOB-{job_card.job_number}", 
                kind='debit'
            ).first()
            
            # Calculate total
            labor_total = sum(l.hours * l.rate_per_hour for l in job_card.labor_lines)
            parts_total = sum(p.quantity * p.markup_price for p in job_card.part_lines)
            subtotal = labor_total + parts_total
            vat_amount = subtotal * (job_card.vat_rate / 100.0)
            job_card_total = subtotal + vat_amount
        
            if not existing_charge and job_card_total > 0:
                charge_ledger = DebtorLedger(
                    debtor_id=debtor.id,
                    txn_date=db.func.current_date(),
                    kind='debit',
                    amount=int(job_card_total * 100),
                    description=f"Quotation for Job #{job_card.job_number}",
                    ref=f"JOB-{job_card.job_number}"
                )
                db.session.add(charge_ledger)
            
            # Step 2: Log payment as a credit transaction in DebtorLedger

            ledger = DebtorLedger(
                debtor_id=debtor.id,
                txn_date=db.func.current_date(),
                ref=f"DEP-{job_card.job_number}",
                description=f"Deposit for Job #{job_card.job_number}",
                amount=int(deposit_amount * 100),
                kind="credit"
            )
            db.session.add(ledger)
            
        db.session.commit()
        flash(f"Deposit of R {deposit_amount:.2f} recorded and synced to Debtors!", "success")
        
    return redirect(url_for('mechanic_bp.job_card_detail', id=id))


@mechanic_bp.route("/mechanic/client_accounts")
@login_required
def client_accounts():
    from app.models.debtors import Debtor
    
    try:
        debtors = Debtor.query.filter_by(user_id=current_user.id, slug_reference='mechanic').all()
        for d in debtors:
            total_debits = sum(l.amount for l in d.ledgers if l.kind == 'debit')
            total_credits = sum(l.amount for l in d.ledgers if l.kind == 'credit')
            d.current_balance = (total_debits - total_credits) / 100.0
    except Exception as e:
        debtors = []
        
    return render_template("program_mechanic/client_accounts.html", debtors=debtors)

@mechanic_bp.route("/mechanic/generate_debtors_schedule", methods=["POST"])
@login_required
def generate_debtors_schedule():
    from app.models.debtors import Debtor
    from app.models.mechanic import MechShop
    from app.models.auth import AitTokenWallet, AitTokenTransaction
    from app.models.billing import TokenTariff
    from datetime import datetime
    
    covered_by_subscription = False
    try:
        from app.program_subscriptions import pt_activity_covered_by_subscription
        covered_by_subscription = bool(pt_activity_covered_by_subscription(int(current_user.id), session=db.session))
    except Exception:
        covered_by_subscription = False

    if not covered_by_subscription:
        wallet = AitTokenWallet.query.filter_by(user_id=current_user.id).populate_existing().with_for_update().first()

        tariff = TokenTariff.query.filter_by(program_slug='mechanic', action_name='generate_schedule').first()
        if not tariff:
            tariff = TokenTariff(program_slug='mechanic', action_name='generate_schedule', base_token_cost=10)
            db.session.add(tariff)
            db.session.commit()

        token_cost = tariff.base_token_cost

        if not wallet or wallet.balance < token_cost:
            flash(f"You need {token_cost} tokens to generate a Debtors Schedule.", "error")
            return redirect(url_for("payment_bp.wallet_topup", subject_slug="mechanic"))

        # Deduct tokens
        wallet.balance -= token_cost
        txn = AitTokenTransaction(
            wallet_id=wallet.id,
            amount=-token_cost,
            description="Generated Debtors Schedule (Balance Sheet)"
        )
        db.session.add(txn)
        db.session.commit()
    
    start_date_str = request.form.get('start_date', '')
    end_date_str = request.form.get('end_date', '')
    
    try:
        start_date = datetime.strptime(start_date_str, '%Y-%m-%d').date() if start_date_str else None
        end_date = datetime.strptime(end_date_str, '%Y-%m-%d').date() if end_date_str else None
    except ValueError:
        start_date = None
        end_date = None

    shop = MechShop.query.filter_by(user_id=current_user.id).first()

    try:
        debtors = Debtor.query.filter_by(user_id=current_user.id, slug_reference='mechanic').all()
        total_owed = 0
        
        for d in debtors:
            valid_ledgers = d.ledgers
            if start_date:
                valid_ledgers = [l for l in valid_ledgers if l.txn_date >= start_date]
            if end_date:
                valid_ledgers = [l for l in valid_ledgers if l.txn_date <= end_date]
                
            total_debits = sum(l.amount for l in valid_ledgers if l.kind == 'debit')
            total_credits = sum(l.amount for l in valid_ledgers if l.kind == 'credit')
            d.current_balance = (total_debits - total_credits) / 100.0
            
            if d.current_balance > 0:
                total_owed += d.current_balance
                
    except Exception as e:
        db.session.rollback()
        debtors = []
        total_owed = 0
        
    return render_template("program_mechanic/debtors_schedule.html", 
                           debtors=debtors, 
                           total_owed=total_owed,
                           start_date=start_date_str,
                           end_date=end_date_str,
                           shop=shop)



@mechanic_bp.route("/mechanic/client_ledger/<int:debtor_id>")
@login_required
def client_ledger(debtor_id):
    from app.models.debtors import Debtor
    from datetime import datetime
    
    debtor = Debtor.query.filter_by(id=debtor_id, user_id=current_user.id).first_or_404()
    shop = MechShop.query.filter_by(id=debtor.shop_id, user_id=current_user.id).first_or_404() if debtor.shop_id is not None else None
    carpentry_account = bool(shop and (shop.trade or 'mechanic')!='mechanic')
    if request.args.get('shop_id') is not None and request.args.get('shop_id', type=int) != debtor.shop_id:
        from flask import abort
        abort(404)
    
    start_date_str = request.args.get('start_date')
    end_date_str = request.args.get('end_date')

    start_date = None
    end_date = None
    if start_date_str:
        try:
            start_date = datetime.strptime(start_date_str, '%Y-%m-%d').date()
        except ValueError:
            pass
    if end_date_str:
        try:
            end_date = datetime.strptime(end_date_str, '%Y-%m-%d').date()
        except ValueError:
            pass

    from app.models.debtors import DebtorLedger
    ledgers_query = DebtorLedger.query.filter_by(debtor_id=debtor.id).all()
    if carpentry_account:
        from app.protrade_ledger import ledger_period
        ledgers,period_opening_balance,closing_balance = ledger_period(ledgers_query,start_date,end_date)
    else:
        if start_date:
            ledgers_query = [l for l in ledgers_query if l.txn_date and l.txn_date >= start_date]
        if end_date:
            ledgers_query = [l for l in ledgers_query if l.txn_date and l.txn_date <= end_date]

        ledgers = sorted(ledgers_query, key=lambda l: (l.txn_date or datetime.min.date(), l.id))
    
        running_balance = 0
        for l in ledgers:
            if l.kind == 'debit':
                running_balance += l.amount
            else:
                running_balance -= l.amount
            l.running_balance = running_balance

        period_opening_balance=0
        closing_balance=running_balance
    # Fetch job cards for this client
    from app.models.mechanic import MechJobCard, MechVehicle, MechClient
    if debtor.shop_id is not None:
        job_cards = MechJobCard.query.filter_by(shop_id=debtor.shop_id, debtor_id=debtor.id).order_by(MechJobCard.created_at.desc()).all()
    else:
        job_cards = MechJobCard.query.join(MechVehicle).join(MechClient).filter(MechClient.name == debtor.name, MechClient.user_id == current_user.id).order_by(MechJobCard.created_at.desc()).all()

    from uuid import uuid4
    from app.protrade_ledger import format_cents
    return render_template("program_mechanic/client_ledger.html",
                           carpentry_account=carpentry_account,payment_key=uuid4().hex,ledger_money=format_cents if carpentry_account else None,
                           period_opening_balance=period_opening_balance,closing_balance=closing_balance,
                           debtor=debtor, 
                           ledgers=ledgers, 
                           job_cards=job_cards,
                           start_date=start_date_str, 
                           end_date=end_date_str)


@mechanic_bp.route("/mechanic/client_ledger/<int:debtor_id>/add_payment", methods=["POST"])
@login_required
def client_ledger_add_payment(debtor_id):
    from app.models.debtors import Debtor, DebtorLedger
    from datetime import datetime
    
    debtor = Debtor.query.filter_by(id=debtor_id, user_id=current_user.id).first_or_404()
    shop = MechShop.query.filter_by(id=debtor.shop_id, user_id=current_user.id).first_or_404() if debtor.shop_id is not None else None
    if request.args.get('shop_id') is not None and request.args.get('shop_id', type=int) != debtor.shop_id:
        from flask import abort
        abort(404)
    
    if shop and (shop.trade or 'mechanic')!='mechanic':
        from app.protrade_ledger import payment_cents
        from uuid import UUID
        from sqlalchemy.exc import IntegrityError
        from flask import abort
        try:
            if request.form.get('kind','credit')!='credit':
                raise ValueError('Payments must be credits.')
            amount=payment_cents(request.form.get('amount',''))
            txn_date=datetime.strptime(request.form.get('date',''),'%Y-%m-%d').date()
            method=request.form.get('payment_method')
            if method is not None and method not in ('Cash','EFT','eWallet','Card','Other'):
                raise ValueError('Choose a valid payment method.')
            ref=request.form.get('ref','').strip() or None
            desc=request.form.get('description','Payment received').strip() or 'Payment received'
            key=UUID(request.form.get('payment_key','')).hex
            if (not method and not ref) or len(ref or '')>100 or len(desc)>255:
                raise ValueError('Enter a payment reference (up to 100 characters).')
        except (ValueError,TypeError,AttributeError):
            flash('Enter a valid date, payment method and positive amount, then reopen the payment form.','warning')
            abort(400)
        Debtor.query.filter_by(id=debtor.id,user_id=current_user.id,shop_id=shop.id).with_for_update().first()
        existing=DebtorLedger.query.filter_by(debtor_id=debtor.id,payment_key=key).first()
        by_ref_query=DebtorLedger.query.filter_by(debtor_id=debtor.id,kind='credit',txn_date=txn_date,amount=amount,ref=ref)
        if ref is None:
            by_ref_query=by_ref_query.filter_by(payment_method=method)
        by_ref=by_ref_query.first()
        # Older forms used the reference field for the method. Recognise that
        # shape when checking duplicates, without rewriting historical records.
        compatible=None
        if method is not None and ref is None:
            compatible=DebtorLedger.query.filter_by(debtor_id=debtor.id,kind='credit',txn_date=txn_date,amount=amount,payment_method=None,ref=method).first()
        elif method is None and ref in ('Cash','EFT','eWallet','Card','Other'):
            compatible=DebtorLedger.query.filter_by(debtor_id=debtor.id,kind='credit',txn_date=txn_date,amount=amount,payment_method=ref,ref=None).first()
        existing=existing or by_ref or compatible
        if existing:
            if int(existing.amount)!=amount or existing.txn_date!=txn_date or (existing.payment_key==key and (existing.ref!=ref or (method is not None and existing.payment_method!=method))):
                abort(409)
            flash('This payment is already recorded.','info')
        else:
            db.session.add(DebtorLedger(debtor_id=debtor.id,txn_date=txn_date,ref=ref,description=desc,kind='credit',amount=amount,payment_key=key,payment_method=method))
            try:db.session.commit()
            except IntegrityError:
                db.session.rollback()
                flash('This payment is already recorded. Refresh the account before trying again.','warning')
                abort(409)
            flash('Payment recorded.','success')
        return redirect(url_for('mechanic_bp.client_ledger',debtor_id=debtor.id,shop_id=shop.id))

    try:
        amount_str = request.form.get('amount', '0')
        amount = int(float(amount_str) * 100)
        ref = request.form.get('ref', '')
        desc = request.form.get('description', 'Payment')
        kind = request.form.get('kind', 'credit')
        
        if kind not in ['credit', 'debit']:
            kind = 'credit'
            
        date_str = request.form.get('date')
        txn_date = datetime.strptime(date_str, '%Y-%m-%d').date() if date_str else db.func.current_date()
        
        if amount > 0:
            ledger = DebtorLedger(
                debtor_id=debtor.id,
                txn_date=txn_date,
                ref=ref,
                description=desc,
                kind=kind,
                amount=amount
            )
            db.session.add(ledger)
            db.session.commit()
            flash(f"Payment of R {amount/100.0:.2f} recorded successfully.", "success")
            # Auto-upgrade any active job cards for this client to 'Billed'
            from app.models.mechanic import MechJobCard, MechVehicle, MechClient
            active_jobs_query = MechJobCard.query.join(MechVehicle).join(MechClient).filter(
                MechClient.name == debtor.name,
                MechClient.user_id == current_user.id,
                MechJobCard.status.in_(['Awaiting Deposit', 'Approved'])
            )
            if debtor.shop_id is not None:
                active_jobs_query = active_jobs_query.filter(MechJobCard.shop_id == debtor.shop_id, MechJobCard.debtor_id == debtor.id)
            active_jobs = active_jobs_query.all()
            
            for j in active_jobs:
                j.status = 'Billed'
            db.session.commit()

        else:
            flash("Amount must be greater than 0.", "warning")
            
    except Exception as e:
        db.session.rollback()
        flash(f"Error recording payment: {e}", "danger")
        
    return redirect(url_for('mechanic_bp.client_ledger', debtor_id=debtor.id))


from app.models.debtors import BusinessBankAccount
from app.program_debtors.forms import BankAccountForm

@mechanic_bp.route("/mechanic/bank_accounts")
@login_required
def bank_accounts():
    bank_accounts = BusinessBankAccount.query.filter_by(user_id=current_user.id).order_by(BusinessBankAccount.created_at.desc()).all()
    bank_form = BankAccountForm()
    return render_template("program_mechanic/bank_accounts.html", bank_accounts=bank_accounts, bank_form=bank_form)


@mechanic_bp.route("/mechanic/add_bank_account", methods=["POST"])
@login_required
def add_bank_account():
    form = BankAccountForm()
    if form.validate_on_submit():
        if form.is_default.data:
            BusinessBankAccount.query.filter_by(user_id=current_user.id).update({'is_default': False})

        new_acc = BusinessBankAccount(
            user_id=current_user.id,
            bank_name=form.bank_name.data,
            account_name=form.account_name.data,
            account_number=form.account_number.data,
            bsb_branch=form.bsb_branch.data,
            swift_code=form.swift_code.data,
            is_default=form.is_default.data
        )

        if BusinessBankAccount.query.filter_by(user_id=current_user.id).count() == 0:
            new_acc.is_default = True

        db.session.add(new_acc)
        db.session.commit()
        flash("Bank account added successfully.", "success")
    return redirect(url_for("mechanic_bp.bank_accounts"))


@mechanic_bp.route("/mechanic/bank_account/<int:account_id>/set_default", methods=["POST"])
@login_required
def set_default_bank_account(account_id):
    acc = BusinessBankAccount.query.filter_by(id=account_id, user_id=current_user.id).first_or_404()
    BusinessBankAccount.query.filter_by(user_id=current_user.id).update({'is_default': False})
    acc.is_default = True
    db.session.commit()
    flash("Default bank account updated.", "success")
    return redirect(url_for("mechanic_bp.bank_accounts"))


@mechanic_bp.route("/mechanic/bank_account/<int:account_id>/delete", methods=["POST"])
@login_required
def delete_bank_account(account_id):
    acc = BusinessBankAccount.query.filter_by(id=account_id, user_id=current_user.id).first_or_404()
    db.session.delete(acc)
    db.session.commit()
    flash("Bank account deleted.", "info")
    return redirect(url_for("mechanic_bp.bank_accounts"))



@mechanic_bp.route("/mechanic/job_card/<int:id>/quick_odometer", methods=["POST"])
@login_required
def quick_update_odometer(id):
    from app.models.mechanic import MechJobCard
    job_card = MechJobCard.query.get_or_404(id)
    
    if job_card.vehicle.client.user_id != current_user.id:
        flash("Unauthorized", "danger")
        return redirect(url_for('mechanic_bp.mechanic_dashboard'))
        
    mileage_str = request.form.get('mileage')
    try:
        mileage = int(mileage_str)
        job_card.vehicle.mileage = mileage
        job_card.next_service_due = f"{mileage + 15000:,.0f} km"
        db.session.commit()
        flash("Odometer updated successfully.", "success")
    except ValueError:
        flash("Invalid odometer reading.", "danger")
        
    return redirect(url_for('mechanic_bp.job_card_detail', id=job_card.id))

@mechanic_bp.route("/mechanic/job_card/<int:id>/edit_vehicle", methods=["POST"])
@login_required
def edit_job_vehicle(id):
    from app.models.mechanic import MechJobCard
    job_card = MechJobCard.query.get_or_404(id)
    
    # Ensure ownership
    if job_card.vehicle.client.user_id != current_user.id:
        flash("Unauthorized", "error")
        return redirect(url_for('mechanic_bp.mechanic_dashboard'))
        
    job_card.vehicle.make = request.form.get("make")
    job_card.vehicle.model = request.form.get("model")
    job_card.vehicle.vin = request.form.get("vin")
    
    year_str = request.form.get("year")
    if year_str and year_str.isdigit():
        job_card.vehicle.year = int(year_str)
    else:
        job_card.vehicle.year = None
    
    mileage_str = request.form.get("mileage")
    if mileage_str and mileage_str.isdigit():
        job_card.vehicle.mileage = int(mileage_str)
        
    job_card.next_service_due = request.form.get("next_service_due")
    
    db.session.commit()
    flash("Vehicle details updated successfully.", "success")
    return redirect(url_for('mechanic_bp.job_card_detail', id=job_card.id))


@mechanic_bp.route("/mechanic/job_card/<int:id>/payment_method", methods=["POST"])
@login_required
def update_payment_method(id):
    from app.models.mechanic import MechJobCard
    job_card = MechJobCard.query.get_or_404(id)
    
    # Ensure ownership
    if job_card.vehicle.client.user_id != current_user.id:
        flash("Unauthorized", "danger")
        return redirect(url_for('mechanic_bp.mechanic_dashboard'))
        
    pm = request.form.get("payment_method")
    if pm in ['EFT', 'eWallet', 'Cash']:
        job_card.payment_method = pm
        db.session.commit()
        flash(f"Payment method updated to {pm}.", "success")
        
    return redirect(url_for('mechanic_bp.job_card_detail', id=job_card.id))


@mechanic_bp.route('/mechanic/shop/<int:shop_id>/boq/<int:quote_id>/sections', methods=['GET', 'POST'])
@login_required
def boq_sections(shop_id, quote_id):
    from app.protrade_sections import sections_page
    return sections_page(shop_id, quote_id)


@mechanic_bp.route('/mechanic/shop/<int:shop_id>/debtor/<int:debtor_id>/activity', methods=['GET', 'POST'])
@login_required
def work_activity(shop_id, debtor_id):
    from app.protrade_activity import activity_page
    return activity_page(shop_id, debtor_id)


@mechanic_bp.get('/mechanic/samples')
@login_required
def marketing_samples():
    from app.protrade_samples import samples_page
    return samples_page()


@mechanic_bp.route('/mechanic/main-directory')
@login_required
def protrade_main_directory():
    from app.protrade_directory_setup import setup_page
    return setup_page()


@mechanic_bp.route('/mechanic/main-directory/context')
@login_required
def protrade_directory_context():
    from app.protrade_directory_setup import setup_context
    return setup_context()
