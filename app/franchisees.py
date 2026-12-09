"""Global account-linked Franchise registration and administrative accountability."""
import hashlib
import re
import secrets
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from cryptography.fernet import Fernet, InvalidToken
from email_validator import validate_email, EmailNotValidError
from flask import Blueprint, abort, current_app, flash, g, redirect, render_template, request, url_for
from flask_login import current_user
from flask_mail import Message
from flask_wtf.csrf import CSRFError
from sqlalchemy import case, func, or_, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from app.extensions import db, mail
from app.utils.roles import is_admin
from app.models.auth import User
from app.models.franchisee import FranchiseeRegistration as CanonicalRegistration
from app.franchise_crypto import (ProfileProtectionError, shared_key, encrypt_private,
    decrypt_private)
from werkzeug.local import LocalProxy
from sqlalchemy import MetaData, Table, Column, Integer
from sqlalchemy.orm import registry
from threading import Lock

_legacy_model = None
_legacy_model_lock = Lock()


def legacy_model():
    # Separate metadata keeps the old table out of application create_all/autogeneration.
    global _legacy_model
    with _legacy_model_lock:
        if _legacy_model is None:
            metadata = MetaData()
            Table('user',metadata,Column('id',Integer,primary_key=True))
            table = CanonicalRegistration.__table__.to_metadata(metadata,name='ait_franchisee_registration')
            class LegacyRegistration:
                is_active = CanonicalRegistration.is_active
                is_suspended = CanonicalRegistration.is_suspended
                query = db.session.query_property(query_cls=type(CanonicalRegistration.query))
            registry(metadata=metadata).map_imperatively(LegacyRegistration,table)
            _legacy_model = LegacyRegistration
    return _legacy_model


Registration = LocalProxy(lambda: getattr(g,'franchise_registration_model',CanonicalRegistration))

franchisee_bp = Blueprint('franchisee_bp', __name__)


class RegistrationValidationError(ValueError):
    def __init__(self, errors):
        super().__init__('Please correct the highlighted fields.')
        self.errors = errors


@franchisee_bp.context_processor
def local_dates():
    def display(value):
        if isinstance(value, str):
            value = datetime.fromisoformat(value)
        return value.astimezone(ZoneInfo('Africa/Johannesburg')).strftime('%Y-%m-%d %H:%M SAST')
    return {'franchisee_date': display}


def now():
    return datetime.now(timezone.utc)


TERMS_VERSION = '2026-11-27'


def cipher():
    return Fernet(shared_key())


def normal_email(raw):
    try:
        value = validate_email(raw or '', check_deliverability=False).normalized.lower()
        if len(value) > 254:
            raise ValueError()
        return value
    except (EmailNotValidError, ValueError):
        raise ValueError('Enter a valid email address.') from None


def linked_user(email):
    users = User.query.filter(func.lower(User.email) == email).all()
    if len(users) > 1:
        abort(409, description='The account link needs Admin review before registration can continue.')
    return users[0].id if users else None


def audit(row, action, actor=None, **details):
    row.history = list(row.history or []) + [dict(action=action, actor_id=actor, at=now().isoformat(), **details)]


@franchisee_bp.before_request
def guard():
    if request.endpoint in {
        'franchisee_bp.opportunities',
        'franchisee_bp.registration_start',
        'franchisee_bp.output',
        'franchisee_bp.client_output',
        'franchisee_bp.client_payment',
        'franchisee_bp.client_reversal',
        'franchisee_bp.client_contact',
        'franchisee_bp.billing_profile',
    }:
        if not current_user.is_authenticated:
            abort(401)
    elif request.endpoint not in {'franchisee_bp.register', 'franchisee_bp.submitted'}:
        if not current_user.is_authenticated:
            abort(401)
        if not is_admin(current_user):
            abort(403)
    if request.endpoint != 'franchisee_bp.submitted':
        canonical,legacy,sequence = db.session.execute(text(
            "SELECT to_regclass('franchise_registration'),to_regclass('ait_franchisee_registration'),to_regclass('ait_franchisee_number_seq')")).one()
        if not sequence or not (canonical or legacy) or (canonical and legacy):
            abort(503,description='Franchise registration schema is unavailable or ambiguous. Contact AIT Admin; no migration is run automatically.')
        g.franchise_registration_model = CanonicalRegistration if canonical else legacy_model()
        definition = db.session.execute(text("""SELECT pg_get_constraintdef(oid)
          FROM pg_constraint WHERE conrelid=to_regclass(:table) AND conname='ck_franchisee_submitted'
          AND convalidated"""),{'table':'franchise_registration' if canonical else 'ait_franchisee_registration'}).scalar()
        g.franchise_simplified_ready = bool(definition and 'identity_ciphertext' not in definition and 'identity_digest' not in definition)



@franchisee_bp.errorhandler(ProfileProtectionError)
def protection_error(error):
    db.session.rollback()
    if request.endpoint == 'franchisee_bp.opportunities':
        registration = current_registration()
        return dashboard_response(registration,'edit' if request.form.get('action')=='save_profile' else 'register',str(error),503)
    return 'Private profile protection is unavailable. No changes were saved. Contact AIT Admin.',503


@franchisee_bp.after_request
def private_response(response):
    response.headers['Cache-Control'] = 'no-store, private'
    # Flask-WTF's strict HTTPS CSRF check needs the origin; private paths stay omitted.
    response.headers['Referrer-Policy'] = 'strict-origin'
    response.headers['X-Robots-Tag'] = 'noindex, nofollow'
    # Sensitive forms must not run third-party scripts from the global layout.
    response.headers['Content-Security-Policy'] = "default-src 'self'; script-src 'none'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"
    if request.endpoint in {'franchisee_bp.output', 'franchisee_bp.client_output'}:
        # Local Output handlers only; profile forms retain script-src none.
        response.headers['Content-Security-Policy'] = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; form-action 'self'; frame-ancestors 'none'; base-uri 'none'"
    return response


def current_registration(lock=False):
    # Stable account identity takes precedence over editable contact details.
    query = Registration.query
    if lock:
        query = query.populate_existing().with_for_update()
    row = query.filter_by(user_id=current_user.id).first()
    if row:
        return row
    try:
        email = normal_email(current_user.email)
    except ValueError:
        return None
    if linked_user(email) != current_user.id:
        abort(409, description='The account link needs Admin review.')
    matches = query.filter(func.lower(func.trim(Registration.email)) == email).all()
    if len(matches) > 1 or (matches and matches[0].user_id not in (None,current_user.id)):
        abort(409, description='The account link needs Admin review.')
    # Preserve older unlinked registrations; bind only on an explicit successful Save.
    return matches[0] if matches else None


@franchisee_bp.errorhandler(CSRFError)
def registration_csrf_error(error):
    if request.endpoint == 'franchisee_bp.opportunities' and current_user.is_authenticated:
        if not hasattr(g,'franchise_registration_model'):
            guard()
        registration = current_registration()
        return dashboard_response(registration, 'register',
                                  'Your form security check failed. Reload Register and submit again.', 400)
    return error.get_response()


@franchisee_bp.route('/franchisees/opportunities/register', endpoint='registration_start')
def registration_start():
    registration = current_registration()
    return redirect(url_for('franchisee_bp.opportunities', **({} if registration and registration.franchisee_number else {'area':'register'})))


@franchisee_bp.route('/franchisees/opportunities', methods=['GET', 'POST'])
def opportunities():
    area = request.args.get('area', '')
    if area not in {'', 'register', 'edit', 'close', 'clients', 'accounts', 'activity', 'financials', 'banking', 'earnings', 'protrade', 'programmes'}:
        abort(400)
    registration = current_registration()
    # Retired dashboard bookmarks no longer expose operational/earnings interfaces.
    if area in {'earnings','protrade'}:
        return redirect(url_for('franchisee_bp.opportunities',area='clients'))
    if area == 'close':
        return dashboard_response(registration, '')
    if area == 'edit' and (not registration or registration.status == 'Invited'):
        abort(409, description='Register before editing a saved profile.')
    if request.method == 'GET' and not area and not (registration and registration.franchisee_number):
        area = 'register'
    error, status, errors = None, 200, {}
    if request.method == 'POST':
        area = 'register'
        # Serialize self-registration for this account, including double submissions.
        User.query.filter_by(id=current_user.id).with_for_update().one()
        if request.form.get('action') == 'save_profile':
            registration = current_registration(lock=True)
            if not registration or registration.status == 'Invited':
                abort(409, description='No saved Franchise profile is available to update.')
            try:
                save_registration(registration, editing=True)
            except ValueError as exc:
                db.session.rollback()
                return dashboard_response(current_registration(), 'edit', str(exc), 400, getattr(exc,'errors',{}))
            except IntegrityError:
                db.session.rollback()
                return dashboard_response(current_registration(), 'edit', 'These contact or identity details are already registered.', 409)
            except SQLAlchemyError as exc:
                db.session.rollback()
                return dashboard_response(current_registration(),'edit',database_failure(exc,editing=True),503)
            flash('Franchise profile updated. Your original registration number and date are unchanged.', 'success')
            return redirect(url_for('franchisee_bp.opportunities', area='register'))
        try:
            email = normal_email(current_user.email)
        except ValueError:
            return dashboard_response(registration, area, 'Your AIT account needs a valid email address.', 400)
        if linked_user(email) != current_user.id:
            abort(409, description='The account link needs Admin review.')
        matches = Registration.query.filter(or_(Registration.user_id == current_user.id,
                                                func.lower(func.trim(Registration.email)) == email)).with_for_update().all()
        if len(matches) > 1 or (matches and matches[0].user_id not in (None, current_user.id)):
            abort(409, description='The account link needs Admin review.')
        registration = matches[0] if matches else Registration(
            email=email, user_id=current_user.id, status='Invited', created_at=now(),
            created_by=current_user.id, history=[])
        if registration.status == 'Invited' and not g.franchise_simplified_ready:
            return dashboard_response(current_registration(),area,
                'Simplified registration needs the approved franchise_registration_003 database migration. No registration was saved. Existing records are preserved.',503)
        if registration.status not in {'Invited', 'Submitted'}:
            return dashboard_response(registration, area, 'This registration has already been completed or reviewed.', 409)
        try:
            if request.form.get('accept_terms') != 'yes':
                raise RegistrationValidationError({'accept_terms':'Accept the AIT terms and Franchise participation conditions to register.'})
            if registration.status == 'Submitted' and request.form.get('action') == 'activate':
                registration.email = email
                registration.user_id = current_user.id
                activate_registration(registration, current_user.id, automatic=True)
                db.session.commit()
            elif registration.status == 'Invited':
                save_registration(registration, activate=True)
            else:
                return dashboard_response(registration, area, 'Use Complete Registration to activate your saved details.', 409)
        except ValueError as exc:
            db.session.rollback()
            error, status, errors = str(exc), 400, getattr(exc, 'errors', {})
        except IntegrityError:
            db.session.rollback()
            error, status = 'A registration already exists for these details.', 409
        except SQLAlchemyError as exc:
            db.session.rollback()
            return dashboard_response(current_registration(),area,database_failure(exc),503)
        else:
            flash('Registration complete. Your franchisee account is active.', 'success')
            return redirect(url_for('franchisee_bp.opportunities', area='register'))
        registration = current_registration()
    return dashboard_response(registration, area, error, status, errors)


def database_failure(error, editing=False):
    code = getattr(getattr(error,'orig',None),'pgcode',None)
    if code == '42501':
        return 'The database role lacks a required registration permission. No save was confirmed. Contact AIT Admin.'
    return ('Profile changes' if editing else 'Registration') + ' could not be confirmed. Reload the saved register before trying again.'


# Explicitly authorised Franchise offerings, independent of personal enrolments.
# Controlled centrally via Admin -> Security -> Bridge (system_settings).
# ProTrade ('mechanic' / 'protrade') defaults to ON when no explicit setting is saved.
FRANCHISE_PROGRAMME_KEY_PREFIX = 'franchise_enabled_'
GLOBAL_FRANCHISE_BRIDGE_KEY = 'bridge_show_global_franchise'
DEFAULT_FRANCHISE_SLUGS = frozenset({'mechanic', 'protrade'})
BRIDGE_HIDDEN_SLUGS = frozenset({'admin_general', 'spv', 'tpx', 'sms'})
FRANCHISE_PROGRAMME_META = {
    'mechanic': dict(
        slug='mechanic',
        name='ProTrade',
        description='Business document preparation for trade clients.',
    ),
    'protrade': dict(
        slug='protrade',
        name='ProTrade',
        description='Business document preparation for trade clients.',
    ),
}
FRANCHISE_PROGRAMMES = (dict(name='ProTrade', description='Business document preparation for trade clients.'),)


def _norm_slug(value):
    return str(value or '').strip().lower()


def _is_default_franchise_programme(slug, name=None):
    norm_slug = _norm_slug(slug)
    norm_name = str(name or '').strip().lower()
    return norm_slug in DEFAULT_FRANCHISE_SLUGS or norm_name == 'protrade'


def programme_display_name(slug, raw_name=None):
    norm_slug = _norm_slug(slug)
    if norm_slug == 'billing' or raw_name == 'Billing':
        return 'Property Management'
    if norm_slug == 'retire' or raw_name == 'AIT Retirement Centre Management':
        return 'Retirement Centre Management'
    if norm_slug in DEFAULT_FRANCHISE_SLUGS:
        return 'ProTrade'
    return raw_name or slug


def franchise_programme_settings(session=None):
    sess = session or db.session
    if not sess.execute(text("SELECT to_regclass('system_settings')")).scalar():
        return {}
    rows = sess.execute(
        text("SELECT key, value FROM system_settings WHERE key LIKE :prefix ESCAPE '\\'"),
        {'prefix': FRANCHISE_PROGRAMME_KEY_PREFIX.replace('_', '\\_') + '%'},
    ).all()
    prefix_len = len(FRANCHISE_PROGRAMME_KEY_PREFIX)
    result = {}
    for key, value in rows:
        if key and len(key) > prefix_len and key.startswith(FRANCHISE_PROGRAMME_KEY_PREFIX):
            slug_key = key[prefix_len:]
            flag = str(value).strip().lower() in {'1', 'true', 'on', 'yes'}
            result[slug_key] = flag
            result.setdefault(_norm_slug(slug_key), flag)
    return result


def is_franchise_enabled(slug, explicit=None, name=None):
    settings = franchise_programme_settings() if explicit is None else explicit
    if slug in settings:
        return bool(settings[slug])
    norm = _norm_slug(slug)
    if norm in settings:
        return bool(settings[norm])
    return _is_default_franchise_programme(slug, name=name)


def _history_is_suspended(history) -> bool:
    """Mirror FranchiseeRegistration.is_suspended for both ORM and raw JSON rows."""
    if not history:
        return False
    if isinstance(history, str):
        import json
        try:
            history = json.loads(history)
        except Exception:
            return False
    if not isinstance(history, list):
        return False
    for event in reversed(history):
        if isinstance(event, dict) and event.get('action') in {'suspended', 'reinstated'}:
            return event['action'] == 'suspended'
    return False


def get_user_franchise_eligibility(user_id: int, program_slug: str, session=None) -> dict:
    """Authoritative server-side Franchise registration & programme eligibility check.

    Reuses the existing Franchise registration table (``franchise_registration``, falling
    back to legacy ``ait_franchisee_registration`` if present) and central programme
    authorisation in ``system_settings`` (``franchise_enabled_<slug>``). Never mutates data.
    """
    sess = session or db.session
    slug = _norm_slug(program_slug)
    default_result = {
        "has_registration": False,
        "registration_id": None,
        "franchisee_number": None,
        "registration_status": None,
        "is_suspended": False,
        "is_active_franchisee": False,
        "programme_franchise_enabled": False,
        "is_eligible_for_programme": False,
    }
    if user_id is None:
        return default_result

    try:
        with sess.begin_nested():
            explicit = franchise_programme_settings(session=sess)
            programme_enabled = bool(is_franchise_enabled(slug, explicit=explicit))
    except Exception:
        programme_enabled = False
    default_result["programme_franchise_enabled"] = programme_enabled

    table_name = None
    try:
        with sess.begin_nested():
            canonical = sess.execute(text("SELECT to_regclass('franchise_registration')")).scalar()
            if canonical:
                table_name = "franchise_registration"
            else:
                legacy = sess.execute(text("SELECT to_regclass('ait_franchisee_registration')")).scalar()
                if legacy:
                    table_name = "ait_franchisee_registration"
    except Exception:
        table_name = None

    if not table_name:
        return default_result

    row = None
    try:
        with sess.begin_nested():
            row = sess.execute(
                text(f"""
                    SELECT id, user_id, email, status, franchisee_number, history
                      FROM {table_name}
                     WHERE user_id = :uid
                     LIMIT 1
                """),
                {"uid": int(user_id)},
            ).mappings().first()

            if row is None:
                user_email = sess.execute(
                    text('SELECT email FROM "user" WHERE id = :uid LIMIT 1'),
                    {"uid": int(user_id)},
                ).scalar()
                if user_email and str(user_email).strip():
                    matches = sess.execute(
                        text(f"""
                            SELECT id, user_id, email, status, franchisee_number, history
                              FROM {table_name}
                             WHERE user_id IS NULL
                               AND lower(trim(email)) = lower(trim(:email))
                             LIMIT 2
                        """),
                        {"email": str(user_email).strip()},
                    ).mappings().all()
                    if len(matches) == 1:
                        row = matches[0]
    except Exception:
        return default_result

    if row is None:
        return default_result

    status = str(row["status"] or "").strip() or None
    is_suspended = _history_is_suspended(row.get("history"))
    is_active = bool(status == "Approved" and not is_suspended)
    return {
        "has_registration": True,
        "registration_id": int(row["id"]),
        "franchisee_number": row.get("franchisee_number"),
        "registration_status": status,
        "is_suspended": is_suspended,
        "is_active_franchisee": is_active,
        "programme_franchise_enabled": programme_enabled,
        "is_eligible_for_programme": bool(is_active and programme_enabled),
    }


def set_franchise_programme_enabled(slug, enabled, session=None):
    sess = session or db.session
    if not sess.execute(text("SELECT to_regclass('system_settings')")).scalar():
        abort(503, description='Central system settings storage is unavailable. No changes were saved.')
    sess.execute(
        text("""
            INSERT INTO system_settings (key, value)
            VALUES (:k, :v)
            ON CONFLICT (key)
            DO UPDATE SET value = EXCLUDED.value
        """),
        {'k': f'{FRANCHISE_PROGRAMME_KEY_PREFIX}{slug}', 'v': '1' if enabled else '0'},
    )


def is_global_franchise_bridge_visible(session=None):
    sess = session or db.session
    if not sess.execute(text("SELECT to_regclass('system_settings')")).scalar():
        return True
    raw = sess.execute(
        text("SELECT value FROM system_settings WHERE key = :k"),
        {'k': GLOBAL_FRANCHISE_BRIDGE_KEY},
    ).scalar()
    if raw is None:
        return True
    return str(raw).strip().lower() in {'1', 'true', 'on', 'yes'}


def set_global_franchise_bridge_visible(visible, session=None):
    sess = session or db.session
    if not sess.execute(text("SELECT to_regclass('system_settings')")).scalar():
        abort(503, description='Central system settings storage is unavailable. No changes were saved.')
    sess.execute(
        text("""
            INSERT INTO system_settings (key, value)
            VALUES (:k, :v)
            ON CONFLICT (key)
            DO UPDATE SET value = EXCLUDED.value
        """),
        {'k': GLOBAL_FRANCHISE_BRIDGE_KEY, 'v': '1' if visible else '0'},
    )


def should_show_franchise_bridge_tile(enrolled_subjects, session=None):
    if not is_global_franchise_bridge_visible(session=session):
        return False
    explicit = franchise_programme_settings(session=session)
    for subj in enrolled_subjects or ():
        if isinstance(subj, dict):
            slug = subj.get('slug')
            name = subj.get('name')
        else:
            slug = getattr(subj, 'slug', None)
            name = getattr(subj, 'name', None)
        if not slug or _norm_slug(slug) in BRIDGE_HIDDEN_SLUGS:
            continue
        if is_franchise_enabled(slug, explicit, name=name):
            return True
    return False


def _programme_entry(slug, raw_name=None):
    norm_slug = _norm_slug(slug)
    meta = FRANCHISE_PROGRAMME_META.get(norm_slug)
    if meta or str(raw_name or '').strip().lower() == 'protrade':
        return dict(
            name='ProTrade',
            description='Business document preparation for trade clients.',
            slug=slug,
        )
    return dict(
        slug=slug,
        name=programme_display_name(slug, raw_name),
        description='Available under the AIT Global Franchise programme. Programme permissions and regulatory requirements remain separate.',
    )


def programme_data():
    explicit = franchise_programme_settings()
    items = []
    seen_names = set()
    protrade_in_catalogue = False
    if db.session.execute(text("SELECT to_regclass('auth_subject')")).scalar():
        has_sort = db.session.execute(
            text("SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('auth_subject') AND attname='sort_order' AND NOT attisdropped")
        ).scalar()
        order_sql = 'ORDER BY sort_order NULLS LAST, name, id' if has_sort else 'ORDER BY name, id'
        rows = db.session.execute(
            text(f"SELECT slug, name FROM auth_subject WHERE is_active = 1 {order_sql}")
        ).mappings().all()
        for row in rows:
            slug = row['slug']
            raw_name = row['name']
            if not slug or _norm_slug(slug) in BRIDGE_HIDDEN_SLUGS:
                continue
            if _is_default_franchise_programme(slug, raw_name):
                protrade_in_catalogue = True
            if is_franchise_enabled(slug, explicit, name=raw_name):
                entry = _programme_entry(slug, raw_name)
                if entry['name'] not in seen_names:
                    items.append(entry)
                    seen_names.add(entry['name'])
    if not protrade_in_catalogue and all(explicit.get(s) is not False for s in DEFAULT_FRANCHISE_SLUGS):
        entry = _programme_entry('mechanic', 'ProTrade')
        if entry['name'] not in seen_names:
            items.insert(0, entry)
    return tuple(items)


def client_activity():
    """Read completed, charged documents; never regenerate or charge a document."""
    from app.models.mechanic import MechShop, ProTradeDocument
    # Filter receipts and shops independently: a stale/mismatched shop association
    # must never expose another consultant's activity, even on a same-named shop.
    receipts = db.session.query(
        ProTradeDocument.shop_id.label('shop_id'),
        func.sum(case((ProTradeDocument.kind == 'quote', 1), else_=0)).label('quotations'),
        func.sum(case((ProTradeDocument.kind == 'invoice', 1), else_=0)).label('invoices'),
        func.sum(case((ProTradeDocument.kind == 'soa', 1), else_=0)).label('soas'),
        func.sum(ProTradeDocument.tokens).label('tokens_used'),
    ).filter(ProTradeDocument.user_id == current_user.id).group_by(ProTradeDocument.shop_id).subquery()
    rows = db.session.query(
        MechShop.business_name, MechShop.trade,
        *(func.coalesce(getattr(receipts.c,key),0).label(key)
          for key in ('quotations','invoices','soas','tokens_used')),
    ).outerjoin(receipts,receipts.c.shop_id == MechShop.id).filter(
        MechShop.user_id == current_user.id).order_by(MechShop.business_name,MechShop.id).all()
    totals = {key:sum(getattr(row,key) for row in rows)
              for key in ('quotations','invoices','soas','tokens_used')}
    return rows, totals


def dashboard_response(registration, area, error=None, status=200, errors=None):
    import uuid
    from app.franchise_client_billing import (
        authorised_franchise_programmes_for_user,
        build_client_soa,
        build_franchise_activity_register,
        build_franchise_financial_summary,
        franchise_client_schema_ready,
        get_franchise_billing_profile,
        parse_reporting_month,
        pt_business_identity_schema_ready,
        sync_franchise_client_accounts,
    )
    from app.program_subscriptions import billing_today

    identity, address = None, None
    editing = area == 'edit'
    values = {}
    if editing and registration and registration.address_ciphertext:
        try:
            address = decrypt_private(registration.address_ciphertext)
        except InvalidToken:
            error, status = 'Your registration is saved, but its private details could not be read. Contact AIT Admin.', 503
        else:
            values = dict(full_name=registration.full_name,cellphone=registration.cellphone,
                occupation=registration.occupation or '',address=address)

    authorised_programmes = authorised_franchise_programmes_for_user(current_user.id, session=db.session)
    auth_slugs = [p['slug'] for p in authorised_programmes]
    pm_enabled = 'billing' in auth_slugs
    pt_enabled = 'mechanic' in auth_slugs
    fc_schema_ready = franchise_client_schema_ready(db.session)
    pt_biz_ready = pt_business_identity_schema_ready(db.session)

    req_prog = (request.args.get('programme') or '').strip().lower()
    if req_prog:
        if req_prog not in auth_slugs:
            abort(403, description='Franchise participation is not authorised for the requested programme.')
        selected_programme = req_prog
    elif pm_enabled and area in {'accounts', 'activity', 'financials', 'banking'}:
        selected_programme = 'billing'
    elif pm_enabled and not pt_enabled:
        selected_programme = 'billing'
    elif pm_enabled and not area:
        selected_programme = 'billing'
    elif pt_enabled:
        selected_programme = 'mechanic'
    else:
        selected_programme = auth_slugs[0] if auth_slugs else 'mechanic'

    use_shared_client_workspace = bool(
        (selected_programme == 'billing' and pm_enabled)
        or (selected_programme == 'mechanic' and pt_enabled and fc_schema_ready)
    )
    selected_programme_label = programme_display_name(selected_programme)

    reporting_month, _, _ = parse_reporting_month(request.args.get('month'))
    activity, totals, programmes = [], {}, []
    client_accounts = []
    selected_account = None
    selected_soa = None
    pm_activity = None
    pt_activity = None
    selected_pt_business = None
    financial_summary = None
    billing_profile = None

    # Authorised Franchisees (including suspended read-only for historical client areas)
    can_view_history = bool(registration and registration.status == 'Approved')
    if registration and registration.is_active:
        if area == 'programmes':
            programmes = programme_data()
        elif area == 'clients' and selected_programme == 'mechanic' and not use_shared_client_workspace:
            activity, totals = client_activity()
    if can_view_history and use_shared_client_workspace:
        if area in {'clients', 'accounts'}:
            if fc_schema_ready:
                client_accounts = sync_franchise_client_accounts(current_user.id, selected_programme, session=db.session)
            if area == 'accounts' and fc_schema_ready:
                req_aid = request.args.get('account_id', type=int)
                if req_aid:
                    selected_account = next((a for a in client_accounts if a['id'] == req_aid), None)
                    if selected_account is None:
                        abort(403, description='Client account not found or does not belong to your Franchise account for this programme.')
                elif client_accounts:
                    selected_account = client_accounts[0]
                if selected_account is not None:
                    selected_soa = build_client_soa(
                        current_user.id,
                        selected_account['id'],
                        expected_program_slug=selected_programme,
                        session=db.session,
                    )
        elif area == 'activity':
            if selected_programme == 'billing':
                pm_activity = build_franchise_activity_register(current_user.id, 'billing', reporting_month=reporting_month, session=db.session)
            elif selected_programme == 'mechanic':
                pt_activity = build_franchise_activity_register(current_user.id, 'mechanic', reporting_month=reporting_month, session=db.session)
                req_bkey = (request.args.get('business_key') or '').strip()
                if req_bkey:
                    selected_pt_business = next(
                        (r for r in (pt_activity.get('rows') or []) if r.get('client_key') == req_bkey),
                        None,
                    )
        elif area == 'financials':
            financial_summary = build_franchise_financial_summary(current_user.id, selected_programme, reporting_month=reporting_month, session=db.session)
        elif area == 'banking':
            billing_profile = get_franchise_billing_profile(current_user.id, session=db.session)

    return render_template(
        'franchisees/opportunities.html',
        registration=registration,
        area=area,
        activity=activity,
        activity_totals=totals,
        programmes=programmes,
        authorised_programmes=authorised_programmes,
        selected_programme=selected_programme,
        selected_programme_label=selected_programme_label,
        use_shared_client_workspace=use_shared_client_workspace,
        pm_franchise_enabled=pm_enabled,
        pt_franchise_enabled=pt_enabled,
        fc_schema_ready=fc_schema_ready,
        pt_business_schema_ready=pt_biz_ready,
        reporting_month=reporting_month,
        client_accounts=client_accounts,
        selected_account=selected_account,
        selected_soa=selected_soa,
        pm_activity=pm_activity,
        pt_activity=pt_activity,
        selected_pt_business=selected_pt_business,
        financial_summary=financial_summary,
        billing_profile=billing_profile,
        payment_idempotency_key=uuid.uuid4().hex,
        today_iso=billing_today().isoformat(),
        error=error,
        errors=errors or {},
        identity=identity,
        address=address,
        editing=editing,
        registration_values=values,
        profile_unavailable=editing and registration is not None and not values,
        registration_unavailable=registration is None and status==503,
        simplified_ready=getattr(g,'franchise_simplified_ready',False),
    ), status


@franchisee_bp.route('/admin/franchisees', methods=['GET', 'POST'])
def register_index():
    from app.franchise_client_billing import build_admin_franchise_oversight
    reporting_month = (request.args.get('month') or '').strip() or None
    if request.method == 'POST':
        cipher()  # Require shared AIT protection before issuing an optional legacy invitation.
        try:
            email = normal_email(request.form.get('email'))
        except ValueError as error:
            oversight = build_admin_franchise_oversight(reporting_month=reporting_month, session=db.session)
            return render_template('franchisees/index.html', rows=Registration.query.order_by(Registration.id.desc()).all(), oversight=oversight, error=str(error)), 400
        if Registration.query.filter_by(email=email).first():
            abort(409, description='A registration for this email already exists. Review its status or resend its invitation.')
        row = Registration(email=email, user_id=linked_user(email), status='Invited', created_at=now(), created_by=current_user.id, history=[])
        db.session.add(row)
        return invite(row)
    oversight = build_admin_franchise_oversight(reporting_month=reporting_month, session=db.session)
    return render_template('franchisees/index.html', rows=Registration.query.order_by(Registration.id.desc()).all(), oversight=oversight)


def invite(row):
    token = secrets.token_urlsafe(32)
    row.invitation_digest = hashlib.sha256(token.encode()).hexdigest()
    row.invitation_expires_at = now() + timedelta(hours=48)
    row.invitation_sent_at = None
    audit(row, 'invited', current_user.id)
    try:
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        abort(409, description='A registration already exists for this email or linked account.')
    # Build from a configured canonical host, never an untrusted Host header.
    origin = (current_app.config.get('FRANCHISEE_PUBLIC_ORIGIN') or '').rstrip('/')
    if not re.fullmatch(r'https://[A-Za-z0-9.-]+(?::[0-9]+)?', origin):
        abort(503, description='The invitation URL is not configured. Admin can resend after configuration.')
    link = origin + url_for('franchisee_bp.register', token=token)
    try:
        if current_app.config.get('MAIL_SUPPRESS_SEND'):
            raise RuntimeError('Mail unavailable')
        mail.send(Message(subject='AIT franchisee registration invitation', recipients=[row.email],
                          body='You are invited to register with AIT. Complete the form within 48 hours:\n\n' + link + '\n\nRegistration requires Admin approval and does not create a franchise agreement or change programme access or commercial terms.'))
    except Exception:
        # No recipient, token, message body or transport exception is logged.
        row = Registration.query.filter_by(id=row.id).populate_existing().with_for_update().one()
        audit(row, 'delivery_unconfirmed', current_user.id)
        db.session.commit()
        abort(503, description='Invitation delivery was not confirmed. Admin can explicitly resend; the previous link will then expire.')
    row = Registration.query.filter_by(id=row.id).populate_existing().with_for_update().one()
    if row.invitation_digest == hashlib.sha256(token.encode()).hexdigest():
        row.invitation_sent_at = now()
    audit(row, 'invitation_sent', current_user.id)
    db.session.commit()
    flash('Invitation sent. Registration is awaiting submission.', 'success')
    return redirect(url_for('franchisee_bp.register_index'))


@franchisee_bp.route('/admin/franchisees/<int:identifier>/resend', methods=['POST'])
def resend(identifier):
    cipher()
    row = Registration.query.filter_by(id=identifier).with_for_update().first_or_404()
    if row.status != 'Invited':
        abort(409, description='Only an unsubmitted invitation can be resent.')
    return invite(row)


def invitation(token):
    if not re.fullmatch(r'[A-Za-z0-9_-]{43}', token or ''):
        abort(400, description='This invitation is invalid, expired or already used.')
    digest = hashlib.sha256(token.encode()).hexdigest()
    row = Registration.query.filter_by(invitation_digest=digest).with_for_update().first()
    if not row or row.status != 'Invited' or not row.invitation_expires_at or row.invitation_expires_at <= now():
        abort(400, description='This invitation is invalid, expired or already used.')
    if current_user.is_authenticated and current_user.id != linked_user(row.email):
        abort(403, description='Open this invitation signed out, or sign in with the invited account.')
    return row


def activate_registration(row, actor, automatic=False):
    if not row.franchisee_number:
        with db.session.no_autoflush:
            number = db.session.execute(text("SELECT nextval('ait_franchisee_number_seq')")).scalar_one()
        row.franchisee_number = f'FR-{number:04d}'
    row.status, row.reviewed_at = 'Approved', now()
    row.reviewed_by = None if automatic else actor
    audit(row, 'automatically_activated' if automatic else 'approved', actor,
          **({'terms_version':TERMS_VERSION, 'terms_accepted':True} if automatic else {}))


def save_registration(row, activate=False, editing=False):
    if not current_user.is_authenticated:
        abort(401,description='Sign in to your existing AIT account to register.')
    if editing:
        try:
            previous_address = decrypt_private(row.address_ciphertext)
        except InvalidToken:
            abort(503,description='Saved address cannot be read; no changes were saved. Contact AIT Admin.')
    name = ' '.join((request.form.get('full_name') or '').split())
    phone = re.sub(r'[\s()-]','',request.form.get('cellphone') or '')
    address = (request.form.get('address') or '').strip()
    occupation = (request.form.get('occupation') or '').strip()
    errors = {}
    if not name or len(name)>160:
        errors['full_name']='Enter your full name (up to 160 characters).'
    if not re.fullmatch(r'(?:0[0-9]{9}|\+27[0-9]{9})',phone):
        errors['cellphone']='Enter a valid SA cellphone number, starting with 0 or +27.'
    if not 5<=len(address)<=1000:
        errors['address']='Enter a residential address (5-1000 characters).'
    if len(occupation)>160:
        errors['occupation']='Use up to 160 characters for your occupation.'
    try:
        email=normal_email(current_user.email)
    except ValueError:
        errors['account']='Your AIT account needs a valid email address. Update your AIT account before saving.'
    if errors:
        raise RegistrationValidationError(errors)
    if not editing or address!=previous_address:
        row.address_ciphertext=encrypt_private(address)
    # SA ID fields are historical only. Never read, validate, digest, clear or
    # overwrite them during registration/editing, even if forged fields are posted.
    row.full_name,row.cellphone,row.occupation,row.email=name,phone,occupation or None,email
    row.user_id=current_user.id
    if editing:
        audit(row,'profile_updated',current_user.id)
    else:
        row.status,row.submitted_at,row.invitation_digest='Submitted',now(),None
        audit(row,'submitted',current_user.id)
        db.session.add(row)
        if activate:
            activate_registration(row,current_user.id,automatic=True)
    db.session.commit()


@franchisee_bp.route('/franchisees/register/<token>', methods=['GET', 'POST'])
def register(token):
    # Preserve old invitation URLs/records, but all new profile entry uses the
    # authenticated, account-email workflow rather than a second public form.
    if not current_user.is_authenticated:
        abort(401,description='Sign in to your existing AIT account, then open Franchise Register.')
    invitation(token)
    return redirect(url_for('franchisee_bp.opportunities',area='register'))


@franchisee_bp.route('/franchisees/submitted')
def submitted():
    return render_template('franchisees/submitted.html')


@franchisee_bp.route('/admin/franchisees/<int:identifier>', methods=['GET', 'POST'])
def review(identifier):
    row = Registration.query.filter_by(id=identifier).with_for_update().first_or_404()
    identity = address = None
    if row.identity_ciphertext or row.address_ciphertext:
        try:
            identity = decrypt_private(row.identity_ciphertext) if row.identity_ciphertext else None
            address = decrypt_private(row.address_ciphertext) if row.address_ciphertext else None
        except InvalidToken:
            abort(503, description='Private registration details cannot be read. Contact AIT Admin.')
    if request.method == 'POST':
        action = request.form.get('action')
        if row.status == 'Approved' and action in {'suspend', 'reinstate'}:
            if (action == 'suspend') == row.is_suspended:
                abort(409, description='This registration is already in the requested state.')
            audit(row, 'suspended' if action == 'suspend' else 'reinstated', current_user.id)
        elif row.status == 'Submitted' and action in {'approve', 'reject'}:
            if action == 'approve':
                activate_registration(row, current_user.id)
            else:
                row.status, row.reviewed_at, row.reviewed_by = 'Rejected', now(), current_user.id
                audit(row, 'rejected', current_user.id)
        else:
            abort(409, description='This action is not available for the registration status.')
        db.session.commit()
        return redirect(url_for('franchisee_bp.review', identifier=row.id))
    return render_template('franchisees/review.html', row=row, identity=identity, address=address)


@franchisee_bp.route('/franchisees/output', methods=['GET','POST'])
def output():
    from app.franchise_output import output_page
    return output_page()


@franchisee_bp.route('/franchisees/client-output', methods=['GET', 'POST'], endpoint='client_output')
def client_output():
    from app.franchise_output import client_output_page
    return client_output_page()


@franchisee_bp.post('/franchisees/clients/<int:account_id>/payment', endpoint='client_payment')
def client_payment(account_id):
    from datetime import date as _date
    from app.franchise_client_billing import get_authorised_client_account, record_franchise_client_payment
    from app.program_subscriptions import billing_today

    req_prog = (request.form.get('programme') or '').strip().lower() or None
    try:
        acc = get_authorised_client_account(
            current_user.id,
            account_id,
            expected_program_slug=req_prog,
            session=db.session,
        )
    except PermissionError as exc:
        abort(403, description=str(exc))
    acc_prog = str(acc['program_slug'])

    raw_date = (request.form.get('tx_date') or '').strip()
    try:
        tx_date = _date.fromisoformat(raw_date) if raw_date else billing_today()
    except ValueError:
        flash('Enter a valid payment date.', 'danger')
        return redirect(url_for('franchisee_bp.opportunities', area='accounts', programme=acc_prog, account_id=account_id))

    try:
        res = record_franchise_client_payment(
            current_user.id,
            account_id,
            tx_date=tx_date,
            amount=request.form.get('amount'),
            payment_method=request.form.get('payment_method', ''),
            payment_reference=request.form.get('payment_reference', ''),
            notes=request.form.get('notes'),
            idempotency_key=request.form.get('idempotency_key'),
            actor_id=current_user.id,
            session=db.session,
        )
    except PermissionError as exc:
        abort(403, description=str(exc))
    except ValueError as exc:
        flash(str(exc), 'danger')
        return redirect(url_for('franchisee_bp.opportunities', area='accounts', programme=acc_prog, account_id=account_id))

    if res.get('duplicate'):
        flash('This payment was already recorded (duplicate submission prevented).', 'info')
    else:
        flash(f"Payment of {res['amount']:.2f} {res['currency_code']} recorded (ref: {res['reference']}).", 'success')
    return redirect(url_for('franchisee_bp.opportunities', area='accounts', programme=acc_prog, account_id=account_id))


@franchisee_bp.post('/franchisees/clients/<int:account_id>/reverse/<int:tx_id>', endpoint='client_reversal')
def client_reversal(account_id, tx_id):
    from app.franchise_client_billing import get_authorised_client_account, reverse_franchise_client_transaction

    req_prog = (request.form.get('programme') or '').strip().lower() or None
    try:
        acc = get_authorised_client_account(
            current_user.id,
            account_id,
            expected_program_slug=req_prog,
            session=db.session,
        )
    except PermissionError as exc:
        abort(403, description=str(exc))
    acc_prog = str(acc['program_slug'])

    try:
        reverse_franchise_client_transaction(
            current_user.id,
            tx_id,
            reason=request.form.get('reason', ''),
            replacement_amount=request.form.get('replacement_amount'),
            replacement_method=request.form.get('replacement_method'),
            replacement_reference=request.form.get('replacement_reference'),
            expected_account_id=account_id,
            actor_id=current_user.id,
            session=db.session,
        )
    except PermissionError as exc:
        abort(403, description=str(exc))
    except ValueError as exc:
        flash(str(exc), 'danger')
        return redirect(url_for('franchisee_bp.opportunities', area='accounts', programme=acc_prog, account_id=account_id))

    flash('Transaction reversal recorded cleanly. Original audit record preserved.', 'success')
    return redirect(url_for('franchisee_bp.opportunities', area='accounts', programme=acc_prog, account_id=account_id))


@franchisee_bp.post('/franchisees/clients/<int:account_id>/contact', endpoint='client_contact')
def client_contact(account_id):
    from app.franchise_client_billing import get_authorised_client_account, update_client_account_contact

    req_prog = (request.form.get('programme') or '').strip().lower() or None
    try:
        acc = get_authorised_client_account(
            current_user.id,
            account_id,
            expected_program_slug=req_prog,
            session=db.session,
        )
    except PermissionError as exc:
        abort(403, description=str(exc))
    acc_prog = str(acc['program_slug'])

    try:
        update_client_account_contact(
            current_user.id,
            account_id,
            contact_email=request.form.get('contact_email'),
            contact_phone=request.form.get('contact_phone'),
            session=db.session,
        )
    except PermissionError as exc:
        abort(403, description=str(exc))
    flash('Client contact details updated.', 'success')
    return redirect(url_for('franchisee_bp.opportunities', area='accounts', programme=acc_prog, account_id=account_id))


@franchisee_bp.post('/franchisees/billing-profile', endpoint='billing_profile')
def billing_profile():
    from app.franchise_client_billing import (
        authorised_franchise_programmes_for_user,
        save_franchise_billing_profile,
    )

    authorised = authorised_franchise_programmes_for_user(current_user.id, session=db.session)
    auth_slugs = [p['slug'] for p in authorised]
    req_prog = (request.form.get('programme') or request.args.get('programme') or '').strip().lower()
    if req_prog:
        if req_prog not in auth_slugs:
            abort(403, description='Franchise participation is not authorised for the requested programme.')
        target_prog = req_prog
    else:
        target_prog = 'billing' if 'billing' in auth_slugs else (auth_slugs[0] if auth_slugs else 'billing')

    try:
        save_franchise_billing_profile(
            current_user.id,
            request.form,
            program_slug=target_prog,
            actor_id=current_user.id,
            session=db.session,
        )
    except PermissionError as exc:
        abort(403, description=str(exc))
    except RuntimeError as exc:
        abort(503, description=str(exc))
    flash('Franchisee billing and banking details saved.', 'success')
    return redirect(url_for('franchisee_bp.opportunities', area='banking', programme=target_prog))
