# app/__init__.py
import os as _os
from flask_migrate import Migrate
migrate = Migrate()

from app.payments.pricing import number_to_words, price_cents_for
from app.bootstrap.subjects import ensure_core_subjects
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass
from datetime import datetime
from pathlib import Path
import logging, uuid
import matplotlib
matplotlib.use("Agg")
from flask import Flask, g, request, current_app
from flask_login import LoginManager, current_user
from sqlalchemy import text, event
from sqlalchemy import text as sa_text
from sqlalchemy import event
from jinja2 import select_autoescape
from flask_mail import Message  # only Message here
from app.extensions import mail, db, login_manager, csrf
from app.utils.request_logging import redacted_fields
from app.models.loss import LcaRun, LcaResult
from app.models.auth import User
from app.models.thunee import ThuneeGame, ThuneePlayer, ThuneeTrick, ThuneeScore
from config import DEFAULT_LOGIN_EMAIL, Config
from os import getenv
import os  # sqlite3 no longer needed
import click
from hashlib import sha256
from app.models.visit import VisitLog
from app.models.payment import PaystackPayment
from werkzeug.middleware.proxy_fix import ProxyFix
from dotenv import load_dotenv, find_dotenv
load_dotenv(find_dotenv(), override=False)  # picks up your .env locally
from flask_wtf.csrf import generate_csrf
from datetime import date
from flask import Flask, render_template_string

BASE_DIR = Path(__file__).resolve().parent
TEMPLATES_DIR = BASE_DIR / "templates"
STATIC_DIR = BASE_DIR / "static"

def create_app(test_config=None, *, operator_mode=False):
    app = Flask(__name__, instance_relative_config=True, 
        #template_folder=str(TEMPLATES_DIR),
        ##static_folder="../static",)

        template_folder="templates",
        static_folder="static",
    )

    from app.logging_security import RequestSecretFilter
    if not any(isinstance(item, RequestSecretFilter) for item in app.logger.filters):
        app.logger.addFilter(RequestSecretFilter())

    Path(app.instance_path).mkdir(parents=True, exist_ok=True)

    # 1) Base config object (config.py at project root)
    app.config.from_object("config.Config")

    # 2) Instance overrides (instance/config.py) – safe if missing
    app.config.from_pyfile("config.py", silent=True)

    # 3) Environment overrides (e.g., FLASK_SQLALCHEMY_DATABASE_URI)
    app.config.from_prefixed_env()

    if test_config is not None:
        app.config.update(test_config)

               
    # Factory-only switch cannot be enabled accidentally through environment config.
    app.config["AIT_OPERATOR_MODE"] = bool(operator_mode)

    # 3) Init extensions AFTER config
    db.init_app(app)
    csrf.init_app(app)
    mail.init_app(app)
    login_manager.init_app(app)
    
    @login_manager.unauthorized_handler
    def unauthorized():
        from flask import request, redirect, url_for
        if request.path.startswith("/adv-math"):
            return redirect(url_for("adv_math_bp.about"))
        return redirect(url_for("auth_bp.login", next=request.url))

    migrate.init_app(app, db)

    # Operator commands initialize extensions but never run boot-time DB repairs.
    if not operator_mode:
        with app.app_context():
            # Auto-migrate database on boot (especially for Render)
            if os.getenv("SKIP_AUTO_MIGRATE", "0") != "1":
                try:
                    import flask_migrate
                    flask_migrate.upgrade()
                    app.logger.info("Database auto-migrated successfully.")
                except Exception as e:
                    app.logger.error(f"Auto-migration skipped or failed: {e}")

                # Additive ProTrade upgrade, independent of legacy Alembic heads.
                from app.protrade_price_schema import ensure_price_list_schema
                ensure_price_list_schema(db.engine)



            try:
                db.session.execute(text("ALTER TABLE mech_shops ADD COLUMN shadow_spent_cents INTEGER DEFAULT 0;"))
                db.session.commit()
            except Exception:
                db.session.rollback()


            try:
                db.session.execute(text("ALTER TABLE crm_practice ADD COLUMN clearing_house_provider VARCHAR(50);"))
                db.session.commit()
            except Exception:
                db.session.rollback()
            try:
                db.session.execute(text("ALTER TABLE soa_profile ADD COLUMN letterhead_url VARCHAR(255);"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE soa_profile ADD COLUMN use_custom_letterhead BOOLEAN DEFAULT FALSE;"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_shops ADD COLUMN bank_details TEXT;"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_vehicles DROP CONSTRAINT IF EXISTS mech_vehicles_vin_key;"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_vehicles ADD COLUMN mileage INTEGER;"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_vehicles ADD COLUMN engine_no VARCHAR(100);"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_vehicles ADD COLUMN gvm VARCHAR(50);"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_vehicles ADD COLUMN tare VARCHAR(50);"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_vehicles ADD COLUMN disk_license_no VARCHAR(100);"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE sender_profile ADD COLUMN letterhead_url VARCHAR(255);"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE sender_profile ADD COLUMN use_custom_letterhead BOOLEAN DEFAULT FALSE;"))
                db.session.commit()
            except Exception:
                db.session.rollback()


            try:
                db.session.execute(text("ALTER TABLE crm_practice ADD COLUMN clearing_house_api_key VARCHAR(255);"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_shops ADD COLUMN letterhead_url VARCHAR(255);"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                # For SQLite it might be BOOLEAN or INTEGER, for Postgres it's BOOLEAN
                db.session.execute(text("ALTER TABLE mech_shops ADD COLUMN use_custom_letterhead BOOLEAN DEFAULT FALSE;"))
                db.session.commit()
            except Exception:
                db.session.rollback()
            
            try:
                db.session.execute(text("UPDATE auth_subject SET paid_days = NULL WHERE slug = 'reading'"))
                db.session.commit()
            except Exception:
                db.session.rollback()


            try:
                db.session.execute(text("ALTER TABLE spv_participations ADD COLUMN pseudonym VARCHAR(100)"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE spv_investors ADD COLUMN pseudonym VARCHAR(100)"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("UPDATE spv SET name = 'Dale SPV', description = 'Integrated healthcare, wellness, retirement and housing redevelopment precinct.' WHERE name LIKE '%Almond Dale%'"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE adv_math_question ADD COLUMN concepts_tested VARCHAR(255)"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE debtor_charge_map ADD COLUMN day_of_month INTEGER DEFAULT 1"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_labor_lines ADD COLUMN time_in VARCHAR(10)"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_labor_lines ADD COLUMN time_out VARCHAR(10)"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_shops ADD COLUMN vat_rate FLOAT DEFAULT 0.0"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_job_cards ADD COLUMN vat_rate FLOAT DEFAULT 0.0"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_job_cards ADD COLUMN deposit_amount FLOAT DEFAULT 0.0"))
                db.session.commit()
            except Exception:
                db.session.rollback()

            try:
                db.session.execute(text("ALTER TABLE mech_vehicles ADD COLUMN license_disk_url VARCHAR(500)"))
                db.session.commit()
            except Exception:
                db.session.rollback()

    # 4) Template helpers
    app.jinja_env.globals.update(csrf_token=generate_csrf)
    app.jinja_env.autoescape = select_autoescape(['html', 'htm', 'xml'])
    app.jinja_env.globals['number_to_words'] = number_to_words
    
    app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_host=1)

    app.config.from_mapping(
        SMTP_HOST=os.getenv("SMTP_HOST", "smtp.zoho.com"),
        SMTP_PORT=int(os.getenv("SMTP_PORT", 587)),
        SMTP_USERNAME=os.getenv("SMTP_USERNAME"),
        SMTP_PASSWORD=os.getenv("SMTP_PASSWORD"),
        CONTACT_TO_EMAIL=os.getenv("CONTACT_TO_EMAIL", os.getenv("SMTP_USERNAME")),
    )

    app.config["LOSS_FREE"] = os.getenv("LOSS_FREE", "false").lower() in ("1", "true", "yes")

    # (optional) ensure keys are present – maps OS envs directly if Config missed any


    @app.context_processor
    def inject_now():
        return {"now": datetime.utcnow}
    
    # make {{ csrf_token() }} available
    @app.context_processor
    def inject_csrf():
        return {"csrf_token": generate_csrf}
    
    @app.context_processor
    def inject_nav_subjects():
        try:
            from app.models.auth import AuthSubject
            live_programs = AuthSubject.query.filter_by(is_active=1, show_on_welcome=True).order_by(AuthSubject.name).all()
            coming_soon = AuthSubject.query.filter_by(is_active=1, show_on_welcome=False).order_by(AuthSubject.name).all()
            return {"nav_live_programs": live_programs, "nav_coming_soon": coming_soon}
        except Exception:
            return {"nav_live_programs": [], "nav_coming_soon": []}
    
    @app.before_request
    def _inject_country():
        g.country_iso2 = (request.headers.get('cf-ipcountry') or 'ZA').upper()


    @app.before_request
    def log_site_hit():
        # skip obvious noise / health / static / admin activity polling
        if (
            request.endpoint in ("static",)
            or request.path.startswith("/healthz")
            or request.path.startswith("/admin/api/user-activity")
        ):
            return

        try:
            uid   = current_user.id if getattr(current_user, "is_authenticated", False) else None
            authd = bool(getattr(current_user, "is_authenticated", False))
        except Exception:
            uid, authd = None, False

        ua = (request.headers.get("User-Agent") or "")[:255]

        try:
            db.session.execute(
                sa_text("""
                    INSERT INTO site_hit (path, user_id, is_auth, user_agent)
                    VALUES (:path, :uid, :authd, :ua)
                """),
                {"path": request.url_rule.rule if request.blueprint == 'franchisee_bp' and request.url_rule else request.path, "uid": uid, "authd": authd, "ua": ua},
            )
            db.session.commit()
        except Exception:
            # don’t break the site if logging fails
            db.session.rollback()

    @app.context_processor
    def _inject_helpers():
        from app.admin.user_activity_notifications import (
            current_admin_actor_key,
            is_authorised_platform_admin,
        )
        is_pa = is_authorised_platform_admin()
        return dict(
            price_cents_for=price_cents_for,
            is_platform_admin=is_pa,
            admin_notif_actor_key=current_admin_actor_key() if is_pa else None,
        )

    @login_manager.user_loader
    def load_user(user_id: str):
        from app.models.auth import User
        try:
            return db.session.get(User, int(user_id))
        except Exception:
            return None

    
    register_cli(app)  # ← registers the two CLI commands
 

    @app.cli.command("mail-test")
    def mail_test():
        to = current_app.config.get("CONTACT_TO_EMAIL") or current_app.config["MAIL_USERNAME"]
        msg = Message(
            subject="AIT mail test",
            recipients=[to],
            # IMPORTANT: don't set sender here; use MAIL_DEFAULT_SENDER
            body="If you see this, SMTP is working. – AIT Platform"
        )
        mail.send(msg)
        print(f"Sent test email to {to} via {current_app.config.get('MAIL_SERVER')}:{current_app.config.get('MAIL_PORT')}")

    # Register a simple CLI to create/seed ref_country_currency (SQLite-safe)
    @app.cli.command("seed-currencies")
    def seed_currencies():
        sql_create = """
        CREATE TABLE IF NOT EXISTS ref_country_currency (
        alpha2     TEXT PRIMARY KEY,
        currency   TEXT NOT NULL,
        updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        """
        sql_seed = """
        INSERT INTO ref_country_currency (alpha2, currency) VALUES
        ('ZA','ZAR'),('US','USD'),('GB','GBP'),('IN','INR'),('IE','EUR')
        ON CONFLICT(alpha2) DO UPDATE SET currency = excluded.currency;
        """
        from sqlalchemy import text
        db.session.execute(text(sql_create))
        db.session.execute(text(sql_seed))
        db.session.commit()
        print("ref_country_currency: created/seeded")

    @app.route("/healthz")
    def healthz():
        return "ok", 200
    
    @app.cli.command("seed-all-currencies")
    def seed_all_currencies():
        # Lazy import so app can start even if Babel isn't installed
        try:
            from babel.numbers import get_territory_currency
        except Exception as e:
            print("Babel is required for this command. Install with: pip install Babel")
            raise

        # Ensure table
        db.session.execute(text("""
        CREATE TABLE IF NOT EXISTS ref_country_currency (
            alpha2     TEXT PRIMARY KEY,
            currency   TEXT NOT NULL,
            updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        """))

        # Gather ISO alpha-2 from your utils list
        try:
            from app.utils.country_list import _name_code_iter, COUNTRIES
        except ImportError:
            from utils.country_list import _name_code_iter, COUNTRIES

        from datetime import date
        today = date.today()
        seen = set()
        codes = []
        for nm, cd in _name_code_iter(COUNTRIES):
            cd = (cd or "").strip().upper()
            if len(cd) == 2 and cd.isalpha() and cd not in seen:
                seen.add(cd); codes.append(cd)

        overrides = {"AQ": "USD", "XK": "EUR"}  # edge cases
        inserted = 0; missing = []

        for code in codes:
            ccy = overrides.get(code)
            if not ccy:
                try:
                    ccy = get_territory_currency(code, date=today)
                except Exception:
                    ccy = None

            if not ccy:
                missing.append(code); continue

            db.session.execute(
                text("""
                INSERT INTO ref_country_currency (alpha2, currency)
                VALUES (:a, :c)
                ON CONFLICT(alpha2)
                DO UPDATE SET currency = excluded.currency,
                                updated_at = CURRENT_TIMESTAMP
                """),
                {"a": code, "c": ccy}
            )
            inserted += 1

        db.session.commit()
        print(f"ref_country_currency: upserted {inserted} rows.")
        if missing:
            print("No currency found for:", ", ".join(sorted(missing)))

    @app.cli.command("fix-fx-schema")
    def fix_fx_schema():
        from sqlalchemy import text
        db.session.execute(text("""
            ALTER TABLE ref_country_currency
            ADD COLUMN IF NOT EXISTS fx_to_zar NUMERIC
        """))
        db.session.commit()
        print("OK: fx_to_zar column ensured on ref_country_currency")

    @app.cli.command("seed-country-prices")
    def seed_country_prices():
        import click
        raise click.ClickException("Destructive country-price seeding is retired. Use Global Pricing Engine draft review and explicit Admin publication.")

    @app.before_request
    def _trace_in():
        g.reqid = str(uuid.uuid4())[:8]
        try:
            user_id = getattr(request, "user_id", None)
        except Exception:
            user_id = None
        app.logger.info(
            "[%s] → %s %s ep=%s args=%s form=%s user_id=%s",
            g.reqid, request.method, request.path, request.endpoint,
            redacted_fields(request.args), redacted_fields(request.form), user_id
        )

    @app.after_request
    def _trace_out(resp):
        rid = getattr(g, "reqid", "????")
        loc = resp.headers.get("Location", "")
        if loc:
            app.logger.info("[%s] ← %s redirect to %s", rid, resp.status, loc)
        else:
            app.logger.info("[%s] ← %s", rid, resp.status)
        try:
            ctype = (resp.mimetype or "").lower()
            is_authd = bool(getattr(current_user, "is_authenticated", False))
            is_sensitive_page = (
                request.endpoint in ("public_bp.welcome", "auth_bp.logout", "bridge_bp.bridge")
                or request.path.startswith("/admin")
            )
            if (is_authd or is_sensitive_page) and (
                ctype in ("text/html", "application/json")
                or request.endpoint == "auth_bp.logout"
            ):
                resp.headers["Cache-Control"] = "private, no-store, no-cache, must-revalidate, max-age=0"
                resp.headers["Pragma"] = "no-cache"
                resp.headers["Expires"] = "0"
                resp.vary.add("Cookie")
        except Exception:
            pass
        try:
            from app.admin.security_audit import record_security_audit_after_request
            record_security_audit_after_request(resp)
        except Exception:
            pass
        return resp

    @app.before_request
    def _log_visit():
        # skip noise and admin static
        if request.endpoint in ("static",):
            return
        try:
            ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "").split(",")[0].strip()
            ip_hash = sha256(ip.encode("utf-8")).hexdigest()[:16] if ip else ""
            ua = (request.user_agent.string or "")[:250]
            uid = getattr(current_user, "id", None)
            path = (request.url_rule.rule if request.blueprint == 'franchisee_bp' and request.url_rule else request.path or "")[:250]
            db.session.add(VisitLog(path=path, user_id=uid, ip_hash=ip_hash, ua=ua))
            db.session.commit()
        except Exception:
            db.session.rollback()
       
    def _flag_welcome_redirect(resp):
        # Keep this merged with the other after_request if you prefer; I’m separating for clarity.
        loc = resp.headers.get("Location")
        if resp.status_code in (301,302,303,307,308) and loc and "/welcome" in loc:
            app.logger.warning("[%s] ⚠ redirect to /welcome detected (auth/role guard?)", getattr(g, "reqid", "????"))
        return resp

    if os.getenv("MAINTENANCE_MODE") == "1":
        @app.before_request
        def show_maintenance():
            return render_template_string("""
            <html style="text-align:center;padding-top:20vh;font-family:sans-serif">
            <h1>We'll be right back</h1>
            <p>Archoney Institute of Technology is undergoing scheduled maintenance.</p>
            </html>
            """), 503

    # 5) Blueprints
    from app.public.routes import public_bp
    from app.auth.routes import auth_bp
    from app.subject_reading.routes import reading_bp
    from app.subject_home.routes import home_bp
    from app.subject_loss.routes import loss_bp
    from app.program_billing.routes import billing_bp
    from app.admin import admin_bp
    from app.payments.paystack import paystack_bp
    from app.program_budget import budget_bp
    from app.payments import payment_bp
    
    from app.subscription import subscription_bp
    from app.quote import quote_bp
    from app.bridge.routes import bridge_bp
    from app.modes.routes import modes_bp
    from app.ops import ops_bp
    from app.program import program_bp
    from app.reports.routes import reports_bp
    from app.pdf.routes import pdf_bp
    from app.program_culturalfire.routes import cultural_bp
    from app.program_healthcore.routes import healthcore_bp
    from app.program_mechanic import mechanic_bp
    from app.program_adv_math.routes import adv_math_bp
    from app.program_practice_crm.routes import practice_crm_bp
    from app.program_hds.routes import hds_bp
    from app.program_debtors.routes import debtors_bp

    from app.program_cptd.routes import cptd_bp
    
    #app.logger.warning("registered checkout_bp at /checkout")

    #app.register_blueprint(checkout_bp)
    app.register_blueprint(cptd_bp)
    app.register_blueprint(public_bp)
    from app.program_retire import retire_bp
    app.register_blueprint(retire_bp)

    from app.program_uip import uip_bp
    app.register_blueprint(uip_bp)
    app.register_blueprint(auth_bp)
    app.register_blueprint(reading_bp)
    app.register_blueprint(home_bp)
    app.register_blueprint(loss_bp)
    app.register_blueprint(billing_bp)
    app.register_blueprint(admin_bp)
    from app.franchisees import franchisee_bp
    app.register_blueprint(franchisee_bp)
    app.register_blueprint(paystack_bp, url_prefix="/payments/paystack")
    app.register_blueprint(budget_bp)
    app.register_blueprint(payment_bp)
    app.register_blueprint(subscription_bp)
    app.register_blueprint(quote_bp)
    app.register_blueprint(bridge_bp)
    app.register_blueprint(modes_bp)
    app.register_blueprint(ops_bp)
    app.register_blueprint(program_bp)
    app.register_blueprint(reports_bp)
    app.register_blueprint(pdf_bp)
    app.register_blueprint(cultural_bp)
    app.register_blueprint(healthcore_bp)
    app.register_blueprint(mechanic_bp)
    app.register_blueprint(adv_math_bp)
    app.register_blueprint(practice_crm_bp, url_prefix="/practice-crm")
    app.register_blueprint(hds_bp, url_prefix="/hds")
    app.register_blueprint(debtors_bp, url_prefix="/debtors")
    from app.program_thunee import thunee_bp
    app.register_blueprint(thunee_bp)
    
    from app.program_sace import sace_bp
    app.register_blueprint(sace_bp)
    from app.program_sace_home import home_sace_bp
    app.register_blueprint(home_sace_bp)

    #csrf.exempt(checkout_bp)  # keeps webhook/start happy
    # Exempt the Paystack webhook route
    csrf.exempt(paystack_bp)

    # Log admin routes only in debug
    # if app.debug:
    #     with app.app_context():
    #         for r in app.url_map.iter_rules():
    #             if r.endpoint.startswith("admin_bp."):
    #                 print("ADMIN ROUTE:", r.endpoint, "->", r.rule)

    # app/filters.py
    def _to_number_0_100(value):
        # Accepts 75, "75", "75%", None -> returns 0..100
        try:
            s = str(value).strip()
            if s.endswith("%"):
                s = s[:-1]
            n = float(s)
        except Exception:
            n = 0.0
        if n < 0:
            n = 0.0
        if n > 100:
            n = 100.0
        return int(n)

    def pct_width(value) -> str:
        """Return a valid CSS width with %, always safe."""
        return f"{_to_number_0_100(value)}%"

    def pct_num(value) -> int:
        """Return an int 0..100 (for aria attrs, labels, etc.)."""
        return _to_number_0_100(value)

    # 7) Create tables + helper view
    with app.app_context():
        if not operator_mode:
            # Auto-sync bridge visibility for production (one-time fix)
            try:
                from app.models.auth import AuthSubject

                # Deactivate obsolete HOME sub-subjects (deletion fails due to enrollment FKs)
                obsolete_slugs = ['home2', 'home_premium', 'home_section3']
                AuthSubject.query.filter(AuthSubject.slug.in_(obsolete_slugs)).update({"is_active": 0}, synchronize_session=False)

                subjects_to_hide = ['sms', 'cfi_judge', 'admin', 'admin_general', 'spv', 'debtors']
                AuthSubject.query.filter(AuthSubject.slug.in_(subjects_to_hide)).update({"is_hidden_on_bridge": True}, synchronize_session=False)
                AuthSubject.query.filter(AuthSubject.slug.in_(['admin', 'admin_general'])).update({"program_type": "admin"}, synchronize_session=False)
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                app.logger.error(f"Auto-sync failed: {e}")

        # Setup globals
        app.jinja_env.globals['current_year'] = datetime.now().year


        print("STATIC FOLDER:", app.static_folder)
        print("STATIC URL:", app.static_url_path)
        print("ROOT PATH:", app.root_path)        

        # Create Postgres-safe view (no missing columns)
        # ensure core subjects exist in auth_subject (SQLite + Postgres)
        # ensure_core_subjects()

        # Create Postgres-safe view (no missing columns)
        if not operator_mode:
            engine_name = db.engine.name  # 'sqlite', 'postgresql', etc.

            if engine_name == "postgresql":
                sql = """
                    CREATE OR REPLACE VIEW approved_admins AS
                    SELECT
                        email,
                        ''::text   AS subject,
                        1::integer AS active
                    FROM auth_approved_admin;
                """
            elif engine_name == "sqlite":
                sql = """
                    CREATE VIEW IF NOT EXISTS approved_admins AS
                    SELECT
                        email,
                        '' AS subject,
                        1  AS active
                    FROM auth_approved_admin;
                """
            else:
                sql = """
                    CREATE VIEW approved_admins AS
                    SELECT
                        email,
                        '' AS subject,
                        1  AS active
                    FROM auth_approved_admin;
                """

            db.session.execute(sa_text(sql))
            db.session.commit()

    @app.route("/__routes")
    def __routes():
        from flask import abort
        from app.admin.user_activity_notifications import is_authorised_platform_admin
        if not is_authorised_platform_admin():
            abort(403)
        return "<br>".join(sorted(f"{r.endpoint} → {r.rule}" for r in app.url_map.iter_rules()))

    @app.route("/__blueprints")
    def __blueprints():
        from flask import abort
        from app.admin.user_activity_notifications import is_authorised_platform_admin
        if not is_authorised_platform_admin():
            abort(403)
        return "<br>".join(sorted(f"{name} → {bp.import_name}" for name, bp in app.blueprints.items()))


        # Optional: only run if explicitly enabled
        #if os.getenv("LOSS_IMPORT_ON_BOOT", "0") == "1":
            #scoring_import.maybe_import_on_boot()
    #app.logger.warning("Jinja autoescape reset to select_autoescape(['html','htm','xml']).")
    #app.logger.warning("registered payfast_bp at /payments")    
    #app.logger.info(f"[DB] Using {db.engine.url}")
    # --- temporary diagnostics (keep while debugging) ---
    # try:
    #     for p in app.jinja_loader.searchpath:  # type: ignore[attr-defined]
    #         app.logger.info(f"[JINJA] searchpath: {p}")
    # except Exception:
    #     pass
    # ----------------------------------------------------
        from app.admin.seed_cli import init_app as init_seed_cli
        init_seed_cli(app)
    # ---- seed/repair default admin (dev-safe) ----
           # seed default admin (optional)

        email = (DEFAULT_LOGIN_EMAIL or "").strip().lower()
        if email:
            u = User.query.filter_by(email=email).first()
            if not u:
                u = User(name="Admin", email=email, country="South Africa", role="admin")
                u.set_password(getenv("DEFAULT_LOGIN_PASSWORD", "123"))
                db.session.add(u)
                db.session.commit()

    from app.jobs.budgetcash_daily import run_budgetcash_daily_jobs
    from app.jobs.debtors_jobs import run_debtors_billing_job

    @app.cli.command("budgetcash-daily")
    def budgetcash_daily():
        """Run BudgetCash daily jobs (purge/reminders)."""
        run_budgetcash_daily_jobs()
        click.echo("OK: budgetcash-daily done")
        
    @app.cli.command("run-debtors-billing")
    def debtors_billing():
        """Run automated monthly billing for all active debtors."""
        run_debtors_billing_job()
        click.echo("OK: debtors billing sweep complete")

    @app.cli.command("run-pm-subscriptions")
    @click.option("--dry-run", is_flag=True, default=False, help="Preview due PM renewals without performing financial mutations.")
    def pm_subscriptions_sweep(dry_run):
        """Run idempotent daily Property Management monthly subscription renewal sweep."""
        from app.program_subscriptions import run_pm_monthly_subscription_sweep
        summary = run_pm_monthly_subscription_sweep(trigger="cli", dry_run=bool(dry_run))
        click.echo(f"OK: pm-subscriptions sweep {summary}")
        if int(summary.get("errors", 0)) > 0:
            raise SystemExit(1)

    @app.cli.command("run-programme-subscriptions")
    @click.option("--dry-run", is_flag=True, default=False, help="Preview due renewals across registered programmes without financial mutations.")
    @click.option("--programme", "programmes", multiple=True, help="Optional canonical programme slug(s) to run (defaults to all registered programmes).")
    def programme_subscriptions_sweep(dry_run, programmes):
        """Run idempotent daily monthly subscription renewal sweep across registered AIT programmes."""
        from app.program_subscriptions import run_all_programme_subscription_sweeps
        try:
            summary = run_all_programme_subscription_sweeps(
                program_slugs=list(programmes) if programmes else None,
                trigger="cli",
                dry_run=bool(dry_run),
            )
        except ValueError as exc:
            raise click.BadParameter(str(exc), param_hint="--programme")
        for slug, psum in (summary.get("programmes") or {}).items():
            click.echo(f"PROGRAMME[{slug}]: {psum}")
        click.echo(f"OK: run-programme-subscriptions {summary}")
        if int(summary.get("errors", 0)) > 0:
            raise SystemExit(1)
                        
    return app

def register_cli(app):
    @app.cli.command("user-create")
    @click.argument("email")
    @click.argument("password")
    @click.option("--name", default="Admin")
    @click.option("--role", default="admin")
    def user_create(email, password, name, role):
        """Create a user with the given credentials."""
        from app.models.auth import User
        email = email.strip().lower()
        if User.query.filter_by(email=email).first():
            click.echo(f"User already exists: {email}")
            return
        u = User(name=name, email=email, role=role)
        u.set_password(password)
        db.session.add(u)
        db.session.commit()
        click.echo(f"Created user: {email}")


# --- ADD THIS BLOCK BELOW ---
    @app.cli.command("mail-test")
    @click.option("--to", "to_addr", default=None, help="Override recipient email. Defaults to MAIL_USERNAME.")
    def mail_test(to_addr):
        """Send a quick test email using current SMTP settings."""
        # mail is the shared instance from app.extensions, already init_app(app)'d in create_app
        with app.app_context():
            to = (to_addr or app.config.get("MAIL_USERNAME") or "").strip()
            if not to:
                click.echo("No recipient found. Use --to or set MAIL_USERNAME in .env.", err=True)
                return
            msg = Message(
                subject="AIT mail test",
                recipients=[to],
                body="If you received this, your SMTP settings are working.",
            )
            mail.send(msg)
            click.echo(f"Sent test email to {to}")

# Keep this helper separate; name avoids shadowing seed_cli.register_cli

def send_mail(to, subject, html):
    msg = Message(subject=subject, recipients=[to])
    msg.html = html
    mail.send(msg)

def send_result_email_via_mail(to_email, pdf_bytes, filename, subject, body):
    msg = Message(subject=subject, recipients=[to_email], body=body)
    msg.attach(filename, "application/pdf", pdf_bytes)
    mail.send(msg)

def _send_pdf_email_via_mail(to_email, pdf_bytes, filename, subject, body):
    msg = Message(subject=subject, recipients=[to_email])
    msg.body = body
    msg.attach(filename, "application/pdf", pdf_bytes)
    mail.send(msg)



