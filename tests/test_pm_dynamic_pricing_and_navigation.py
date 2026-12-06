"""Focused verification for PM Dynamic Pricing & Navigation Simplification.

Exercises against guarded pg_temp tables on verified local PostgreSQL (ait_local_db):
- Strictly dynamic tariff retrieval from central Admin Token Tariffs (universal_token_tariff / universal_signup_bonus)
- Full navigation flow: About PM -> Pricing & Wallet -> Register -> Bridge -> PM Dashboard
- Direct Bridge -> six-tile PM Dashboard entry (zero intermediate checkpoint/checkout/pricing pages)
- New user access to Property & Owner and Wallet & Tokens without a property
- Existing user property selection, switching, and isolation on PM Dashboard
- Removal of redundant Pricing Classification block & View Wallet & Pricing Breakdown link from PM Dashboard
- Wallet & Tokens tile accessibility and deliberate checkout only
- Preservation of other programme navigation (BudgetCash)
"""
import os
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from dotenv import dotenv_values
from flask import Flask, g, url_for
from flask_login import LoginManager
from lxml import html as lxml_html
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool

ROOT = Path(__file__).resolve().parents[1]


class PMDynamicPricingAndNavigationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raw = os.environ.get("PM_LEASE_TEST_DATABASE_URL") or dotenv_values(ROOT / ".env").get("DATABASE_URL", "")
        if not raw:
            raise unittest.SkipTest("Verified local PostgreSQL configuration required")
        target = make_url(raw.replace("postgres://", "postgresql://", 1))
        if target.database != "ait_local_db" or target.host not in ("localhost", "127.0.0.1", "::1"):
            raise RuntimeError(f"Refusing to run against non-local database: {target.host}/{target.database}")
        cls.db_url = raw.replace("postgres://", "postgresql://", 1)

    def setUp(self):
        from app.extensions import csrf, db
        from app.auth.routes import auth_bp
        from app.bridge.routes import bridge_bp
        from app.modes.routes import modes_bp
        from app.payments.routes import payment_bp
        from app.program_billing.routes import billing_bp
        from app.models.auth import User

        self.app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "static"),
        )
        self.app.config.update(
            SECRET_KEY="pm-dynamic-pricing-nav-test-secret",
            TESTING=True,
            WTF_CSRF_ENABLED=False,
            SQLALCHEMY_DATABASE_URI=self.db_url,
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
            SQLALCHEMY_ENGINE_OPTIONS={
                "poolclass": StaticPool,
                "connect_args": {"connect_timeout": 5},
            },
        )

        @self.app.route("/", endpoint="public_bp.welcome")
        def _welcome():
            return "welcome"

        @self.app.route("/budget/dashboard", endpoint="budget_bp.dashboard")
        def _budget_dashboard():
            return "budget-dashboard"

        self.app.url_build_error_handlers.append(lambda err, ep, vals: f"/stub/{ep}")

        @self.app.context_processor
        def _inject_template_helpers():
            return {
                "csrf_token": lambda: "test-csrf-token",
                "has_endpoint": lambda ep: ep in self.app.view_functions,
                "active_mode": None,
                "now": lambda: datetime.now(timezone.utc),
            }

        db.init_app(self.app)
        csrf.init_app(self.app)
        login_manager = LoginManager()
        login_manager.init_app(self.app)
        login_manager.login_view = "auth_bp.login"

        @login_manager.user_loader
        def _load_user(uid):
            return db.session.get(User, int(uid))

        self.app.register_blueprint(auth_bp)
        self.app.register_blueprint(billing_bp)
        self.app.register_blueprint(payment_bp)
        self.app.register_blueprint(bridge_bp)
        self.app.register_blueprint(modes_bp)

        self.ctx = self.app.app_context()
        self.ctx.push()
        self.addCleanup(db.engine.dispose)
        self.addCleanup(self.ctx.pop)

        tables_to_clone = [
            "user",
            "auth_approved_admin",
            "auth_subject",
            "auth_subject_admin",
            "user_enrollment",
            "ref_country_currency",
            "subject_country_price",
            "universal_token_tariff",
            "universal_signup_bonus",
            "ait_token_wallet",
            "ait_token_transaction",
            "bil_platform_settings",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
            "crm_practice_user",
        ]
        for tbl in tables_to_clone:
            exists = db.session.execute(
                text("SELECT to_regclass(:t)"), {"t": f'public."{tbl}"'}
            ).scalar()
            if not exists:
                continue
            db.session.execute(text(f'CREATE TEMP TABLE "{tbl}" (LIKE public."{tbl}" INCLUDING DEFAULTS)'))
            has_id = db.session.execute(
                text("""
                    SELECT data_type FROM information_schema.columns
                     WHERE table_schema = 'public' AND table_name = :t AND column_name = 'id'
                """),
                {"t": tbl},
            ).scalar()
            if has_id in ("integer", "bigint", "smallint"):
                seq = f"tmp_{tbl}_id_seq"
                db.session.execute(text(f'CREATE TEMP SEQUENCE "{seq}"'))
                db.session.execute(
                    text(f'''ALTER TABLE pg_temp."{tbl}" ALTER COLUMN id SET DEFAULT nextval('pg_temp."{seq}"')''')
                )
                db.session.execute(text(f'ALTER TABLE pg_temp."{tbl}" ADD PRIMARY KEY (id)'))
            if tbl == "user_enrollment":
                db.session.execute(text('ALTER TABLE pg_temp."user_enrollment" ADD UNIQUE (user_id, subject_id)'))
            if tbl == "universal_token_tariff":
                db.session.execute(
                    text('ALTER TABLE pg_temp."universal_token_tariff" ADD UNIQUE (program_slug, action_name)')
                )
            if tbl == "universal_signup_bonus":
                db.session.execute(text('ALTER TABLE pg_temp."universal_signup_bonus" ADD UNIQUE (program_slug)'))

        db.session.execute(text("SET search_path TO pg_temp;"))
        db.session.execute(text("""
            INSERT INTO pg_temp.auth_subject
            SELECT * FROM public.auth_subject WHERE lower(slug) IN ('billing', 'budget');

            INSERT INTO pg_temp.ref_country_currency
            SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA');

            INSERT INTO pg_temp.subject_country_price
            SELECT p.* FROM public.subject_country_price p
            JOIN public.auth_subject s ON s.id = p.subject_id
            WHERE lower(s.slug) = 'budget' AND upper(p.country_code) = 'ZA';

            INSERT INTO pg_temp.universal_signup_bonus (program_slug, bonus_tokens)
            VALUES ('billing', 50), ('budget', 50);
        """))
        from app.program_pricing import ensure_programme_tier_tariffs
        ensure_programme_tier_tariffs("billing", session=db.session)
        db.session.commit()

    def test_1_dynamic_central_tariffs_propagate_to_pricing_registration_commercial_and_wallet(self):
        from app.extensions import db
        from app.program_billing.pm_pricing import classify_manager_portfolio

        # Confirm template has no hardcoded R50/R75 fallback dict
        price_tpl = (ROOT / "templates/program_billing/price.html").read_text(encoding="utf-8")
        self.assertNotIn("'R50'", price_tpl)
        self.assertNotIn("'R75'", price_tpl)

        # Temporarily adjust central Admin Token Tariffs in pg_temp ONLY (production untouched)
        db.session.execute(text("""
            UPDATE universal_token_tariff SET base_token_cost = 65
             WHERE program_slug = 'billing' AND action_name = 'pm_basic_monthly_tokens';
            UPDATE universal_token_tariff SET base_token_cost = 95
             WHERE program_slug = 'billing' AND action_name = 'pm_comprehensive_monthly_tokens';
            UPDATE universal_token_tariff SET base_token_cost = 80
             WHERE program_slug = 'billing' AND action_name = 'pm_basic_complimentary_tokens';
            UPDATE universal_token_tariff SET base_token_cost = 40
             WHERE program_slug = 'billing' AND action_name = 'pm_commercial_additional_rate_pct';
            UPDATE universal_token_tariff SET base_token_cost = 60
             WHERE program_slug = 'billing' AND action_name = 'pm_minimum_topup_tokens';
            UPDATE universal_signup_bonus SET bonus_tokens = 80
             WHERE program_slug = 'billing';
        """))
        db.session.commit()

        # 1) Public Pricing page reflects adjusted central tariffs immediately
        client = self.app.test_client()
        price_res = client.get("/billing/price")
        self.assertEqual(price_res.status_code, 200)
        price_text = " ".join(lxml_html.fromstring(price_res.get_data(as_text=True)).text_content().split())
        self.assertIn("FREE REGISTRATION — 80 complimentary tokens", price_text)
        self.assertIn("R65/month", price_text)
        self.assertIn("R95/month", price_text)
        self.assertNotIn("R50/month", price_text)
        self.assertNotIn("R75/month", price_text)
        self.assertNotIn("50 complimentary tokens", price_text)

        # 2) Registration grants updated 80 complimentary tokens once-off
        reg_post = client.post(
            "/register",
            data={
                "subject": "billing",
                "role": "user",
                "next": "/billing/dashboard",
                "country_code": "ZA",
                "municipality": "ethekwini",
                "full_name": "Dynamic Tariff Manager",
                "email": "dynamic.mgr@example.com",
                "password": "ValidPass123!",
            },
            follow_redirects=False,
        )
        self.assertEqual(reg_post.status_code, 302)
        dec_res = client.get(reg_post.location, follow_redirects=False)
        self.assertEqual(dec_res.status_code, 302)

        uid = db.session.execute(
            text('SELECT id FROM "user" WHERE lower(email) = :e'),
            {"e": "dynamic.mgr@example.com"},
        ).scalar()
        bal = db.session.execute(
            text("SELECT balance FROM ait_token_wallet WHERE user_id = :u"),
            {"u": uid},
        ).scalar()
        self.assertEqual(bal, 80)

        # 3) Multi-client standard tariff calculation uses adjusted 65 / 95 (ordinary user pays 100% combined)
        p1 = db.session.execute(
            text("INSERT INTO bil_property (name, manager_id, is_archived, onboarding_status) VALUES ('Client One', :u, false, 'completed') RETURNING id"),
            {"u": uid},
        ).scalar()
        p2 = db.session.execute(
            text("INSERT INTO bil_property (name, manager_id, is_archived, onboarding_status) VALUES ('Client Two', :u, false, 'completed') RETURNING id"),
            {"u": uid},
        ).scalar()
        o1 = db.session.execute(
            text("INSERT INTO bil_owner_identity (identity_type, display_name, identity_number, created_by) VALUES ('sa_id', 'Owner One', 'DYN-1', :u) RETURNING id"),
            {"u": uid},
        ).scalar()
        o2 = db.session.execute(
            text("INSERT INTO bil_owner_identity (identity_type, display_name, identity_number, created_by) VALUES ('sa_id', 'Owner Two', 'DYN-2', :u) RETURNING id"),
            {"u": uid},
        ).scalar()
        db.session.execute(
            text("""
                INSERT INTO bil_property_ownership (property_id, owner_id, owner_name_snapshot, owner_type_snapshot, created_by, ownership_percentage)
                VALUES (:p1, :o1, 'Owner One', 'individual', :u, 100), (:p2, :o2, 'Owner Two', 'individual', :u, 100)
            """),
            {"p1": p1, "o1": o1, "p2": p2, "o2": o2, "u": uid},
        )
        db.session.execute(
            text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p2, 'M-999', 'Water', 'active')"),
            {"p2": p2},
        )
        db.session.commit()

        # Client 1 (Basic = 65.00) + Client 2 (Comprehensive = 95.00) = 160.00 standard combined tariff
        summary = classify_manager_portfolio(uid, session=db.session, currency_code="ZAR")
        self.assertEqual(summary["classification"], "standard_multi_client")
        self.assertEqual(summary["monthly_tariff"], Decimal("160.00"))
        self.assertEqual(summary["monthly_tariff_local"], "R160")
        self.assertEqual(summary["retained_total"], Decimal("0.00"))

        # 4) Global Token Wallet uses dynamic minimum top-up (60 tokens / R60) and dynamic tier amounts
        with self.app.test_request_context():
            wallet_url = url_for("payment_bp.wallet_topup", subject_slug="billing")
        w_res = client.get(wallet_url)
        self.assertEqual(w_res.status_code, 200)
        w_html = w_res.get_data(as_text=True)
        self.assertIn("60 tokens", w_html)
        self.assertIn("R60 <span", w_html)
        self.assertIn("160 tokens", w_html)

        # 5) Verify universal_signup_bonus fallback when pm_basic_complimentary_tokens row is absent
        db.session.execute(
            text("DELETE FROM universal_token_tariff WHERE program_slug = 'billing' AND action_name = 'pm_basic_complimentary_tokens'")
        )
        db.session.execute(
            text("UPDATE universal_signup_bonus SET bonus_tokens = 90 WHERE program_slug = 'billing'")
        )
        db.session.commit()
        from app.program_pricing import load_programme_tier_config
        cfg = load_programme_tier_config("billing", session=db.session)
        self.assertEqual(cfg.basic_complimentary_tokens, 90)

    def test_2_end_to_end_navigation_about_price_register_bridge_pm_dashboard_new_and_existing_users(self):
        from app.extensions import db

        g.pop("_login_user", None)
        client = self.app.test_client()

        # 1) About PM -> Pricing & Wallet -> Register
        about_res = client.get("/billing/about")
        self.assertEqual(about_res.status_code, 200)
        self.assertIn('href="/billing/price"', about_res.get_data(as_text=True))

        price_res = client.get("/billing/price?municipality=ethekwini")
        self.assertEqual(price_res.status_code, 200)
        self.assertIn("/register", price_res.get_data(as_text=True))

        # 2) Free registration redirects directly to Bridge (NO checkout or Token Wallet redirect)
        reg_post = client.post(
            "/register",
            data={
                "subject": "billing",
                "role": "user",
                "next": "/billing/dashboard",
                "country_code": "ZA",
                "municipality": "ethekwini",
                "full_name": "Fresh PM User",
                "email": "fresh.pm@example.com",
                "password": "ValidPass123!",
            },
            follow_redirects=False,
        )
        self.assertEqual(reg_post.status_code, 302)
        dec_res = client.get(reg_post.location, follow_redirects=False)
        self.assertEqual(dec_res.status_code, 302)
        self.assertNotIn("paystack", dec_res.location.lower())
        self.assertNotIn("checkout", dec_res.location.lower())
        self.assertNotIn("wallet", dec_res.location.lower())

        # Follow /dashboard -> /bridge
        with patch("app.sace_activity.resolve_response", return_value=None):
            bridge_res = client.get(dec_res.location, follow_redirects=True)
        self.assertEqual(bridge_res.status_code, 200)
        bridge_html = bridge_res.get_data(as_text=True)
        # Bridge tile opens PM Dashboard directly (/billing/dashboard), NOT /checkpoint
        self.assertIn('href="/billing/dashboard"', bridge_html)
        self.assertNotIn("/checkpoint?subject_slug=billing", bridge_html)

        # Legacy /checkpoint?subject_slug=billing also redirects directly to /billing/dashboard
        cp_res = client.get("/checkpoint?subject_slug=billing", follow_redirects=False)
        self.assertEqual(cp_res.status_code, 302)
        self.assertTrue(cp_res.location.endswith("/billing/dashboard"))

        # 3) New user with 0 properties lands directly on the six-tile PM Dashboard
        dash_res = client.get("/billing/dashboard")
        self.assertEqual(dash_res.status_code, 200)
        dash_html = dash_res.get_data(as_text=True)
        dash_doc = lxml_html.fromstring(dash_html)
        dash_text = " ".join(dash_doc.text_content().split())

        for tile_title in ("Property & Owner", "Lease Hub", "Utilities Hub", "Ledger Hub", "Output", "Wallet & Tokens"):
            self.assertIn(tile_title, dash_text)

        # Redundant Pricing Classification block & View Wallet & Pricing Breakdown link are removed
        self.assertEqual(len(dash_doc.xpath("//*[@id='pm-pricing-summary']")), 0)
        self.assertNotIn("Pricing Classification", dash_text)
        self.assertNotIn("View Wallet & Pricing Breakdown", dash_text)

        # Back button to Bridge preserved
        self.assertIn('href="/bridge"', dash_html)

        # New user can directly click Property & Owner and Wallet & Tokens without a property
        po_links = dash_doc.xpath("//nav[@id='pm-hub-tiles']//a[contains(., 'Property & Owner')]/@href")
        self.assertEqual(po_links, ["/billing/property-owner"])
        wallet_links = dash_doc.xpath("//nav[@id='pm-hub-tiles']//a[contains(., 'Wallet & Tokens')]/@href")
        self.assertEqual(len(wallet_links), 1)
        self.assertIn("/wallet/topup/billing", wallet_links[0])

        # Wallet & Tokens tile opens cleanly without redirecting to checkout
        wallet_res = client.get(wallet_links[0], follow_redirects=False)
        self.assertEqual(wallet_res.status_code, 200)
        self.assertIn("Your Token Wallet", wallet_res.get_data(as_text=True))

        # 4) New user creates first property via Property & Owner
        po_res = client.get("/billing/property-owner")
        self.assertEqual(po_res.status_code, 200)
        create_res = client.post(
            "/billing/property-owner",
            data={"property_name": "Dale Court"},
            follow_redirects=False,
        )
        self.assertEqual(create_res.status_code, 302)

        # Also create a second property for another manager to verify strict property isolation
        other_uid = db.session.execute(
            text("""INSERT INTO "user" (email, name, password_hash, is_active) VALUES ('other.owner@example.com', 'Other', 'hash', 1) RETURNING id""")
        ).scalar()
        other_pid = db.session.execute(
            text("INSERT INTO bil_property (name, manager_id, is_archived, onboarding_status) VALUES ('Secret Villa', :u, false, 'completed') RETURNING id"),
            {"u": other_uid},
        ).scalar()
        db.session.commit()

        # 5) Existing user sees selected property & all 6 clickable tiles on PM Dashboard
        dash_selected = client.get("/billing/dashboard")
        self.assertEqual(dash_selected.status_code, 200)
        sel_doc = lxml_html.fromstring(dash_selected.get_data(as_text=True))
        self.assertEqual(sel_doc.xpath("string(//*[@id='pm-selected-property-name'])").strip(), "Dale Court")
        self.assertEqual(len(sel_doc.xpath("//nav[@id='pm-hub-tiles']/a")), 6)
        self.assertEqual(len(sel_doc.xpath("//*[@id='pm-pricing-summary']")), 0)

        # Clicking Change Property shows inline selector on the six-tile dashboard (no separate gate screen)
        change_res = client.get("/billing/dashboard?change_property=1")
        self.assertEqual(change_res.status_code, 200)
        change_doc = lxml_html.fromstring(change_res.get_data(as_text=True))
        self.assertEqual(len(change_doc.xpath("//*[@id='pm-property-select']")), 1)
        self.assertEqual(len(change_doc.xpath("//*[@id='pm-hub-tiles']")), 1)
        self.assertIn("Dale Court", change_res.get_data(as_text=True))
        self.assertNotIn("Secret Villa", change_res.get_data(as_text=True))

        # Property isolation: cannot open another manager's property
        iso_res = client.get(f"/billing/dashboard?property_id={other_pid}")
        self.assertEqual(iso_res.status_code, 404)

    def test_3_other_programme_navigation_preserved(self):
        from app.extensions import db

        g.pop("_login_user", None)
        client = self.app.test_client()

        # Register a BudgetCash user and verify Bridge navigation remains untouched
        reg_post = client.post(
            "/register",
            data={
                "subject": "budget",
                "role": "user",
                "next": "/budget/dashboard",
                "full_name": "Budget User",
                "email": "budget.nav@example.com",
                "password": "ValidPass123!",
            },
            follow_redirects=False,
        )
        self.assertEqual(reg_post.status_code, 302)
        dec_res = client.get(reg_post.location, follow_redirects=False)
        self.assertEqual(dec_res.status_code, 302)
        self.assertIn("/budget/dashboard", dec_res.location)

        with patch("app.sace_activity.resolve_response", return_value=None):
            bridge_res = client.get("/bridge")
        self.assertEqual(bridge_res.status_code, 200)
        bridge_html = bridge_res.get_data(as_text=True)
        self.assertIn("Open BudgetCash", bridge_html)
        self.assertIn('href="/budget/dashboard"', bridge_html)


if __name__ == "__main__":
    unittest.main()
