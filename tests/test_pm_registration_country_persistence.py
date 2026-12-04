"""Focused end-to-end verification for PM registration country persistence.

Exercises the real HTTP flow against guarded pg_temp tables on verified local PostgreSQL
(zero mutations to permanent tables, zero production user changes):
  Public Pricing (/billing/price)
    -> Registration (GET/POST /register)
    -> User Creation & Enrollment (/register/decision)
    -> Bridge (/bridge)
    -> Fresh subsequent session (/login)
    -> PM Dashboard (/billing/dashboard)
    -> Global Token Wallet (/wallet/topup/billing)
"""
import os
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from dotenv import dotenv_values
from flask import Flask, url_for
from flask_login import LoginManager
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool

ROOT = Path(__file__).resolve().parents[1]


class PMRegistrationCountryPersistenceTests(unittest.TestCase):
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
            SECRET_KEY="pm-country-persistence-test-secret",
            TESTING=True,
            WTF_CSRF_ENABLED=False,
            SQLALCHEMY_DATABASE_URI=self.db_url,
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
            SQLALCHEMY_ENGINE_OPTIONS={
                "poolclass": StaticPool,
                "connect_args": {"connect_timeout": 5},
            },
        )
        # Provide stub routes referenced by shared base templates (layout.html / bridge / wallet)
        @self.app.route("/", endpoint="public_bp.welcome")
        def _welcome():
            return "welcome"

        @self.app.route("/debtors", endpoint="debtors_bp.dashboard")
        def _debtors_dash():
            return "debtors"

        @self.app.route("/crm", endpoint="practice_crm_bp.pipeline")
        def _crm():
            return "crm"

        @self.app.route("/mechanic", endpoint="mechanic_bp.mechanic_dashboard")
        def _mech():
            return "mech"

        @self.app.route("/cultural/wallet", endpoint="cultural_bp.wallet_dashboard")
        def _cf():
            return "cf"

        @self.app.route("/budget/wallet", endpoint="budget_bp.wallet_dashboard")
        def _budget():
            return "budget"

        @self.app.route("/paystack/start", endpoint="paystack_bp.paystack_start")
        def _paystack():
            return "paystack"

        @self.app.route("/logout-stub", endpoint="public_bp.privacy")
        def _privacy():
            return "privacy"

        # Allow shared navbar/footer links to unrelated blueprints to render cleanly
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
        # addCleanup runs LIFO: dispose engine AFTER app context pops and session closes.
        self.addCleanup(db.engine.dispose)
        self.addCleanup(self.ctx.pop)

        # Clone exact table structures from public into pg_temp with isolated pg_temp sequences.
        # Zero permanent tables or public sequences are created, altered, or mutated.
        tables_to_clone = [
            "user",
            "auth_approved_admin",
            "auth_subject",
            "user_enrollment",
            "ref_country_currency",
            "subject_country_price",
            "universal_token_tariff",
            "universal_signup_bonus",
            "ait_token_wallet",
            "ait_token_transaction",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
            "auth_subject_admin",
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
                db.session.execute(text(f'''ALTER TABLE pg_temp."{tbl}" ALTER COLUMN id SET DEFAULT nextval('pg_temp."{seq}"')'''))
                db.session.execute(text(f'ALTER TABLE pg_temp."{tbl}" ADD PRIMARY KEY (id)'))
            if tbl == "user_enrollment":
                db.session.execute(text('ALTER TABLE pg_temp."user_enrollment" ADD UNIQUE (user_id, subject_id)'))
            if tbl == "universal_token_tariff":
                db.session.execute(text('ALTER TABLE pg_temp."universal_token_tariff" ADD UNIQUE (program_slug, action_name)'))
            if tbl == "universal_signup_bonus":
                db.session.execute(text('ALTER TABLE pg_temp."universal_signup_bonus" ADD UNIQUE (program_slug)'))

        db.session.execute(text("""
            SET search_path TO pg_temp;
        """))

        # Seed billing subject + active countries in ref_country_currency ONLY (copied from public into pg_temp).
        # Deliberately keep subject_country_price EMPTY for billing to prove complete independence!
        db.session.execute(text("""
            INSERT INTO pg_temp.auth_subject
            SELECT * FROM public.auth_subject WHERE lower(slug) = 'billing';

            INSERT INTO pg_temp.ref_country_currency
            SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA', 'GB', 'IN');
        """))
        from app.program_pricing import ensure_programme_tier_tariffs
        ensure_programme_tier_tariffs("billing", session=db.session)
        db.session.commit()

    def _register_and_verify_country(
        self,
        *,
        country_code: str,
        expected_currency: str,
        expected_symbol: str,
        expected_min_topup_display: str,
        email: str,
        full_name: str,
        password: str = "ValidPass123!",
    ):
        from app.extensions import db

        client = self.app.test_client()

        # 1) Public Pricing page with selected country
        price_res = client.get(f"/billing/price?country={country_code}")
        self.assertEqual(price_res.status_code, 200)
        price_html = price_res.get_data(as_text=True)
        self.assertIn(f"country_code={country_code}", price_html)
        self.assertIn(expected_min_topup_display, price_html)

        # 2) Registration GET carrying country_code from Public Pricing
        reg_get = client.get(f"/register?subject=billing&next=/billing/dashboard&country_code={country_code}")
        self.assertEqual(reg_get.status_code, 200)
        reg_html = reg_get.get_data(as_text=True)
        self.assertIn(f'name="country_code" value="{country_code}"', reg_html)
        self.assertIn(expected_min_topup_display, reg_html)

        # 3) Validation retry preserves country_code (short password first)
        reg_bad = client.post(
            "/register",
            data={
                "subject": "billing",
                "role": "user",
                "next": "/billing/dashboard",
                "country_code": country_code,
                "full_name": full_name,
                "email": email,
                "password": "short",
            },
        )
        self.assertEqual(reg_bad.status_code, 200)
        self.assertIn(f'name="country_code" value="{country_code}"', reg_bad.get_data(as_text=True))

        # 4) Registration POST -> /register/decision -> User creation + Enrollment -> Bridge
        reg_post = client.post(
            "/register",
            data={
                "subject": "billing",
                "role": "user",
                "next": "/billing/dashboard",
                "country_code": country_code,
                "full_name": full_name,
                "email": email,
                "password": password,
            },
            follow_redirects=False,
        )
        self.assertEqual(reg_post.status_code, 302)
        self.assertIn("/register/decision", reg_post.location)
        self.assertIn(f"country_code={country_code}", reg_post.location)

        decision_res = client.get(reg_post.location, follow_redirects=False)
        self.assertEqual(decision_res.status_code, 302)
        self.assertTrue(
            decision_res.location.endswith("/dashboard") or "/bridge" in decision_res.location,
            f"Unexpected post-decision redirect: {decision_res.location}",
        )
        # Follow /dashboard -> /bridge
        bridge_entry = client.get(decision_res.location, follow_redirects=False)
        self.assertEqual(bridge_entry.status_code, 302)
        self.assertIn("/bridge", bridge_entry.location)

        # 5) Verify persisted database records (user_enrollment + complimentary 50-token wallet)
        enr = db.session.execute(
            text("""
                SELECT u.id AS user_id, ue.country_code, ue.local_currency, ue.status,
                       ue.local_amount_cents, ue.zar_amount_cents,
                       w.balance AS wallet_balance
                  FROM "user" u
                  JOIN user_enrollment ue ON ue.user_id = u.id
                  JOIN auth_subject s ON s.id = ue.subject_id AND s.slug = 'billing'
                  LEFT JOIN ait_token_wallet w ON w.user_id = u.id
                 WHERE lower(u.email) = :email
            """),
            {"email": email.lower()},
        ).mappings().first()
        self.assertIsNotNone(enr, f"Enrollment row missing for {email}")
        self.assertEqual(enr["country_code"], country_code)
        self.assertEqual(enr["local_currency"], expected_currency)
        self.assertEqual(enr["status"], "active")
        self.assertEqual(enr["local_amount_cents"], 0)
        self.assertEqual(enr["zar_amount_cents"], 0)
        self.assertEqual(enr["wallet_balance"], 50)

        # 6) Bridge page preserves enrollment country/currency
        with patch("app.sace_activity.resolve_response", return_value=None):
            bridge_res = client.get("/bridge", follow_redirects=True)
        self.assertEqual(bridge_res.status_code, 200)

        # 7) Fresh subsequent session (completely cleared cookies, fresh login)
        fresh_client = self.app.test_client()
        with patch("app.sace_activity.resolve_response", return_value=None):
            login_res = fresh_client.post(
                "/login",
                data={"email": email, "password": password},
                follow_redirects=False,
            )
        self.assertEqual(login_res.status_code, 302)

        # Verify PM Dashboard in fresh session (NO session["country_code"] set!)
        dash_res = fresh_client.get("/billing/dashboard")
        self.assertEqual(dash_res.status_code, 200)
        dash_html = dash_res.get_data(as_text=True)
        self.assertIn(f"50 tokens ({expected_min_topup_display})", dash_html)
        if expected_currency != "ZAR":
            self.assertNotIn("50 tokens (R50)", dash_html)

        # Verify Global Token Wallet in fresh session
        with self.app.test_request_context():
            wallet_url = url_for("payment_bp.wallet_topup", subject_slug="billing")
        wallet_res = fresh_client.get(wallet_url)
        self.assertEqual(wallet_res.status_code, 200)
        wallet_html = wallet_res.get_data(as_text=True)
        self.assertIn(f"{expected_symbol}50 <span", wallet_html)
        self.assertIn(f">{expected_currency}</span>", wallet_html)
        self.assertIn(f"50 tokens ({expected_min_topup_display})", wallet_html)
        if expected_currency != "ZAR":
            self.assertNotIn("R50 <span", wallet_html)
            self.assertNotIn("50 tokens (R50)", wallet_html)
            self.assertNotIn("(R50)", wallet_html)

        # 8) Even if a subsequent session has stale session['country_code'] = 'ZA' from browsing,
        # persisted user_enrollment STILL takes precedence on PM Dashboard & Global Token Wallet!
        with fresh_client.session_transaction() as sess:
            sess["country_code"] = "ZA" if country_code != "ZA" else "GB"
        stale_dash = fresh_client.get("/billing/dashboard")
        self.assertEqual(stale_dash.status_code, 200)
        self.assertIn(f"50 tokens ({expected_min_topup_display})", stale_dash.get_data(as_text=True))

        stale_wallet = fresh_client.get(wallet_url)
        self.assertEqual(stale_wallet.status_code, 200)
        stale_wallet_html = stale_wallet.get_data(as_text=True)
        self.assertIn(f"{expected_symbol}50 <span", stale_wallet_html)
        self.assertIn(f">{expected_currency}</span>", stale_wallet_html)
        if expected_currency != "ZAR":
            self.assertNotIn("R50 <span", stale_wallet_html)
            self.assertNotIn("50 tokens (R50)", stale_wallet_html)

    def test_pm_registration_south_africa_za_zar(self):
        self._register_and_verify_country(
            country_code="ZA",
            expected_currency="ZAR",
            expected_symbol="R",
            expected_min_topup_display="R50",
            email="pm.test.za@example.com",
            full_name="ZA Manager",
        )

    def test_pm_registration_united_kingdom_gb_gbp(self):
        self._register_and_verify_country(
            country_code="GB",
            expected_currency="GBP",
            expected_symbol="£",
            expected_min_topup_display="£50",
            email="pm.test.gb@example.com",
            full_name="UK Manager",
        )

    def test_pm_registration_india_in_inr(self):
        self._register_and_verify_country(
            country_code="IN",
            expected_currency="INR",
            expected_symbol="₹",
            expected_min_topup_display="₹50",
            email="pm.test.in@example.com",
            full_name="India Manager",
        )

    def test_pm_registration_without_country_never_defaults_to_za_or_zar(self):
        from app.extensions import db

        client = self.app.test_client()
        reg_post = client.post(
            "/register",
            data={
                "subject": "billing",
                "role": "user",
                "next": "/billing/dashboard",
                "full_name": "Neutral Manager",
                "email": "pm.test.neutral@example.com",
                "password": "ValidPass123!",
            },
            follow_redirects=False,
        )
        self.assertEqual(reg_post.status_code, 302)
        decision_res = client.get(reg_post.location, follow_redirects=False)
        self.assertEqual(decision_res.status_code, 302)

        enr = db.session.execute(
            text("""
                SELECT ue.country_code, ue.local_currency, ue.status
                  FROM "user" u
                  JOIN user_enrollment ue ON ue.user_id = u.id
                  JOIN auth_subject s ON s.id = ue.subject_id AND s.slug = 'billing'
                 WHERE lower(u.email) = 'pm.test.neutral@example.com'
            """)
        ).mappings().first()
        self.assertIsNotNone(enr)
        self.assertEqual(enr["status"], "active")
        self.assertIsNone(enr["country_code"])
        self.assertIsNone(enr["local_currency"])

        # Wallet must show neutral local currency units, never R50 / ZAR
        with self.app.test_request_context():
            wallet_url = url_for("payment_bp.wallet_topup", subject_slug="billing")
        wallet_res = client.get(wallet_url)
        self.assertEqual(wallet_res.status_code, 200)
        wallet_html = wallet_res.get_data(as_text=True)
        self.assertIn("local currency units", wallet_html)
        self.assertNotIn("R50", wallet_html)


if __name__ == "__main__":
    unittest.main()
