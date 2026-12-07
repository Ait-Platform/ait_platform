"""Focused Global Administrator Access-Control Verification suite.

Verifies against an isolated pg_temp schema on the local PostgreSQL database
(ait_local_db) that EVERY platform administrator endpoint (read and write)
strictly requires an active, database-verified platform administrator grant in
``auth_approved_admin`` and NEVER trusts stale session flags, Franchise
registrations, programme administrator grants, controllers, auditors, or
deactivated admin rows.
"""

from __future__ import annotations

import os
import unittest
from datetime import datetime, timezone
from pathlib import Path

from dotenv import dotenv_values
from flask import Flask, g
from flask_login import LoginManager
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool
from werkzeug.security import generate_password_hash

ROOT = Path(__file__).resolve().parents[1]


class GlobalAdminAccessControlTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raw = os.environ.get("PM_LEASE_TEST_DATABASE_URL") or dotenv_values(ROOT / ".env").get("DATABASE_URL", "")
        if not raw:
            raise unittest.SkipTest("Verified local PostgreSQL configuration required")
        target = make_url(raw.replace("postgres://", "postgresql://", 1))
        if target.database != "ait_local_db" or target.host not in ("localhost", "127.0.0.1", "::1"):
            raise RuntimeError(f"Refusing to run against non-local database: {target.host}/{target.database}")
        cls.db_url = raw.replace("postgres://", "postgresql://", 1)

    def _build_app(self):
        from app.extensions import csrf, db
        from app.admin import admin_bp
        from app.auth.routes import auth_bp
        from app.franchisees import franchisee_bp
        from app.payments import payment_bp
        from app.program_billing.routes import billing_bp
        from app.program_mechanic import mechanic_bp
        from app.public.routes import public_bp
        from app.models.auth import User
        from app.admin.user_activity_notifications import (
            current_admin_actor_key,
            is_authorised_platform_admin,
        )
        import app.admin.general.routes  # noqa: F401
        import app.payments.pricing_review  # noqa: F401
        import app.program_billing.property_management  # noqa: F401

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "app" / "static"),
        )
        app.config.update(
            SECRET_KEY="test-secret-global-admin-access-control",
            TESTING=True,
            WTF_CSRF_ENABLED=False,
            SQLALCHEMY_DATABASE_URI=self.db_url,
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
            SQLALCHEMY_ENGINE_OPTIONS={"poolclass": StaticPool},
            MAIL_SUPPRESS_SEND=True,
        )
        db.init_app(app)
        csrf.init_app(app)
        lm = LoginManager()
        lm.init_app(app)

        @lm.user_loader
        def _load_user(uid):
            return db.session.get(User, int(uid))

        @app.before_request
        def _reset_login_cache():
            g.pop("_login_user", None)

        app.url_build_error_handlers.append(lambda err, ep, vals: f"/stub/{ep}")

        @app.context_processor
        def _inject_template_helpers():
            is_pa = is_authorised_platform_admin()
            return {
                "csrf_token": lambda: "test-csrf",
                "has_endpoint": lambda ep: ep in app.view_functions,
                "active_mode": None,
                "now": lambda: datetime.now(timezone.utc),
                "nav_live_programs": [],
                "nav_coming_soon": [],
                "is_platform_admin": is_pa,
                "admin_notif_actor_key": current_admin_actor_key() if is_pa else None,
            }

        @app.route("/__routes")
        def __routes():
            from flask import abort
            if not is_authorised_platform_admin():
                abort(403)
            return "routes"

        @app.route("/__blueprints")
        def __blueprints():
            from flask import abort
            if not is_authorised_platform_admin():
                abort(403)
            return "blueprints"

        app.register_blueprint(public_bp)
        app.register_blueprint(admin_bp)
        app.register_blueprint(auth_bp)
        app.register_blueprint(franchisee_bp)
        app.register_blueprint(payment_bp)
        app.register_blueprint(billing_bp)
        app.register_blueprint(mechanic_bp)
        return app

    def setUp(self):
        from app.extensions import db

        self.app = self._build_app()
        self.ctx = self.app.app_context()
        self.ctx.push()

        db.session.execute(text("SET search_path TO pg_temp, public"))
        for tbl in (
            '"user"',
            "auth_approved_admin",
            "auth_subject_admin",
            "auth_subject",
            "user_enrollment",
            "ait_token_wallet",
            "ait_token_transaction",
            "universal_token_tariff",
            "universal_signup_bonus",
            "ref_country_currency",
            "system_settings",
            "core_audit_event",
            "bil_property",
            "bil_tenant",
            "bil_tariff",
            "voucher_token",
            "direct_message",
            "invite_log",
            "paystack_payment",
        ):
            reg = db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"public.{tbl}"}).scalar()
            if reg is not None:
                db.session.execute(text(f"CREATE TEMP TABLE {tbl} (LIKE public.{tbl} INCLUDING DEFAULTS)"))

        # Ensure franchise_registration exists in pg_temp
        fr_reg = db.session.execute(text("SELECT to_regclass('public.franchise_registration')")).scalar()
        if fr_reg is not None:
            db.session.execute(text("CREATE TEMP TABLE franchise_registration (LIKE public.franchise_registration INCLUDING DEFAULTS)"))
        else:
            db.session.execute(
                text(
                    """
                    CREATE TEMP TABLE franchise_registration (
                        id SERIAL PRIMARY KEY,
                        user_id INTEGER NOT NULL,
                        franchise_code VARCHAR(32) NOT NULL,
                        status VARCHAR(32) NOT NULL DEFAULT 'active',
                        email VARCHAR(255) NOT NULL DEFAULT '',
                        full_name VARCHAR(255) NOT NULL DEFAULT '',
                        history JSONB NOT NULL DEFAULT '[]'::jsonb
                    )
                    """
                )
            )

        db.session.execute(
            text(
                """
                ALTER TABLE pg_temp.system_settings ADD CONSTRAINT pk_tmp_ac_sys_settings PRIMARY KEY (key);
                ALTER TABLE pg_temp.universal_token_tariff ADD CONSTRAINT uq_tmp_ac_utt UNIQUE (program_slug, action_name);
                CREATE TEMP SEQUENCE tmp_ac_utt_seq START WITH 50;
                ALTER TABLE pg_temp.universal_token_tariff ALTER COLUMN id SET DEFAULT nextval('pg_temp.tmp_ac_utt_seq');
                """
            )
        )

        # Seed reference subjects, tariffs, and sensitive tenant record owned by another manager
        db.session.execute(
            text(
                """
                INSERT INTO ref_country_currency (alpha2, name, currency)
                VALUES ('ZA', 'South Africa', 'ZAR');

                INSERT INTO auth_subject (id, slug, name, is_active, commercial_mode, requires_price, billing_scope, show_on_welcome, is_hidden_on_bridge)
                VALUES
                    (1, 'billing', 'Property Management', 1, 'free', 0, 'user', true, false),
                    (2, 'mechanic', 'ProTrade', 1, 'free', 0, 'user', true, false),
                    (3, 'reading', 'Reading', 1, 'free', 0, 'user', true, false),
                    (4, 'home', 'Home', 1, 'free', 0, 'user', true, false);

                INSERT INTO universal_token_tariff (id, program_slug, action_name, base_token_cost)
                VALUES
                    (1, 'billing', 'pm_monthly_basic', 50),
                    (2, 'billing', 'pm_monthly_comprehensive', 75),
                    (3, 'billing', 'pm_commercial_qualifying_clients', 3),
                    (4, 'billing', 'pm_commercial_discount_pct', 50),
                    (5, 'billing', 'pm_minimum_topup_tokens', 50);

                INSERT INTO universal_signup_bonus (id, program_slug, bonus_tokens)
                VALUES (1, 'billing', 50);
                """
            )
        )

        admin_pw = generate_password_hash("AdminPass123!")
        user_pw = generate_password_hash("UserPass123!")
        db.session.execute(
            text(
                """
                INSERT INTO "user" (id, email, name, password_hash, is_active)
                VALUES
                    (10, 'admin1@example.com', 'Platform Admin One', :apw, 1),
                    (12, 'inactive_admin@example.com', 'Inactive Admin', :apw, 1),
                    (20, 'regular@example.com', 'Ordinary User', :upw, 1),
                    (23, 'bill@example.com', 'Bill', :upw, 1),
                    (24, 'happiness@example.com', 'Happiness', :upw, 1),
                    (26, 'prog_admin@example.com', 'Programme Admin Only', :upw, 1),
                    (27, 'controller@example.com', 'Programme Controller', :upw, 1),
                    (28, 'auditor@example.com', 'Programme Auditor', :upw, 1),
                    (99, 'other_pm@example.com', 'Other PM Manager', :upw, 1);

                INSERT INTO auth_approved_admin (id, email, active)
                VALUES
                    (1, 'admin1@example.com', 1),
                    (2, 'inactive_admin@example.com', 0);

                INSERT INTO auth_subject_admin (id, email, subject_id)
                VALUES
                    (1, 'prog_admin@example.com', 1),
                    (2, 'prog_admin@example.com', 2);

                INSERT INTO user_enrollment (id, user_id, subject_id, status, country_code, local_currency)
                VALUES
                    (1, 20, 1, 'active', 'ZA', 'ZAR'),
                    (2, 23, 1, 'active', 'ZA', 'ZAR'),
                    (3, 24, 2, 'active', 'ZA', 'ZAR'),
                    (4, 99, 1, 'active', 'ZA', 'ZAR');

                INSERT INTO bil_property (id, name, manager_id)
                VALUES
                    (50, 'Bill Owned Property', 23),
                    (99, 'Confidential Other Manager Property', 99);

                INSERT INTO bil_tenant (id, name, email, property_id, rent_includes_metro)
                VALUES
                    (501, 'Confidential Other Tenant', 'secret.tenant@example.com', 99, 0);
                """
            ),
            {"apw": admin_pw, "upw": user_pw},
        )
        db.session.commit()

    def tearDown(self):
        from app.extensions import db

        db.session.rollback()
        db.session.remove()
        self.ctx.pop()

    def _login_real(self, client, email: str, password: str):
        resp = client.post(
            "/login?next=/",
            data={"email": email, "password": password},
            follow_redirects=False,
        )
        self.assertIn(resp.status_code, (301, 302), f"Login failed for {email}")

    def _assert_blocked(self, resp, label: str, endpoint: str):
        self.assertIn(
            resp.status_code,
            (302, 401, 403),
            f"{label} unexpectedly received HTTP {resp.status_code} on {endpoint}",
        )
        body = resp.get_data(as_text=True)
        for sensitive in (
            "Confidential Other Tenant",
            "secret.tenant@example.com",
            "Platform Module Control",
            "Global Settings",
            "Token Tariffs",
            "Paystack Payment Logs",
            "Franchise Register",
        ):
            self.assertNotIn(sensitive, body, f"{label} leaked '{sensitive}' on {endpoint}")

    def test_01_all_unauthorised_personas_blocked_across_all_admin_read_and_write_endpoints(self):
        from app.extensions import db

        get_endpoints = [
            "/admin/",
            "/admin/programs",
            "/admin/messages",
            "/admin/tariffs",
            "/admin/settings",
            "/admin/security",
            "/admin/security/communication-logs",
            "/admin/security/paystack-logs",
            "/admin/security/pricing",
            "/admin/modules_control",
            "/admin/bridge_modules_control",
            "/admin/vouchers",
            "/admin/promo-contacts",
            "/admin/pm-activity-register",
            "/admin/pm-activity-register/preview",
            "/admin/pm-activity-register/pdf",
            "/admin/pm-subscriptions",
            "/admin/user-activity-notifications",
            "/admin/api/user-activity",
            "/admin/uip-provisioning",
            "/admin/billing/",
            "/admin/billing/tenants",
            "/admin/billing/units",
            "/admin/billing/meters",
            "/admin/billing/tariffs",
            "/admin/billing/tenant/soa?tenant_id=501",
            "/admin/billing/ledger?tenant_id=501",
            "/admin/home/learners",
            "/admin/reading/learners",
            "/admin/retire/pricing",
            "/admin/franchisees",
            "/payments/pricing",
            "/payments/pricing/base",
            "/payments/pricing/review",
            "/mechanic/admin/pricing",
            "/mechanic/admin/vat",
            "/mechanic/admin/boq-preparation",
            "/fix-sace",
            "/_debug/routes",
            "/__routes",
            "/__blueprints",
        ]

        post_endpoints = [
            ("/admin/programs", {"subject_id": "1", "program_type": "paid"}),
            ("/admin/tariffs", {"tariff_id": "1", "base_token_cost": "999"}),
            ("/admin/settings", {"mechanic_quote_cents": "99999"}),
            ("/admin/modules_control", {}),
            ("/admin/bridge_modules_control", {}),
            ("/admin/vouchers", {"subject_id": "1", "value_amount": "500", "code": "HACKED99"}),
            ("/admin/pm-subscriptions", {"action": "enable"}),
            ("/admin/user-activity-notifications", {"registration": "0", "login": "0", "enrolment": "0", "sound": "1"}),
            ("/admin/api/user-activity/mark-read", {"up_to_id": 1}),
            ("/admin/pm-activity-register/email", {"recipient_email": "attacker@example.com"}),
            ("/admin/billing/tariffs/new", {"utility_type": "electricity", "rate": "99"}),
            ("/admin/billing/ledger/charge", {"tenant_id": "501", "amount": "999"}),
            ("/admin/home/learners/20/update-email", {"email": "hijacked@example.com"}),
            ("/admin/reading/learners/20/update-email", {"email": "hijacked@example.com"}),
            ("/admin/franchisees", {"action": "approve"}),
            ("/payments/pricing/review", {"action": "draft"}),
            ("/mechanic/admin/vat", {"rate": "25"}),
        ]

        personas = [
            ("unauthenticated", None, None, False),
            ("ordinary_user", "regular@example.com", "UserPass123!", False),
            ("bill_pm_franchisee", "bill@example.com", "UserPass123!", False),
            ("bill_with_stale_admin_session", "bill@example.com", "UserPass123!", True),
            ("happiness_pt_franchisee", "happiness@example.com", "UserPass123!", False),
            ("programme_admin", "prog_admin@example.com", "UserPass123!", True),
            ("controller", "controller@example.com", "UserPass123!", False),
            ("auditor", "auditor@example.com", "UserPass123!", False),
            ("deactivated_admin", "inactive_admin@example.com", "AdminPass123!", True),
        ]

        for label, email, pw, inject_stale_admin in personas:
            c = self.app.test_client()
            if email is not None:
                self._login_real(c, email, pw)
            if inject_stale_admin:
                with c.session_transaction() as sess:
                    sess["is_admin"] = True
                    sess["role"] = "admin"
                    sess["access_level"] = "admin"

            for ep in get_endpoints:
                self._assert_blocked(c.get(ep, follow_redirects=False), label, f"GET {ep}")

            for ep, payload in post_endpoints:
                resp = c.post(ep, data=payload, follow_redirects=False)
                self._assert_blocked(resp, label, f"POST {ep}")
                if ep.startswith("/admin/"):
                    self.assertIn(
                        resp.status_code,
                        (401, 403),
                        f"{label} POST {ep} should return 401/403, got {resp.status_code}",
                    )

        # Verify ZERO unauthorised mutations occurred in database
        basic_cost = db.session.execute(
            text("SELECT base_token_cost FROM universal_token_tariff WHERE id = 1")
        ).scalar()
        self.assertEqual(basic_cost, 50)
        regular_email = db.session.execute(
            text('SELECT email FROM "user" WHERE id = 20')
        ).scalar()
        self.assertEqual(regular_email, "regular@example.com")
        sub_setting = db.session.execute(
            text("SELECT value FROM system_settings WHERE key = 'pm_monthly_subscription_control'")
        ).scalar()
        self.assertIsNone(sub_setting)

    def test_02_authorised_platform_admin_retains_access_and_bill_retains_pm_access(self):
        # 1. Authorised Platform Admin accesses core admin endpoints
        admin_c = self.app.test_client()
        self._login_real(admin_c, "admin1@example.com", "AdminPass123!")

        for ep in (
            "/admin/",
            "/admin/programs",
            "/admin/tariffs",
            "/admin/pm-activity-register",
            "/admin/pm-subscriptions",
            "/admin/user-activity-notifications",
            "/admin/api/user-activity",
            "/admin/security",
            "/admin/security/paystack-logs",
            "/admin/modules_control",
            "/admin/bridge_modules_control",
            "/admin/billing/",
            "/__routes",
        ):
            resp = admin_c.get(ep, follow_redirects=False)
            self.assertEqual(resp.status_code, 200, f"Platform Admin denied on {ep}: {resp.status_code}")

        # 2. Bill (active PM Franchisee) retains access to his own authorised PM routes
        bill_c = self.app.test_client()
        self._login_real(bill_c, "bill@example.com", "UserPass123!")
        self.assertEqual(bill_c.get("/").status_code, 200)
        self.assertEqual(bill_c.get("/billing/about").status_code, 200)
        # Bill cannot access /admin/ or /admin/billing/tenants
        self.assertEqual(bill_c.get("/admin/").status_code, 302)
        self.assertEqual(bill_c.get("/admin/billing/tenants").status_code, 302)


if __name__ == "__main__":
    unittest.main()
