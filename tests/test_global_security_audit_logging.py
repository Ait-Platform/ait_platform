"""Focused verification for Global Security Audit Logging & Admin Security Audit Log workspace.

Runs against an isolated pg_temp schema on local PostgreSQL (ait_local_db).
Covers all Section 9 criteria without mutating any production or historical records.
"""

from __future__ import annotations

import json
import os
import unittest
import uuid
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


class GlobalSecurityAuditLoggingTests(unittest.TestCase):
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
        from app.program_billing.routes import billing_bp
        from app.public.routes import public_bp
        from app.models.auth import User
        from app.admin.user_activity_notifications import (
            current_admin_actor_key,
            is_authorised_platform_admin,
        )
        from app.admin.security_audit import record_security_audit_after_request
        import app.admin.general.routes  # noqa: F401
        import app.program_billing.property_management  # noqa: F401

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "app" / "static"),
        )
        app.config.update(
            SECRET_KEY="test-secret-security-audit-logging",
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
        def _prep_request():
            g.pop("_login_user", None)
            g.pop("_ait_security_audit_mark", None)
            g.reqid = str(uuid.uuid4())[:8]

        @app.after_request
        def _audit_after(resp):
            record_security_audit_after_request(resp)
            return resp

        app.url_build_error_handlers.append(lambda err, ep, vals: f"/stub/{ep}")

        @app.context_processor
        def _inject():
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

        app.register_blueprint(public_bp)
        app.register_blueprint(admin_bp)
        app.register_blueprint(auth_bp)
        app.register_blueprint(billing_bp)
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
            "universal_token_tariff",
            "universal_signup_bonus",
            "ref_country_currency",
            "system_settings",
            "bil_platform_settings",
            "core_audit_event",
        ):
            db.session.execute(text(f"CREATE TEMP TABLE {tbl} (LIKE public.{tbl} INCLUDING DEFAULTS)"))

        for tbl_clean in ("user", "core_audit_event", "universal_token_tariff"):
            qname = f'"{tbl_clean}"' if tbl_clean == "user" else tbl_clean
            seq = f"tmp_sa_{tbl_clean}_seq"
            db.session.execute(text(f"CREATE TEMP SEQUENCE {seq} START WITH 100"))
            db.session.execute(text(f"ALTER TABLE pg_temp.{qname} ALTER COLUMN id SET DEFAULT nextval('pg_temp.{seq}')"))

        db.session.execute(
            text(
                """
                ALTER TABLE pg_temp.system_settings ADD CONSTRAINT pk_tmp_sa_sys PRIMARY KEY (key);
                ALTER TABLE pg_temp.universal_token_tariff ADD CONSTRAINT uq_tmp_sa_utt UNIQUE (program_slug, action_name);

                INSERT INTO ref_country_currency (alpha2, name, currency) VALUES ('ZA', 'South Africa', 'ZAR');
                INSERT INTO auth_subject (id, slug, name, is_active, commercial_mode, requires_price, billing_scope, show_on_welcome, is_hidden_on_bridge)
                VALUES
                    (1, 'billing', 'Property Management', 1, 'free', 0, 'user', true, false),
                    (2, 'mechanic', 'ProTrade', 1, 'free', 0, 'user', true, false);
                INSERT INTO universal_token_tariff (id, program_slug, action_name, base_token_cost)
                VALUES (1, 'billing', 'pm_monthly_basic', 50);
                INSERT INTO universal_signup_bonus (id, program_slug, bonus_tokens) VALUES (1, 'billing', 50);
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
                    (23, 'bill@example.com', 'Bill', :upw, 1),
                    (24, 'happiness@example.com', 'Happiness', :upw, 1);

                INSERT INTO auth_approved_admin (id, email, active)
                VALUES (1, 'admin1@example.com', 1);

                INSERT INTO user_enrollment (id, user_id, subject_id, status, country_code, local_currency)
                VALUES
                    (1, 23, 1, 'active', 'ZA', 'ZAR'),
                    (2, 24, 2, 'active', 'ZA', 'ZAR');

                -- Pre-existing historical notification record (must remain preserved and separate)
                INSERT INTO core_audit_event (id, user_id, action, entity_type, details, created_at)
                VALUES (1, 23, 'ait_activity_user_login', 'ait_user_activity', '{"user_name":"Bill"}', CURRENT_TIMESTAMP);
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

    def _login(self, client, email: str, password: str, extra_environ=None):
        return client.post(
            "/login?next=/",
            data={"email": email, "password": password},
            follow_redirects=False,
            environ_base=extra_environ or {"REMOTE_ADDR": "203.0.113.42"},
        )

    def _audit_rows(self):
        from app.extensions import db
        from app.admin.security_audit import ENTITY_TYPE_SECURITY_AUDIT

        rows = db.session.execute(
            text(
                "SELECT id, user_id, action, details, ip_address, created_at "
                "FROM core_audit_event WHERE entity_type = :et ORDER BY id ASC"
            ),
            {"et": ENTITY_TYPE_SECURITY_AUDIT},
        ).fetchall()
        out = []
        for r in rows:
            out.append((r, json.loads(r.details)))
        return out

    def test_01_records_auth_admin_allowed_denied_redirects_stale_flags_and_excludes_secrets(self):
        # 1. Failed login (HTTP 200) must be logged as DENIED, never ALLOWED!
        c = self.app.test_client()
        r_fail = self._login(c, "bill@example.com", "SuperSecretWrongPass999!")
        self.assertEqual(r_fail.status_code, 200)

        # 2. Successful login as Bill (PM Franchisee)
        r_ok = self._login(c, "bill@example.com", "UserPass123!")
        self.assertIn(r_ok.status_code, (301, 302))

        # 3. Ordinary navigation must NOT clutter security audit log
        self.assertEqual(c.get("/billing/about", environ_base={"REMOTE_ADDR": "203.0.113.42"}).status_code, 200)

        # 4. Bill tries unauthorised GET /admin/ (302 redirect) with sensitive query string
        r_redir = c.get("/admin/?token=TopSecretToken123&bank_account=9876543210", environ_base={"REMOTE_ADDR": "203.0.113.42"})
        self.assertEqual(r_redir.status_code, 302)

        # 5. Bill tries unauthorised Admin API (403)
        r_api = c.get("/admin/api/user-activity", environ_base={"REMOTE_ADDR": "203.0.113.42"})
        self.assertEqual(r_api.status_code, 403)

        # 6. Bill tries POST /admin/tariffs with stale admin session flag injected (403 + stale detection)
        with c.session_transaction() as sess:
            sess["is_admin"] = True
            sess["role"] = "admin"
        r_stale = c.post(
            "/admin/tariffs",
            data={"tariff_id": "1", "base_token_cost": "999", "password": "MustNotAppearInLogs"},
            environ_base={"REMOTE_ADDR": "203.0.113.42"},
        )
        self.assertEqual(r_stale.status_code, 403)

        # 7. Authorised Platform Admin logs in and accesses Admin Security + Tariffs
        admin_c = self.app.test_client()
        self.assertIn(self._login(admin_c, "admin1@example.com", "AdminPass123!").status_code, (301, 302))
        self.assertEqual(admin_c.get("/admin/", environ_base={"REMOTE_ADDR": "203.0.113.42"}).status_code, 200)
        self.assertEqual(admin_c.get("/admin/security", environ_base={"REMOTE_ADDR": "203.0.113.42"}).status_code, 200)
        # Routine 200 OK notification polling must NOT spam security audit log
        self.assertEqual(admin_c.get("/admin/api/user-activity", environ_base={"REMOTE_ADDR": "203.0.113.42"}).status_code, 200)

        rows = self._audit_rows()
        details_list = [d for _, d in rows]
        raw_dump = json.dumps(details_list)

        # Verify failed login recorded with actual HTTP 200 AND auth_outcome='denied'
        failed = [d for d in details_list if d["event_category"] == "auth_login_failed"]
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0]["http_status"], 200)
        self.assertEqual(failed[0]["auth_outcome"], "denied")
        self.assertFalse(failed[0]["verified_admin"])

        # Verify Bill's 302 redirect from /admin/ is explicitly recorded as 'denied' (not allowed!)
        bill_redir = [d for d in details_list if d["user_id"] == 23 and d["route"] == "/admin/"]
        self.assertEqual(len(bill_redir), 1)
        self.assertEqual(bill_redir[0]["http_status"], 302)
        self.assertEqual(bill_redir[0]["auth_outcome"], "denied")
        self.assertFalse(bill_redir[0]["verified_admin"])

        # Verify Bill's Admin API attempt recorded as admin_api_denied + 403
        bill_api = [d for d in details_list if d["user_id"] == 23 and d["event_category"] == "admin_api_denied"]
        self.assertEqual(len(bill_api), 1)
        self.assertEqual(bill_api[0]["http_status"], 403)
        self.assertEqual(bill_api[0]["auth_outcome"], "denied")

        # Verify stale admin flag detected and recorded
        stale = [d for d in details_list if d["event_category"] == "stale_admin_privilege_detected"]
        self.assertGreaterEqual(len(stale), 1)
        self.assertTrue(stale[0]["stale_admin_flag"])
        self.assertEqual(stale[0]["http_status"], 403)
        self.assertFalse(stale[0]["verified_admin"])

        # Verify authorised Admin access recorded with 200 + allowed + verified_admin=True
        admin_ok = [d for d in details_list if d["user_id"] == 10 and d["route"] == "/admin/"]
        self.assertEqual(len(admin_ok), 1)
        self.assertEqual(admin_ok[0]["http_status"], 200)
        self.assertEqual(admin_ok[0]["auth_outcome"], "allowed")
        self.assertTrue(admin_ok[0]["verified_admin"])

        # Verify NO ordinary page navigation or routine admin polling noise logged
        self.assertFalse(any(d["route"] == "/billing/about" for d in details_list))
        self.assertFalse(
            any(d["user_id"] == 10 and d["route"] == "/admin/api/user-activity" for d in details_list)
        )

        # Strict privacy: zero passwords, tokens, bank numbers, query strings, or raw IP addresses!
        for secret in (
            "SuperSecretWrongPass999!",
            "UserPass123!",
            "AdminPass123!",
            "TopSecretToken123",
            "9876543210",
            "MustNotAppearInLogs",
            "203.0.113.42",
        ):
            self.assertNotIn(secret, raw_dump)
        for row_obj, d in rows:
            self.assertEqual(len(d["ip_hash"]), 16)
            self.assertEqual(row_obj.ip_address, d["ip_hash"])
            self.assertNotIn("?", d["route"])

        # Historical notification row (id=1, entity_type='ait_user_activity') preserved untouched
        from app.extensions import db
        hist = db.session.execute(
            text("SELECT COUNT(*) FROM core_audit_event WHERE id = 1 AND entity_type = 'ait_user_activity'")
        ).scalar()
        self.assertEqual(hist, 1)

    def test_02_security_audit_workspace_filters_output_pdf_and_strict_access_control(self):
        # Generate a few events first
        bill_c = self.app.test_client()
        self._login(bill_c, "bill@example.com", "UserPass123!")
        bill_c.get("/admin/tariffs")

        happy_c = self.app.test_client()
        self._login(happy_c, "happiness@example.com", "UserPass123!")

        # Bill, Happiness, and anonymous MUST be blocked from Security Audit Log + Preview + PDF
        for label, client in (("bill", bill_c), ("happiness", happy_c), ("anon", self.app.test_client())):
            for path in (
                "/admin/security/audit-log",
                "/admin/security/audit-log/preview",
                "/admin/security/audit-log/pdf",
            ):
                resp = client.get(path, follow_redirects=False)
                self.assertIn(resp.status_code, (302, 401, 403), f"{label} allowed on {path}")
                self.assertNotIn("Security Audit Log", resp.get_data(as_text=True))

        # Authorised Platform Admin accesses Security Dashboard tile, Audit Log, filters, Preview & PDF
        admin_c = self.app.test_client()
        self._login(admin_c, "admin1@example.com", "AdminPass123!")

        dash_html = admin_c.get("/admin/security").get_data(as_text=True)
        self.assertIn("Security Audit Log", dash_html)
        self.assertIn("/admin/security/audit-log", dash_html)

        log_resp = admin_c.get("/admin/security/audit-log?auth_outcome=denied&user_id=23")
        self.assertEqual(log_resp.status_code, 200)
        self.assertIn("no-store", log_resp.headers.get("Cache-Control", ""))
        log_html = log_resp.get_data(as_text=True)
        self.assertIn("View Register", log_html)
        self.assertIn("Preview", log_html)
        self.assertIn("Download PDF", log_html)
        self.assertIn("Close", log_html)
        self.assertIn("Back", log_html)
        self.assertIn("#23", log_html)
        self.assertIn("Denied", log_html)

        prev_resp = admin_c.get("/admin/security/audit-log/preview?auth_outcome=denied")
        self.assertEqual(prev_resp.status_code, 200)
        self.assertIn("Security Audit Log Preview", prev_resp.get_data(as_text=True))

        pdf_resp = admin_c.get("/admin/security/audit-log/pdf?auth_outcome=denied")
        self.assertEqual(pdf_resp.status_code, 200)
        self.assertEqual(pdf_resp.mimetype, "application/pdf")
        self.assertIn("no-store", pdf_resp.headers.get("Cache-Control", ""))
        self.assertTrue(pdf_resp.data.startswith(b"%PDF-"))

    def test_03_logging_failure_never_interrupts_legitimate_operations(self):
        from app.extensions import db

        # Drop core_audit_event in pg_temp and hide public schema
        db.session.execute(text("DROP TABLE pg_temp.core_audit_event"))
        db.session.execute(text("SET search_path TO pg_temp"))
        db.session.commit()

        # Login, Admin Hub, and Bill PM page continue working normally despite audit table failure!
        admin_c = self.app.test_client()
        self.assertIn(self._login(admin_c, "admin1@example.com", "AdminPass123!").status_code, (301, 302))
        self.assertEqual(admin_c.get("/admin/").status_code, 200)

        bill_c = self.app.test_client()
        self.assertIn(self._login(bill_c, "bill@example.com", "UserPass123!").status_code, (301, 302))
        self.assertEqual(bill_c.get("/billing/about").status_code, 200)


if __name__ == "__main__":
    unittest.main()
