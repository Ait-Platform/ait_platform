"""Focused verification for Global AIT Live User Activity Notifications.

Covers all Section 8 verification criteria against an isolated pg_temp schema
on the verified local PostgreSQL database (ait_local_db):
1. New user registration generates one New User Registration notification (deduped).
2. Successful existing-user login generates a User Login notification; failed logins,
   page refreshes, and rapid duplicate submissions do not create false/duplicate events.
3. New programme enrolment generates one Programme Enrolment notification across
   multiple programmes (Property Management, BudgetCash); repeated enrolments do not duplicate.
4. Strict admin-only security: anonymous, ordinary user, PM manager, and non-admin roles
   receive 403 on APIs, redirect on Settings workspace, and zero bell/script markup in HTML.
5. Authorised platform admins see the bell, cursor-based incremental polling (after_id),
   offline unread counts, and Mark All as Read without deleting core_audit_event records.
6. Notification settings workspace defaults (ON/ON/ON/OFF), Save/Close/Back, and
   toggling an event OFF suppresses live pop-ups without disabling underlying auth/recording.
7. Notification storage errors never block registration, login, or enrolment.
8. Strict privacy: API payloads omit passwords, tokens, session IDs, payment data,
   and unavailable fields rather than guessing.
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


class GlobalUserActivityNotificationsTests(unittest.TestCase):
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
        from app.models.auth import User
        from app.admin.user_activity_notifications import (
            current_admin_actor_key,
            is_authorised_platform_admin,
        )
        import app.admin.general.routes  # noqa: F401
        import app.program_billing.property_management  # noqa: F401

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "app" / "static"),
        )
        app.config.update(
            SECRET_KEY="test-secret-user-activity-notifications",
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
        def _reset_flask_login_cache():
            # Prevent Flask-Login's g._login_user from bleeding across distinct test_clients
            # sharing an outer app_context for pg_temp isolation.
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

        @app.after_request
        def _apply_no_store(resp):
            from flask import request
            from flask_login import current_user

            ctype = (resp.mimetype or "").lower()
            is_authd = bool(getattr(current_user, "is_authenticated", False))
            if (is_authd or request.endpoint in ("public_bp.welcome", "auth_bp.logout") or request.path.startswith("/admin")) and (
                ctype in ("text/html", "application/json") or request.endpoint == "auth_bp.logout"
            ):
                resp.headers["Cache-Control"] = "private, no-store, no-cache, must-revalidate, max-age=0"
                resp.headers["Pragma"] = "no-cache"
                resp.headers["Expires"] = "0"
                resp.vary.add("Cookie")
            return resp

        @app.route("/", endpoint="public_bp.welcome")
        def _welcome():
            from flask import render_template

            return render_template("public/welcome.html", settings={}, subjects=[], staff_subj=None)

        @app.route("/contact", endpoint="public_bp.contact")
        def _contact():
            return "contact"

        @app.route("/budget/dashboard", endpoint="budget_bp.dashboard")
        def _budget_dashboard():
            return "budget-dashboard"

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
            "ait_token_wallet",
            "ait_token_transaction",
            "universal_token_tariff",
            "universal_signup_bonus",
            "ref_country_currency",
            "system_settings",
            "core_audit_event",
        ):
            db.session.execute(text(f"CREATE TEMP TABLE {tbl} (LIKE public.{tbl} INCLUDING DEFAULTS)"))

        # Attach temp sequences to serial id columns so inserts never advance public sequences
        for tbl_clean in (
            "user",
            "auth_approved_admin",
            "auth_subject_admin",
            "auth_subject",
            "user_enrollment",
            "ait_token_wallet",
            "ait_token_transaction",
            "universal_token_tariff",
            "universal_signup_bonus",
            "core_audit_event",
        ):
            qname = f'"{tbl_clean}"' if tbl_clean == "user" else tbl_clean
            seq_name = f"tmp_{tbl_clean}_id_seq"
            db.session.execute(text(f"CREATE TEMP SEQUENCE {seq_name} START WITH 1"))
            db.session.execute(
                text(f"ALTER TABLE pg_temp.{qname} ALTER COLUMN id SET DEFAULT nextval('pg_temp.{seq_name}')")
            )

        # Ensure unique constraints used by ON CONFLICT exist on temp tables
        db.session.execute(
            text(
                """
                ALTER TABLE pg_temp.user_enrollment ADD CONSTRAINT uq_tmp_ue_user_subj UNIQUE (user_id, subject_id);
                ALTER TABLE pg_temp.system_settings ADD CONSTRAINT pk_tmp_sys_settings PRIMARY KEY (key);
                """
            )
        )

        # Seed reference data & baseline users
        db.session.execute(
            text(
                """
                INSERT INTO ref_country_currency (alpha2, name, currency)
                VALUES
                    ('ZA', 'South Africa', 'ZAR'),
                    ('GB', 'United Kingdom', 'GBP'),
                    ('IN', 'India', 'INR');

                INSERT INTO auth_subject (id, slug, name, is_active, commercial_mode, requires_price, billing_scope)
                VALUES
                    (1, 'billing', 'Property Management', 1, 'free', 0, 'user'),
                    (2, 'budget', 'BudgetCash', 1, 'free', 0, 'user'),
                    (3, 'reading', 'Reading', 1, 'free', 0, 'user'),
                    (4, 'mechanic', 'ProTrade', 1, 'free', 0, 'user');

                INSERT INTO universal_signup_bonus (program_slug, bonus_tokens)
                VALUES ('billing', 50), ('budget', 50);

                INSERT INTO universal_token_tariff (program_slug, action_name, base_token_cost)
                VALUES
                    ('billing', 'pm_monthly_basic', 50),
                    ('billing', 'pm_monthly_comprehensive', 75),
                    ('billing', 'pm_commercial_additional_rate_pct', 50),
                    ('billing', 'pm_minimum_topup_tokens', 50);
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
                    (10, 'admin1@ait.test', 'Platform Admin One', :apw, 1),
                    (11, 'admin2@ait.test', 'Platform Admin Two', :apw, 1),
                    (12, 'inactive_admin@ait.test', 'Inactive Admin', :apw, 1),
                    (20, 'regular@ait.test', 'Ordinary Member', :upw, 1),
                    (21, 'manager@ait.test', 'Property Manager User', :upw, 1),
                    (22, 'auditor@ait.test', 'Programme Auditor', :upw, 1),
                    (23, 'bill@example.com', 'Bill', :upw, 1),
                    (24, 'happiness@ait.test', 'Happiness', :upw, 1),
                    (25, 'pt_user@ait.test', 'ProTrade Ordinary User', :upw, 1),
                    (26, 'prog_admin@ait.test', 'Programme Admin Only', :upw, 1),
                    (27, 'controller@ait.test', 'Programme Controller', :upw, 1);

                INSERT INTO auth_approved_admin (email, active)
                VALUES
                    ('admin1@ait.test', 1),
                    ('admin2@ait.test', 1),
                    ('inactive_admin@ait.test', 0);

                INSERT INTO auth_subject_admin (email, subject_id)
                VALUES
                    ('prog_admin@ait.test', 1),
                    ('prog_admin@ait.test', 4);

                INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency)
                VALUES
                    (23, 1, 'active', 'ZA', 'ZAR'),
                    (24, 4, 'active', 'ZA', 'ZAR'),
                    (25, 4, 'active', 'ZA', 'ZAR');

                SELECT setval('pg_temp.tmp_user_id_seq', 100, true);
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

    def _login_session(self, client, user_id: int, email: str, name: str, *, is_admin: bool, role: str):
        with client.session_transaction() as sess:
            sess["_user_id"] = str(user_id)
            sess["_fresh"] = True
            sess["is_authenticated"] = True
            sess["user_id"] = user_id
            sess["email"] = email
            sess["user_name"] = name
            sess["is_admin"] = is_admin
            sess["role"] = role

    def test_01_registration_and_enrolment_events_and_deduplication(self):
        from app.extensions import db
        from app.services.users import _ensure_or_create_user_from_session
        from app.services.enrollment import _ensure_enrollment_row
        from app.auth.pricing_helpers import activate_pm_enrollment, mark_loss_enrollment_free

        # Register new UK PM user
        uid = _ensure_or_create_user_from_session(
            {
                "email": "claire.uk@example.com",
                "full_name": "Claire Bennett",
                "password_hash": generate_password_hash("Secret123!"),
                "subject": "billing",
                "country_code": "GB",
            }
        )
        # Re-calling _ensure_or_create_user_from_session for same email must NOT duplicate
        uid_again = _ensure_or_create_user_from_session(
            {
                "email": "claire.uk@example.com",
                "full_name": "Claire Bennett",
                "password_hash": generate_password_hash("Secret123!"),
                "subject": "billing",
                "country_code": "GB",
            }
        )
        self.assertEqual(uid, uid_again)

        # Activate PM enrolment with GB country
        eid = _ensure_enrollment_row(uid, "billing")
        activate_pm_enrollment(eid, country_code="GB", local_currency="GBP")
        # Repeated activation attempt must NOT duplicate
        activate_pm_enrollment(eid, country_code="GB", local_currency="GBP")

        # Enrol same user in a second programme (BudgetCash) -> cross-programme support
        eid_budget = _ensure_enrollment_row(uid, "budget")
        mark_loss_enrollment_free(eid_budget)
        # Repeated activation attempt must NOT duplicate
        mark_loss_enrollment_free(eid_budget)

        admin_client = self.app.test_client()
        self._login_session(admin_client, 10, "admin1@ait.test", "Platform Admin One", is_admin=True, role="admin")
        resp = admin_client.get("/admin/api/user-activity?limit=25")
        self.assertEqual(resp.status_code, 200)
        data = resp.get_json()

        # Exactly 3 events: 1 registration + 1 PM enrolment + 1 BudgetCash enrolment
        self.assertEqual(len(data["events"]), 3)
        self.assertEqual(data["unread_count"], 3)

        by_type_and_prog = [(e["event_type"], e["programme_name"], e["country_name"]) for e in data["events"]]
        self.assertIn(("registration", "Property Management", "United Kingdom"), by_type_and_prog)
        self.assertIn(("enrolment", "Property Management", "United Kingdom"), by_type_and_prog)
        # BudgetCash did not have an explicit prior country -> must omit country (None), never guess ZA!
        self.assertIn(("enrolment", "BudgetCash", None), by_type_and_prog)

        # Verify zero sensitive fields exposed
        for ev in data["events"]:
            self.assertEqual(ev["user_name"], "Claire Bennett")
            for forbidden in ("password", "password_hash", "email", "token", "session", "payment", "dedupe_key"):
                self.assertNotIn(forbidden, ev)

    def test_02_login_events_failed_login_and_refresh_noise_filtered(self):
        from app.extensions import db

        # Record explicit ZA country on user 20's enrolment so login reflects recorded country
        db.session.execute(
            text(
                "INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency) "
                "VALUES (20, 1, 'active', 'ZA', 'ZAR')"
            )
        )
        db.session.commit()

        user_client = self.app.test_client()

        # 1. Failed login (wrong password) must NOT create an event
        r_fail = user_client.post(
            "/login",
            data={"email": "regular@ait.test", "password": "WrongPassword!"},
            follow_redirects=False,
        )
        self.assertEqual(r_fail.status_code, 200)

        # 2. Page GET / refresh must NOT create an event
        user_client.get("/login")
        user_client.get("/billing/about")

        admin_client = self.app.test_client()
        self._login_session(admin_client, 10, "admin1@ait.test", "Platform Admin One", is_admin=True, role="admin")
        feed_before = admin_client.get("/admin/api/user-activity").get_json()
        self.assertEqual(len(feed_before["events"]), 0)

        # 3. Successful existing-user login creates 1 login event
        r_ok = user_client.post(
            "/login?next=/welcome",
            data={"email": "regular@ait.test", "password": "UserPass123!"},
            follow_redirects=False,
        )
        self.assertIn(r_ok.status_code, (301, 302))

        # 4. Rapid duplicate login POST within dedupe window must NOT create a duplicate
        user_client.post(
            "/login?next=/welcome",
            data={"email": "regular@ait.test", "password": "UserPass123!"},
            follow_redirects=False,
        )

        # 5. Page refreshes after login must NOT create events
        user_client.get("/billing/about")
        user_client.get("/billing/about")

        feed_after = admin_client.get("/admin/api/user-activity").get_json()
        self.assertEqual(len(feed_after["events"]), 1)
        ev = feed_after["events"][0]
        self.assertEqual(ev["event_type"], "login")
        self.assertEqual(ev["event_label"], "User Login")
        self.assertEqual(ev["user_name"], "Ordinary Member")
        self.assertEqual(ev["country_code"], "ZA")
        self.assertEqual(ev["country_name"], "South Africa")
        self.assertIsNone(ev["programme_name"])

    def test_03_admin_only_security_and_visibility(self):
        # Anonymous visitor
        anon = self.app.test_client()
        self.assertEqual(anon.get("/admin/api/user-activity").status_code, 403)
        self.assertEqual(anon.post("/admin/api/user-activity/mark-read").status_code, 403)
        self.assertEqual(anon.get("/admin/user-activity-notifications").status_code, 302)
        anon_html = anon.get("/billing/about").get_data(as_text=True)
        self.assertNotIn("ait-admin-notif-bell", anon_html)
        self.assertNotIn("admin_activity_notifications.js", anon_html)

        # Ordinary user, Property Manager, and Auditor
        for uid, email, name, role in [
            (20, "regular@ait.test", "Ordinary Member", "user"),
            (21, "manager@ait.test", "Property Manager User", "manager"),
            (22, "auditor@ait.test", "Programme Auditor", "auditor"),
        ]:
            c = self.app.test_client()
            self._login_session(c, uid, email, name, is_admin=False, role=role)
            self.assertEqual(c.get("/admin/api/user-activity").status_code, 403, f"role={role}")
            self.assertEqual(c.post("/admin/api/user-activity/mark-read").status_code, 403, f"role={role}")
            self.assertEqual(c.get("/admin/user-activity-notifications").status_code, 302, f"role={role}")
            page_html = c.get("/billing/about").get_data(as_text=True)
            self.assertNotIn("ait-admin-notif-bell", page_html, f"role={role}")
            self.assertNotIn("ait-admin-notif-root", page_html, f"role={role}")
            self.assertNotIn("admin_activity_notifications.js", page_html, f"role={role}")

        # Authorised platform administrator sees bell + toast root everywhere in AIT
        admin_c = self.app.test_client()
        self._login_session(admin_c, 10, "admin1@ait.test", "Platform Admin One", is_admin=True, role="admin")
        for path in ("/billing/about", "/admin/", "/admin/user-activity-notifications"):
            html = admin_c.get(path).get_data(as_text=True)
            self.assertIn("ait-admin-notif-bell", html, f"path={path}")
            self.assertIn("ait-admin-notif-panel", html, f"path={path}")
            self.assertIn("ait-admin-notif-root", html, f"path={path}")
            self.assertIn("admin_activity_notifications.js", html, f"path={path}")

    def test_04_cursor_polling_offline_unread_and_mark_all_read_preserves_records(self):
        from app.extensions import db
        from app.admin.user_activity_notifications import (
            record_programme_enrolment,
            record_user_login,
            record_user_registration,
        )

        # Simulate activity that happened while admins were offline
        id1 = record_user_registration(20, user_name="Offline Reg", country_code="IN", programme_slug="billing", session=db.session)
        id2 = record_programme_enrolment(20, programme_slug="billing", country_code="IN", session=db.session)
        self.assertIsNotNone(id1)
        self.assertIsNotNone(id2)
        self.assertGreater(id2, id1)

        admin1 = self.app.test_client()
        self._login_session(admin1, 10, "admin1@ait.test", "Platform Admin One", is_admin=True, role="admin")

        # Initial load shows 2 unread offline events
        init_data = admin1.get("/admin/api/user-activity?limit=25").get_json()
        self.assertEqual(init_data["unread_count"], 2)
        self.assertEqual(init_data["latest_id"], id2)
        self.assertTrue(all(not e["is_read"] for e in init_data["events"]))

        # Cursor poll with after_id=id2 returns 0 new events (no history refetch)
        empty_poll = admin1.get(f"/admin/api/user-activity?after_id={id2}").get_json()
        self.assertEqual(empty_poll["events"], [])
        self.assertEqual(empty_poll["unread_count"], 2)

        # New live login occurs -> cursor poll returns ONLY the new event
        id3 = record_user_login(21, user_name="Live Login User", session=db.session)
        inc_poll = admin1.get(f"/admin/api/user-activity?after_id={id2}").get_json()
        self.assertEqual([e["id"] for e in inc_poll["events"]], [id3])
        self.assertEqual(inc_poll["unread_count"], 3)

        # Admin 1 clicks Mark All as Read
        mark_resp = admin1.post("/admin/api/user-activity/mark-read", json={"up_to_id": id3})
        self.assertEqual(mark_resp.status_code, 200)
        mark_data = mark_resp.get_json()
        self.assertTrue(mark_data["ok"])
        self.assertEqual(mark_data["unread_count"], 0)
        self.assertEqual(mark_data["last_read_id"], id3)

        # Underlying core_audit_event records MUST NOT be deleted
        row_count = db.session.execute(
            text("SELECT COUNT(*) FROM core_audit_event WHERE entity_type = 'ait_user_activity'")
        ).scalar()
        self.assertEqual(row_count, 3)

        # Admin 1 still sees all 3 events in panel, now marked is_read=True
        after_read = admin1.get("/admin/api/user-activity?limit=25").get_json()
        self.assertEqual(after_read["unread_count"], 0)
        self.assertEqual(len(after_read["events"]), 3)
        self.assertTrue(all(e["is_read"] for e in after_read["events"]))

        # Admin 2 has an independent read watermark -> still sees 3 unread
        admin2 = self.app.test_client()
        self._login_session(admin2, 11, "admin2@ait.test", "Platform Admin Two", is_admin=True, role="admin")
        admin2_data = admin2.get("/admin/api/user-activity?limit=25").get_json()
        self.assertEqual(admin2_data["unread_count"], 3)
        self.assertTrue(all(not e["is_read"] for e in admin2_data["events"]))

    def test_05_settings_workspace_defaults_persistence_and_popup_suppression(self):
        from app.extensions import db
        from app.admin.user_activity_notifications import (
            get_notification_settings,
            record_user_login,
        )

        admin_c = self.app.test_client()
        self._login_session(admin_c, 10, "admin1@ait.test", "Platform Admin One", is_admin=True, role="admin")

        # Admin Hub contains the User Activity Notifications tile
        hub_html = admin_c.get("/admin/").get_data(as_text=True)
        self.assertIn("User Activity Notifications", hub_html)
        self.assertIn("/admin/user-activity-notifications", hub_html)

        # Default settings: registration=ON, login=ON, enrolment=ON, sound=OFF
        defaults = get_notification_settings(session=db.session)
        self.assertEqual(
            defaults,
            {"registration": True, "login": True, "enrolment": True, "sound": False},
        )

        # Settings page renders all 4 controls plus Save, Close, Back
        page_html = admin_c.get("/admin/user-activity-notifications").get_data(as_text=True)
        self.assertIn("New user registration", page_html)
        self.assertIn("Successful user login", page_html)
        self.assertIn("New programme enrolment", page_html)
        self.assertIn("Notification sound", page_html)
        self.assertIn("Save", page_html)
        self.assertIn("Close", page_html)
        self.assertIn("Back", page_html)

        # Turn OFF login live pop-ups and turn ON sound
        post_resp = admin_c.post(
            "/admin/user-activity-notifications",
            data={"registration": "1", "enrolment": "1", "sound": "1"},
            follow_redirects=True,
        )
        self.assertEqual(post_resp.status_code, 200)
        self.assertIn("User activity notification settings saved.", post_resp.get_data(as_text=True))

        updated = get_notification_settings(session=db.session)
        self.assertEqual(
            updated,
            {"registration": True, "login": False, "enrolment": True, "sound": True},
        )

        # Turning off login pop-ups must NOT disable underlying recording
        ev_id = record_user_login(20, user_name="Ordinary Member", session=db.session)
        self.assertIsNotNone(ev_id)
        feed = admin_c.get("/admin/api/user-activity").get_json()
        self.assertEqual(len(feed["events"]), 1)
        self.assertFalse(feed["settings"]["login"])
        self.assertTrue(feed["settings"]["sound"])

    def test_06_notification_failure_never_blocks_registration_login_or_enrolment(self):
        from app.extensions import db
        from app.services.users import _ensure_or_create_user_from_session
        from app.services.enrollment import _ensure_enrollment_row
        from app.auth.pricing_helpers import activate_pm_enrollment

        # Simulate core_audit_event table missing / inaccessible
        db.session.execute(text("DROP TABLE pg_temp.core_audit_event"))
        # Point search_path only to pg_temp so public.core_audit_event is not visible either
        db.session.execute(text("SET search_path TO pg_temp"))
        db.session.commit()

        # Registration still succeeds
        uid = _ensure_or_create_user_from_session(
            {
                "email": "resilient@example.com",
                "full_name": "Resilient User",
                "password_hash": generate_password_hash("Resilient123!"),
                "subject": "billing",
                "country_code": "ZA",
            }
        )
        self.assertIsInstance(uid, int)

        # Enrolment still succeeds
        eid = _ensure_enrollment_row(uid, "billing")
        activate_pm_enrollment(eid, country_code="ZA", local_currency="ZAR")
        status = db.session.execute(
            text("SELECT status FROM user_enrollment WHERE id = :eid"),
            {"eid": eid},
        ).scalar()
        self.assertEqual(status, "active")

        # Login still succeeds
        client = self.app.test_client()
        r = client.post(
            "/login?next=/welcome",
            data={"email": "resilient@example.com", "password": "Resilient123!"},
            follow_redirects=False,
        )
        self.assertIn(r.status_code, (301, 302))

    def test_07_frontend_js_architecture_guards(self):
        js_src = (ROOT / "app" / "static" / "js" / "admin_activity_notifications.js").read_text(encoding="utf-8")
        self.assertIn("30000", js_src)
        self.assertIn("6000", js_src)
        self.assertIn("visibilitychange", js_src)
        self.assertIn("document.hidden", js_src)
        self.assertIn("BroadcastChannel", js_src)
        self.assertIn("localStorage", js_src)
        self.assertIn("bg-emerald-50", js_src)
        self.assertIn("bg-blue-50", js_src)
        self.assertIn("bg-purple-50", js_src)
        self.assertIn("audioBlocked", js_src)
        # Never steals focus or forces page reload
        self.assertNotIn(".focus(", js_src)
        self.assertNotIn("location.reload", js_src)
        # Privacy & multi-tab teardown guards
        self.assertIn("teardownNotifications", js_src)
        self.assertIn("session_ended", js_src)
        self.assertIn("data-admin-actor", js_src)
        self.assertIn('cache: "no-store"', js_src)

    def _assert_no_notification_exposure(self, client, label: str, paths=("/", "/billing/about")):
        for path in paths:
            resp = client.get(path)
            self.assertEqual(resp.status_code, 200, f"{label} GET {path}")
            html = resp.get_data(as_text=True)
            for forbidden in (
                "ait-admin-notif-bell",
                "ait-admin-notif-badge",
                "ait-admin-notif-panel",
                "ait-admin-notif-root",
                "ait-admin-notif-toasts",
                "admin_activity_notifications.js",
                "/admin/api/user-activity",
                "Recent User Activity",
            ):
                self.assertNotIn(forbidden, html, f"{label} leaked {forbidden} on {path}")

        feed_resp = client.get("/admin/api/user-activity?limit=25")
        self.assertEqual(feed_resp.status_code, 403, f"{label} feed endpoint must 403")
        self.assertIn("no-store", feed_resp.headers.get("Cache-Control", ""))
        self.assertNotIn("events", feed_resp.get_json() or {})

        mark_resp = client.post("/admin/api/user-activity/mark-read", json={"up_to_id": 1})
        self.assertEqual(mark_resp.status_code, 403, f"{label} mark-read must 403")

        settings_get = client.get("/admin/user-activity-notifications")
        self.assertIn(settings_get.status_code, (302, 403), f"{label} settings GET must block")
        self.assertNotIn("User Activity Notifications", settings_get.get_data(as_text=True))

        settings_post = client.post(
            "/admin/user-activity-notifications",
            data={"registration": "0", "login": "0", "enrolment": "0", "sound": "1"},
        )
        self.assertIn(settings_post.status_code, (302, 403), f"{label} settings POST must block")

    def test_08_strict_privacy_for_franchisees_programme_admins_controllers_auditors_and_stale_flags(self):
        from app.extensions import db
        from app.admin.user_activity_notifications import record_user_login

        # Create an activity event belonging to another user
        record_user_login(20, user_name="Sensitive Other User", session=db.session)

        # Create active Franchisee registration rows for Bill (FR-0001, PM) and Happiness (FR-0002, ProTrade)
        db.session.execute(
            text(
                """
                CREATE TEMP TABLE franchisee_registration (
                    id SERIAL PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    franchise_code VARCHAR(32) NOT NULL,
                    status VARCHAR(32) NOT NULL
                );
                INSERT INTO franchisee_registration (user_id, franchise_code, status)
                VALUES
                    (23, 'FR-0001', 'active'),
                    (24, 'FR-0002', 'active');
                """
            )
        )
        db.session.commit()

        # 1. Unauthenticated visitor
        self._assert_no_notification_exposure(self.app.test_client(), "unauthenticated")

        # 2. All non-platform-admin personas (including PM Franchisee Bill, PT Franchisee Happiness,
        #    ordinary PM/PT users, programme admins, controllers, auditors, and deactivated platform admin)
        personas = [
            ("ordinary_pm_user", 20, "regular@ait.test", "Ordinary Member", "user"),
            ("pm_franchisee_bill", 23, "bill@example.com", "Bill", "user"),
            ("pt_franchisee_happiness", 24, "happiness@ait.test", "Happiness", "user"),
            ("ordinary_pt_user", 25, "pt_user@ait.test", "ProTrade Ordinary User", "user"),
            ("programme_admin", 26, "prog_admin@ait.test", "Programme Admin Only", "admin"),
            ("controller", 27, "controller@ait.test", "Programme Controller", "controller"),
            ("auditor", 22, "auditor@ait.test", "Programme Auditor", "auditor"),
            ("deactivated_admin", 12, "inactive_admin@ait.test", "Inactive Admin", "admin"),
        ]
        for label, uid, email, name, role in personas:
            c = self.app.test_client()
            # Real login via /login
            r = c.post(
                "/login?next=/",
                data={"email": email, "password": "AdminPass123!" if uid == 12 else "UserPass123!"},
                follow_redirects=False,
            )
            self.assertIn(r.status_code, (301, 302), f"{label} login failed")
            with c.session_transaction() as sess:
                self.assertFalse(sess.get("is_admin"), f"{label} must never receive session is_admin=True")
                self.assertEqual(sess.get("role"), "user", f"{label} must receive session role='user'")
            self._assert_no_notification_exposure(c, label)

            # Defense-in-depth: even if stale/forged session['is_admin']=True and session['role']='admin'
            # exist in the cookie for any of these users, server MUST STILL deny everything!
            with c.session_transaction() as sess:
                sess["is_admin"] = True
                sess["role"] = "admin"
            self._assert_no_notification_exposure(c, f"{label}_with_stale_admin_flags")

        # 3. Authorised platform admin still works normally on Welcome and API
        admin_c = self.app.test_client()
        r_admin = admin_c.post(
            "/login?next=/",
            data={"email": "admin1@ait.test", "password": "AdminPass123!"},
            follow_redirects=False,
        )
        self.assertIn(r_admin.status_code, (301, 302))
        welcome_resp = admin_c.get("/")
        self.assertEqual(welcome_resp.status_code, 200)
        self.assertIn("no-store", welcome_resp.headers.get("Cache-Control", ""))
        welcome_html = welcome_resp.get_data(as_text=True)
        self.assertIn("ait-admin-notif-bell", welcome_html)
        self.assertIn('data-admin-actor="10"', welcome_html)
        self.assertIn("admin_activity_notifications.js", welcome_html)
        feed_json = admin_c.get("/admin/api/user-activity?limit=25").get_json()
        self.assertEqual(feed_json["admin_actor"], "10")
        self.assertTrue(any(ev["user_name"] == "Sensitive Other User" for ev in feed_json["events"]))

    def test_09_admin_logout_and_account_switch_to_bill_via_login_and_register_autologin(self):
        from app.extensions import db
        from app.admin.user_activity_notifications import record_user_login

        record_user_login(20, user_name="Private User Event", session=db.session)

        # Single browser client: Admin logs in -> sees notifications -> logs out -> Bill logs in
        browser = self.app.test_client()
        r_admin = browser.post(
            "/login?next=/",
            data={"email": "admin1@ait.test", "password": "AdminPass123!"},
            follow_redirects=False,
        )
        self.assertIn(r_admin.status_code, (301, 302))
        self.assertEqual(browser.get("/admin/api/user-activity").status_code, 200)
        self.assertIn("ait-admin-notif-bell", browser.get("/").get_data(as_text=True))

        # Logout clears session & sends no-store
        r_out = browser.post("/logout", follow_redirects=False)
        self.assertIn(r_out.status_code, (301, 302))
        self.assertIn("no-store", r_out.headers.get("Cache-Control", ""))
        self._assert_no_notification_exposure(browser, "after_admin_logout")

        # Bill (FR-0001) logs in in the same browser
        r_bill = browser.post(
            "/login?next=/",
            data={"email": "bill@example.com", "password": "UserPass123!"},
            follow_redirects=False,
        )
        self.assertIn(r_bill.status_code, (301, 302))
        with browser.session_transaction() as sess:
            self.assertFalse(sess.get("is_admin"))
            self.assertEqual(sess.get("role"), "user")
            self.assertEqual(sess.get("email"), "bill@example.com")
        self._assert_no_notification_exposure(browser, "bill_after_admin_logout_and_login")

        # Now test DIRECT account switch WITHOUT logout via /register existing-user auto-login!
        # (Previously left stale session['is_admin']=True and session['role']='admin' intact!)
        r_admin2 = browser.post(
            "/login?next=/",
            data={"email": "admin1@ait.test", "password": "AdminPass123!"},
            follow_redirects=False,
        )
        self.assertIn(r_admin2.status_code, (301, 302))
        self.assertEqual(browser.get("/admin/api/user-activity").status_code, 200)

        # Deliberately retain stale admin keys in cookie before /register existing-user auto-login!
        with browser.session_transaction() as sess:
            sess.pop("_user_id", None)
            sess["is_admin"] = True
            sess["role"] = "admin"
        r_reg_autologin = browser.post(
            "/register",
            data={
                "email": "bill@example.com",
                "full_name": "Bill",
                "password": "UserPass123!",
                "subject": "billing",
                "role": "user",
                "next": "/",
            },
            follow_redirects=False,
        )
        self.assertIn(r_reg_autologin.status_code, (301, 302))
        with browser.session_transaction() as sess:
            self.assertFalse(sess.get("is_admin"), "/register auto-login must purge stale is_admin")
            self.assertEqual(sess.get("role"), "user", "/register auto-login must reset stale role")
            self.assertEqual(sess.get("email"), "bill@example.com")
        self._assert_no_notification_exposure(browser, "bill_after_register_autologin_switch")


if __name__ == "__main__":
    unittest.main()
