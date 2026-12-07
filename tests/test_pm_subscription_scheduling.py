"""Focused verification for PM Automatic Monthly Subscription Scheduling.

Runs against isolated pg_temp tables cloned from verified local PostgreSQL (ait_local_db),
including Alembic migration franchise_client_001 inside pg_temp.

Covers Section 8 requirements:
- Scheduler endpoint authentication (503 unconfigured/short, 403 missing/wrong, 200 valid,
  no-store cache headers, secret never echoed).
- Disabled activation behaviour (both switches OFF) across cron endpoint, CLI, and Admin Dry Run.
- Dry-run preview while active (accurate projections with zero financial/state mutations).
- Scheduled daily sweep + manual Admin Run Due Renewals Now sharing one idempotent engine:
  commencement, renewal, insufficient balance, grace commencement & expiry, restoration,
  Commercial Franchisee 50% discount vs ordinary 100% tariff, and duplicate-run protection.
- Concurrent overlapping execution guard via PostgreSQL advisory lock across independent connections.
- Interrupted execution recovery & idempotent Franchisee client charge reconciliation during sweep
  with strict preservation of AIT Token Wallet and PM tenant ledgers.
- Admin monitoring card on /admin/pm-subscriptions and strict non-admin access denial.
"""
from __future__ import annotations

import json
import os
import unittest
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from dotenv import dotenv_values
from flask import Flask, g
from flask_login import LoginManager
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool
from werkzeug.security import generate_password_hash

ROOT = Path(__file__).resolve().parents[1]


class PMSubscriptionSchedulingTests(unittest.TestCase):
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
        from app.extensions import csrf, db, mail
        from app.admin import admin_bp
        from app.auth.routes import auth_bp
        from app.payments.routes import payment_bp
        from app.program_billing.routes import billing_bp
        from app.cli import register_cli
        from app.models.auth import User
        from app.admin.user_activity_notifications import is_authorised_platform_admin
        import app.admin.general.routes  # noqa: F401
        import app.program_billing.property_management  # noqa: F401

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "app" / "static"),
        )
        app.config.update(
            SECRET_KEY="test-secret-pm-scheduling",
            TESTING=True,
            WTF_CSRF_ENABLED=False,
            SQLALCHEMY_DATABASE_URI=self.db_url,
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
            SQLALCHEMY_ENGINE_OPTIONS={"poolclass": StaticPool},
            MAIL_SUPPRESS_SEND=True,
        )
        db.init_app(app)
        csrf.init_app(app)
        mail.init_app(app)
        lm = LoginManager()
        lm.init_app(app)

        @lm.user_loader
        def _load_user(uid):
            return db.session.get(User, int(uid))

        @app.before_request
        def _reset_login():
            g.pop("_login_user", None)

        app.url_build_error_handlers.append(lambda err, ep, vals: f"/stub/{ep}")

        @app.context_processor
        def _inject():
            return {
                "csrf_token": lambda: "test-csrf",
                "has_endpoint": lambda ep: ep in app.view_functions,
                "active_mode": None,
                "now": lambda: datetime.now(timezone.utc),
                "nav_live_programs": [],
                "nav_coming_soon": [],
                "is_platform_admin": is_authorised_platform_admin(),
            }

        @app.route("/welcome", endpoint="public_bp.welcome")
        def _welcome():
            return "welcome"

        @app.route("/contact", endpoint="public_bp.contact")
        def _contact():
            return "contact"

        @app.route("/paystack/start", endpoint="paystack_bp.paystack_start")
        def _paystack():
            return "paystack"

        app.register_blueprint(admin_bp)
        app.register_blueprint(auth_bp)
        app.register_blueprint(payment_bp)
        app.register_blueprint(billing_bp)
        register_cli(app)
        return app

    def setUp(self):
        from app.extensions import db
        from app.franchisees import set_franchise_programme_enabled

        self.app = self._build_app()
        self.ctx = self.app.app_context()
        self.ctx.push()

        db.session.execute(text("CREATE TEMP TABLE _sched_init (x INT)"))
        db.session.execute(text("DROP TABLE _sched_init"))
        db.session.execute(text("SET search_path TO pg_temp, public"))

        cloned_tables = (
            '"user"',
            "auth_approved_admin",
            "auth_subject",
            "user_enrollment",
            "ref_country_currency",
            "system_settings",
            "universal_signup_bonus",
            "universal_token_tariff",
            "ait_token_wallet",
            "ait_token_transaction",
            "ait_program_subscription",
            "ait_program_subscription_period",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
            "bil_municipal_statement",
            "bil_tenant",
            "bil_tenant_ledger",
        )
        for tbl in cloned_tables:
            clean = tbl.strip('"')
            if db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"public.{clean}"}).scalar():
                db.session.execute(text(f"CREATE TEMP TABLE {tbl} (LIKE public.{tbl} INCLUDING DEFAULTS)"))

        db.session.execute(text("CREATE TEMP SEQUENCE ait_franchisee_number_seq START WITH 1"))
        db.session.execute(
            text("""
                CREATE TEMP TABLE franchise_registration (
                    id SERIAL PRIMARY KEY,
                    email VARCHAR(254) NOT NULL,
                    user_id INTEGER,
                    status VARCHAR(16) NOT NULL DEFAULT 'Invited',
                    full_name VARCHAR(160),
                    cellphone VARCHAR(20),
                    occupation VARCHAR(160),
                    identity_ciphertext TEXT,
                    address_ciphertext TEXT,
                    identity_digest VARCHAR(64),
                    invitation_digest VARCHAR(64),
                    invitation_expires_at TIMESTAMPTZ,
                    invitation_sent_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    submitted_at TIMESTAMPTZ,
                    reviewed_at TIMESTAMPTZ,
                    created_by INTEGER NOT NULL,
                    reviewed_by INTEGER,
                    franchisee_number VARCHAR(32),
                    history JSON NOT NULL DEFAULT '[]'::json
                )
            """)
        )

        seq_tables = (
            "user",
            "auth_approved_admin",
            "user_enrollment",
            "universal_signup_bonus",
            "universal_token_tariff",
            "ait_token_wallet",
            "ait_token_transaction",
            "ait_program_subscription",
            "ait_program_subscription_period",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
            "bil_municipal_statement",
            "bil_tenant",
            "bil_tenant_ledger",
        )
        for t in seq_tables:
            if not db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"pg_temp.{t}"}).scalar():
                continue
            q = f'"{t}"' if t == "user" else t
            s = f"tmp_sc_{t}_seq"
            db.session.execute(text(f"CREATE TEMP SEQUENCE {s} START WITH 1"))
            db.session.execute(text(f"ALTER TABLE pg_temp.{q} ALTER COLUMN id SET DEFAULT nextval('pg_temp.{s}')"))
            if t in ("user", "ait_program_subscription", "ait_program_subscription_period"):
                db.session.execute(text(f"ALTER TABLE pg_temp.{q} ADD PRIMARY KEY (id)"))

        db.session.execute(
            text("""
                ALTER TABLE pg_temp.ait_token_wallet ADD CONSTRAINT uq_sc_wallet_uid UNIQUE (user_id);
                ALTER TABLE pg_temp.system_settings ADD CONSTRAINT pk_sc_ss PRIMARY KEY (key);
                ALTER TABLE pg_temp.universal_token_tariff ADD CONSTRAINT uq_sc_utt UNIQUE (program_slug, action_name);
                ALTER TABLE pg_temp.universal_signup_bonus ADD CONSTRAINT uq_sc_usb UNIQUE (program_slug);
                ALTER TABLE pg_temp.ait_program_subscription ADD CONSTRAINT uq_sc_sub_up UNIQUE (user_id, program_slug);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_sc_sp_sk UNIQUE (subscription_id, period_key);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_sc_sp_ref UNIQUE (period_reference);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_sc_sp_tx UNIQUE (wallet_transaction_id);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT ck_sc_sp_paid CHECK (
                    (is_paid = TRUE AND status = 'paid' AND wallet_transaction_id IS NOT NULL AND deducted_at IS NOT NULL)
                    OR (is_paid = FALSE AND status IN ('grace_period', 'suspended') AND wallet_transaction_id IS NULL)
                );
            """)
        )
        db.session.execute(text("SET search_path TO pg_temp"))
        db.session.commit()

        cfg = AlembicConfig(str(ROOT / "migrations" / "alembic.ini"))
        cfg.set_main_option("script_location", str(ROOT / "migrations"))
        cfg.attributes["connection"] = db.session.connection()
        cfg.attributes["skip_app_metadata"] = True
        alembic_command.upgrade(cfg, "franchise_client_001")
        db.session.commit()

        pw = generate_password_hash("TestPass123!")
        db.session.execute(
            text("""
                INSERT INTO ref_country_currency (alpha2, name, currency)
                VALUES ('ZA', 'South Africa', 'ZAR');

                INSERT INTO auth_subject (id, slug, name, is_active, commercial_mode, requires_price, billing_scope)
                VALUES (1, 'billing', 'Property Management', 1, 'free', 0, 'user');

                INSERT INTO universal_signup_bonus (program_slug, bonus_tokens)
                VALUES ('billing', 50);

                INSERT INTO universal_token_tariff (program_slug, action_name, base_token_cost)
                VALUES
                    ('billing', 'pm_basic_monthly_tokens', 50),
                    ('billing', 'pm_comprehensive_monthly_tokens', 75),
                    ('billing', 'pm_commercial_qualifying_clients', 3),
                    ('billing', 'pm_commercial_discount_pct', 50),
                    ('billing', 'pm_commercial_additional_rate_pct', 50),
                    ('billing', 'pm_minimum_topup_tokens', 50);

                INSERT INTO "user" (id, email, name, password_hash, is_active)
                VALUES
                    (1, 'admin@ait.test', 'Platform Admin', :pw, 1),
                    (10, 'bill@ait.test', 'Bill Franchisee', :pw, 1),
                    (11, 'ordinary@ait.test', 'Ordinary User', :pw, 1),
                    (12, 'shortfall@ait.test', 'Shortfall Manager', :pw, 1);

                INSERT INTO auth_approved_admin (email) VALUES ('admin@ait.test');

                INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency)
                VALUES
                    (10, 1, 'active', 'ZA', 'ZAR'),
                    (11, 1, 'active', 'ZA', 'ZAR'),
                    (12, 1, 'active', 'ZA', 'ZAR');

                INSERT INTO franchise_registration (
                    id, email, user_id, status, full_name, created_by, reviewed_by, franchisee_number
                )
                VALUES (1, 'bill@ait.test', 10, 'Approved', 'Bill Franchisee', 1, 1, 'FR-0001');
            """),
            {"pw": pw},
        )
        set_franchise_programme_enabled("billing", True, session=db.session)
        db.session.commit()

        self.client = self.app.test_client()

    def tearDown(self):
        from app.extensions import db

        try:
            db.session.rollback()
            db.session.remove()
            db.engine.dispose()
        finally:
            self.ctx.pop()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def _set_wallet(self, user_id: int, balance: str):
        from app.extensions import db

        updated = db.session.execute(
            text("UPDATE ait_token_wallet SET balance = :b WHERE user_id = :u"),
            {"b": Decimal(balance), "u": user_id},
        ).rowcount
        if not updated:
            db.session.execute(
                text("INSERT INTO ait_token_wallet (user_id, balance) VALUES (:u, :b)"),
                {"u": user_id, "b": Decimal(balance)},
            )
        db.session.commit()

    def _wallet_balance(self, user_id: int) -> Decimal:
        from app.extensions import db

        val = db.session.execute(
            text("SELECT balance FROM ait_token_wallet WHERE user_id = :u"),
            {"u": user_id},
        ).scalar()
        return Decimal(str(val or "0.00")).quantize(Decimal("0.01"))

    def _add_property(self, manager_id: int, name: str, owner_name: str, comprehensive: bool = False) -> int:
        from app.extensions import db

        pid = int(
            db.session.execute(
                text("""
                    INSERT INTO bil_property (name, manager_id, address, is_archived, onboarding_status)
                    VALUES (:n, :m, '1 Test St', FALSE, 'completed')
                    RETURNING id
                """),
                {"m": manager_id, "n": name},
            ).scalar_one()
        )
        id_num = f"ID-{manager_id}-{owner_name.upper().replace(' ', '-')}"
        oid = db.session.execute(
            text("SELECT id FROM bil_owner_identity WHERE created_by = :m AND identity_number = :num LIMIT 1"),
            {"m": manager_id, "num": id_num},
        ).scalar()
        if not oid:
            oid = int(
                db.session.execute(
                    text("""
                        INSERT INTO bil_owner_identity (identity_type, display_name, identity_number, created_by)
                        VALUES ('sa_id', :o, :num, :m)
                        RETURNING id
                    """),
                    {"m": manager_id, "o": owner_name, "num": id_num},
                ).scalar_one()
            )
        db.session.execute(
            text("""
                INSERT INTO bil_property_ownership (
                    property_id, owner_id, owner_name_snapshot, owner_type_snapshot, created_by, ownership_percentage
                )
                VALUES (:p, :o, :o_name, 'individual', :m, 100)
            """),
            {"p": pid, "o": int(oid), "o_name": owner_name, "m": manager_id},
        )
        if comprehensive:
            db.session.execute(
                text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p, :mn, 'Water', 'active')"),
                {"p": pid, "mn": f"MTR-{pid}"},
            )
        db.session.commit()
        return pid

    def _login_as(self, user_id: int, *, is_admin: bool = False):
        from app.extensions import db

        row = db.session.execute(text('SELECT email, name FROM "user" WHERE id = :u'), {"u": user_id}).mappings().one()
        with self.client.session_transaction() as sess:
            sess["_user_id"] = str(user_id)
            sess["_fresh"] = True
            sess["is_authenticated"] = True
            sess["user_id"] = user_id
            sess["email"] = row["email"]
            sess["user_name"] = row["name"]
            sess["is_admin"] = is_admin
            sess["role"] = "admin" if is_admin else "user"

    # ------------------------------------------------------------------
    # 1. Scheduler endpoint authentication & security headers
    # ------------------------------------------------------------------
    def test_01_cron_endpoint_auth_and_headers(self):
        secret = "ait-cron-super-secret-token-2026"

        # Unconfigured -> 503
        with patch.dict(os.environ, {"AIT_SUBSCRIPTION_CRON_SECRET": ""}, clear=False):
            self.app.config.pop("AIT_SUBSCRIPTION_CRON_SECRET", None)
            r503 = self.client.post("/payments/internal/cron/pm-subscriptions")
            self.assertEqual(r503.status_code, 503)
            self.assertIn("no-store", r503.headers.get("Cache-Control", ""))

            # Too short (<16 chars) -> 503
            self.app.config["AIT_SUBSCRIPTION_CRON_SECRET"] = "too-short"
            r503_short = self.client.post(
                "/payments/internal/cron/pm-subscriptions",
                headers={"X-AIT-Cron-Secret": "too-short"},
            )
            self.assertEqual(r503_short.status_code, 503)

            # Valid configured secret -> missing/wrong header gets 403
            self.app.config["AIT_SUBSCRIPTION_CRON_SECRET"] = secret
            r403_missing = self.client.post("/payments/internal/cron/pm-subscriptions")
            self.assertEqual(r403_missing.status_code, 403)
            self.assertIn("no-store", r403_missing.headers.get("Cache-Control", ""))

            r403_wrong = self.client.post(
                "/payments/internal/cron/pm-subscriptions",
                headers={"X-AIT-Cron-Secret": "wrong-secret-value-123456"},
            )
            self.assertEqual(r403_wrong.status_code, 403)

            # Correct header -> 200 and secret never echoed
            r200 = self.client.post(
                "/payments/internal/cron/pm-subscriptions",
                headers={"X-AIT-Cron-Secret": secret},
            )
            self.assertEqual(r200.status_code, 200)
            self.assertIn("no-store", r200.headers.get("Cache-Control", ""))
            self.assertNotIn(secret, r200.get_data(as_text=True))
            payload = r200.get_json()
            self.assertTrue(payload["ok"])
            self.assertFalse(payload["enabled"])
            self.assertEqual(payload["outcome"], "disabled")
            self.assertEqual(payload["trigger"], "scheduled")

    # ------------------------------------------------------------------
    # 2. Disabled activation protection (both switches OFF) across cron, CLI, Admin
    # ------------------------------------------------------------------
    def test_02_disabled_activation_safe_noop_and_dry_run(self):
        from app.extensions import db
        from app.program_subscriptions import get_pm_scheduling_status

        self._set_wallet(10, "300.00")
        self._set_wallet(11, "100.00")
        self._add_property(10, "Bill Unit A", "Client Alpha", comprehensive=False)
        self._add_property(11, "Ord Unit A", "Ord Owner", comprehensive=False)

        secret = "ait-cron-super-secret-token-2026"
        self.app.config["AIT_SUBSCRIPTION_CRON_SECRET"] = secret

        # Scheduled cron live call while OFF -> 0 deductions
        r1 = self.client.post(
            "/payments/internal/cron/pm-subscriptions",
            headers={"X-AIT-Cron-Secret": secret},
        )
        self.assertEqual(r1.status_code, 200)
        d1 = r1.get_json()
        self.assertFalse(d1["enabled"])
        self.assertEqual(d1["outcome"], "disabled")
        self.assertEqual(d1["paid"], 0)

        # Scheduled cron dry-run while OFF -> reports preview counts with 0 mutations
        r2 = self.client.post(
            "/payments/internal/cron/pm-subscriptions?dry_run=1",
            headers={"X-AIT-Cron-Secret": secret},
        )
        self.assertEqual(r2.status_code, 200)
        d2 = r2.get_json()
        self.assertFalse(d2["enabled"])
        self.assertTrue(d2["dry_run"])
        self.assertEqual(d2["outcome"], "dry_run_disabled")
        self.assertEqual(d2["preview_eligible_count"], 2)
        self.assertEqual(d2["preview_sufficient_count"], 2)

        # CLI --dry-run while OFF -> clean exit & zero mutations
        runner = self.app.test_cli_runner()
        cli_res = runner.invoke(args=["run-pm-subscriptions", "--dry-run"])
        self.assertEqual(cli_res.exit_code, 0, cli_res.output)
        self.assertIn("dry_run_disabled", cli_res.output)

        # Verify zero financial mutations across wallet, subscription periods, and Franchisee ledger
        self.assertEqual(self._wallet_balance(10), Decimal("300.00"))
        self.assertEqual(self._wallet_balance(11), Decimal("100.00"))
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM ait_program_subscription_period")).scalar(), 0)
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM ait_token_transaction")).scalar(), 0)
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM franchise_client_transaction")).scalar(), 0)

        status = get_pm_scheduling_status(app_config=self.app.config, session=db.session)
        self.assertFalse(status["pm_billing_enabled"])
        self.assertFalse(status["franchise_billing_enabled"])
        self.assertTrue(status["cron_secret_configured"])
        self.assertEqual(status["schedule_utc_cron"], "15 22 * * *")
        self.assertIsNotNone(status["last_run"])
        self.assertEqual(status["last_run"]["trigger"], "cli")
        self.assertEqual(status["last_run"]["outcome"], "dry_run_disabled")

    # ------------------------------------------------------------------
    # 3. Active billing Dry-Run Preview vs Live Scheduled Sweep + Franchisee Commercial Discount
    # ------------------------------------------------------------------
    def test_03_dry_run_and_scheduled_sweep_with_commercial_discount_and_idempotency(self):
        from app.extensions import db
        from app.program_subscriptions import (
            run_pm_monthly_subscription_sweep,
            set_pm_monthly_billing_enabled,
        )

        # Bill (active PM Franchisee FR-0001) manages 3 independent clients:
        # 2 Basic (50 each) + 1 Comprehensive (75) = 175 combined -> 50% Commercial discount = 87.50 tokens
        self._set_wallet(10, "200.00")
        self._add_property(10, "Bill Prop 1", "Owner One", comprehensive=False)
        self._add_property(10, "Bill Prop 2", "Owner Two", comprehensive=False)
        self._add_property(10, "Bill Prop 3", "Owner Three", comprehensive=True)

        # Ordinary user manages 3 independent Basic clients = 150.00 tokens (NO Commercial discount)
        self._set_wallet(11, "200.00")
        self._add_property(11, "Ord Prop 1", "Ord Owner A", comprehensive=False)
        self._add_property(11, "Ord Prop 2", "Ord Owner B", comprehensive=False)
        self._add_property(11, "Ord Prop 3", "Ord Owner C", comprehensive=False)

        # Shortfall manager has 1 Basic client (50 tokens) but only 10 tokens -> enters grace period
        self._set_wallet(12, "10.00")
        self._add_property(12, "Short Prop 1", "Short Owner", comprehensive=False)

        act_day = date(2026, 3, 15)
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=act_day, session=db.session)

        # 1) Dry-run preview on due date: predicts 2 paid, 1 insufficient/grace, ZERO mutations
        dry = run_pm_monthly_subscription_sweep(
            as_of_date=act_day,
            trigger="scheduled",
            dry_run=True,
            session=db.session,
        )
        self.assertTrue(dry["enabled"])
        self.assertTrue(dry["dry_run"])
        self.assertEqual(dry["outcome"], "dry_run")
        self.assertEqual(dry["examined"], 3)
        self.assertEqual(dry["paid"], 2)
        self.assertEqual(dry["insufficient_balance"], 1)
        self.assertEqual(dry["grace_period"], 1)
        self.assertEqual(dry["suspended"], 0)
        # Confirm zero mutations
        self.assertEqual(self._wallet_balance(10), Decimal("200.00"))
        self.assertEqual(self._wallet_balance(11), Decimal("200.00"))
        self.assertEqual(self._wallet_balance(12), Decimal("10.00"))
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM ait_program_subscription_period")).scalar(), 0)

        # 2) Live scheduled sweep on due date
        live = run_pm_monthly_subscription_sweep(
            as_of_date=act_day,
            trigger="scheduled",
            dry_run=False,
            session=db.session,
        )
        self.assertEqual(live["outcome"], "completed")
        self.assertEqual(live["examined"], 3)
        self.assertEqual(live["paid"], 2)
        self.assertEqual(live["insufficient_balance"], 1)
        self.assertEqual(live["grace_period"], 1)
        self.assertEqual(live["suspended"], 0)
        self.assertEqual(live["errors"], 0)

        # Commercial Franchisee paid 87.50 (200 - 87.50 = 112.50); Ordinary paid 150.00 (200 - 150 = 50.00);
        # Shortfall untouched (10.00, no partial deduction, no negative balance)
        self.assertEqual(self._wallet_balance(10), Decimal("112.50"))
        self.assertEqual(self._wallet_balance(11), Decimal("50.00"))
        self.assertEqual(self._wallet_balance(12), Decimal("10.00"))

        # 3) Immediate duplicate scheduled execution on same day -> 0 extra deductions
        dup = run_pm_monthly_subscription_sweep(
            as_of_date=act_day,
            trigger="scheduled",
            dry_run=False,
            session=db.session,
        )
        self.assertEqual(dup["paid"], 0)
        self.assertEqual(self._wallet_balance(10), Decimal("112.50"))
        self.assertEqual(self._wallet_balance(11), Decimal("50.00"))
        self.assertEqual(self._wallet_balance(12), Decimal("10.00"))

        # 4) After 7-day grace expires (day + 8 = 23 Mar 2026) -> shortfall user becomes suspended
        after_grace = run_pm_monthly_subscription_sweep(
            as_of_date=date(2026, 3, 23),
            trigger="scheduled",
            session=db.session,
        )
        self.assertEqual(after_grace["suspended"], 1)
        st12 = db.session.execute(
            text("SELECT status FROM ait_program_subscription WHERE user_id = 12")
        ).scalar()
        self.assertEqual(st12, "suspended")

        # 5) Top up shortfall manager to 60 tokens and run next daily sweep -> restored prospectively (1 cycle = 50)
        self._set_wallet(12, "60.00")
        restored = run_pm_monthly_subscription_sweep(
            as_of_date=date(2026, 3, 25),
            trigger="scheduled",
            session=db.session,
        )
        self.assertEqual(restored["paid"], 1)
        self.assertEqual(self._wallet_balance(12), Decimal("10.00"))
        sub12 = db.session.execute(
            text("SELECT status, anniversary_day, next_renewal_date FROM ait_program_subscription WHERE user_id = 12")
        ).mappings().one()
        self.assertEqual(sub12["status"], "active")
        self.assertEqual(int(sub12["anniversary_day"]), 25)
        self.assertEqual(sub12["next_renewal_date"], date(2026, 4, 25))

    # ------------------------------------------------------------------
    # 4. Concurrent overlapping scheduled & manual execution blocked by PostgreSQL advisory lock
    # ------------------------------------------------------------------
    def test_04_concurrent_overlapping_sweep_prevented_by_advisory_lock(self):
        from app.extensions import db
        from app.program_subscriptions import (
            SWEEP_ADVISORY_LOCK_KEY,
            set_pm_monthly_billing_enabled,
        )

        self._set_wallet(10, "200.00")
        self._add_property(10, "Lock Prop", "Lock Owner", comprehensive=False)
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 4, 1), session=db.session)

        secret = "ait-cron-super-secret-token-2026"
        self.app.config["AIT_SUBSCRIPTION_CRON_SECRET"] = secret

        # Hold PostgreSQL session advisory lock on a SECOND independent connection
        other_engine = create_engine(self.db_url)
        other_conn = other_engine.connect()
        try:
            got = other_conn.execute(
                text("SELECT pg_try_advisory_lock(hashtextextended(:k, 0))"),
                {"k": SWEEP_ADVISORY_LOCK_KEY},
            ).scalar()
            self.assertTrue(got, "Second connection should acquire advisory lock")

            # Scheduled cron endpoint sees lock held -> already_running, zero deductions
            r_cron = self.client.post(
                "/payments/internal/cron/pm-subscriptions",
                headers={"X-AIT-Cron-Secret": secret},
            )
            self.assertEqual(r_cron.status_code, 200)
            p_cron = r_cron.get_json()
            self.assertEqual(p_cron["outcome"], "already_running")
            self.assertTrue(p_cron["skipped_due_to_lock"])
            self.assertEqual(self._wallet_balance(10), Decimal("200.00"))

            # Manual Admin Run Due Renewals Now also blocked safely while lock held
            self._login_as(1, is_admin=True)
            r_admin = self.client.post(
                "/admin/pm-subscriptions",
                data={"action": "run_sweep"},
                follow_redirects=True,
            )
            self.assertEqual(r_admin.status_code, 200)
            self.assertIn("Duplicate execution prevented", r_admin.get_data(as_text=True))
            self.assertEqual(self._wallet_balance(10), Decimal("200.00"))
        finally:
            other_conn.execute(
                text("SELECT pg_advisory_unlock(hashtextextended(:k, 0))"),
                {"k": SWEEP_ADVISORY_LOCK_KEY},
            )
            other_conn.close()
            other_engine.dispose()

        # Once lock is released, scheduled sweep succeeds normally
        r_after = self.client.post(
            "/payments/internal/cron/pm-subscriptions",
            headers={"X-AIT-Cron-Secret": secret},
        )
        self.assertEqual(r_after.status_code, 200)
        p_after = r_after.get_json()
        self.assertEqual(p_after["outcome"], "completed")
        self.assertFalse(p_after["skipped_due_to_lock"])
        self.assertEqual(p_after["paid"], 1)
        self.assertEqual(self._wallet_balance(10), Decimal("150.00"))

    # ------------------------------------------------------------------
    # 5. Interrupted execution recovery & idempotent Franchisee client charge reconciliation
    # ------------------------------------------------------------------
    def test_05_interrupted_franchisee_charge_reconciliation_during_sweep(self):
        from app.extensions import db
        from app.franchise_client_billing import set_franchise_client_billing_enabled
        from app.program_subscriptions import (
            run_pm_monthly_subscription_sweep,
            set_pm_monthly_billing_enabled,
        )

        # Seed Franchisee Bill (FR-0001) with 3 independent clients (2 Basic @ 50, 1 Comprehensive @ 75)
        self._set_wallet(10, "300.00")
        self._add_property(10, "Rec Prop 1", "Client One", comprehensive=False)
        self._add_property(10, "Rec Prop 2", "Client Two", comprehensive=False)
        self._add_property(10, "Rec Prop 3", "Client Three", comprehensive=True)

        tenant_ledger_before = db.session.execute(text("SELECT COUNT(*) FROM bil_tenant_ledger")).scalar_one()

        act_day = date(2026, 3, 15)
        # Enable Franchisee client billing BEFORE payment so paid period is post-activation
        set_franchise_client_billing_enabled(
            True,
            actor_email="admin@ait.test",
            now_utc=datetime(2026, 3, 15, 20, 0, tzinfo=timezone.utc),
            session=db.session,
        )
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=act_day, session=db.session)

        # Simulate interrupted inline Franchisee posting during first sweep
        with patch("app.program_subscriptions._try_post_franchise_client_charges", side_effect=lambda res, sess: None), \
             patch("app.franchise_client_billing.reconcile_missing_franchise_client_charges", return_value={"enabled": True, "charges_posted": 0}):
            first = run_pm_monthly_subscription_sweep(
                as_of_date=act_day,
                now_utc=datetime(2026, 3, 15, 22, 15, tzinfo=timezone.utc),
                trigger="scheduled",
                session=db.session,
            )
            self.assertEqual(first["paid"], 1)

        # Confirm AIT wallet was charged 87.50, period is paid, but 0 Franchisee client charges posted yet
        self.assertEqual(self._wallet_balance(10), Decimal("212.50"))
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM franchise_client_transaction")).scalar(), 0)

        # Next daily sweep reconciles the interrupted Franchisee client charges idempotently
        recovery = run_pm_monthly_subscription_sweep(
            as_of_date=date(2026, 3, 16),
            now_utc=datetime(2026, 3, 16, 22, 15, tzinfo=timezone.utc),
            trigger="scheduled",
            session=db.session,
        )
        self.assertEqual(recovery["outcome"], "completed")
        self.assertEqual(recovery["paid"], 0)
        self.assertEqual(recovery["franchise_charges_reconciled"], 3)
        self.assertEqual(recovery["errors"], 0)

        # Verify exact client charges sum to full standard tariffs (50 + 50 + 75 = 175.00), NOT discounted 87.50
        total_client_debits = db.session.execute(
            text("SELECT COALESCE(SUM(debit_amount), 0) FROM franchise_client_transaction WHERE tx_type = 'monthly_charge'")
        ).scalar()
        self.assertEqual(Decimal(str(total_client_debits)).quantize(Decimal("0.01")), Decimal("175.00"))

        # Verify subsequent sweep creates ZERO duplicate client charges and leaves wallet + tenant ledger intact
        repeat = run_pm_monthly_subscription_sweep(
            as_of_date=date(2026, 3, 17),
            now_utc=datetime(2026, 3, 17, 22, 15, tzinfo=timezone.utc),
            trigger="scheduled",
            session=db.session,
        )
        self.assertEqual(repeat["franchise_charges_reconciled"], 0)
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM franchise_client_transaction")).scalar(), 3)
        self.assertEqual(self._wallet_balance(10), Decimal("212.50"))
        tenant_ledger_after = db.session.execute(text("SELECT COUNT(*) FROM bil_tenant_ledger")).scalar_one()
        self.assertEqual(tenant_ledger_after, tenant_ledger_before)

    # ------------------------------------------------------------------
    # 6. Admin monitoring workspace (/admin/pm-subscriptions) & non-admin denial
    # ------------------------------------------------------------------
    def test_06_admin_monitoring_panel_and_non_admin_access_denial(self):
        self.app.config["AIT_SUBSCRIPTION_CRON_SECRET"] = "ait-cron-super-secret-token-2026"
        self._set_wallet(10, "100.00")
        self._add_property(10, "Admin View Prop", "Admin View Owner", comprehensive=False)

        # Non-admin / Franchisee (Bill) is denied access to /admin/pm-subscriptions (GET & POST)
        self._login_as(10)
        r_bill_get = self.client.get("/admin/pm-subscriptions")
        self.assertIn(r_bill_get.status_code, (302, 403))

        r_bill_post = self.client.post("/admin/pm-subscriptions", data={"action": "dry_run"})
        self.assertEqual(r_bill_post.status_code, 403)

        # Authorised platform admin views scheduling status & runs Dry Run Preview safely while OFF
        self._login_as(1, is_admin=True)
        r_get = self.client.get("/admin/pm-subscriptions")
        self.assertEqual(r_get.status_code, 200)
        html = r_get.get_data(as_text=True)
        self.assertIn("pm-sub-scheduling-status", html)
        self.assertIn("00:15 SAST (daily)", html)
        self.assertIn("22:15 UTC (preceding day)", html)
        self.assertIn("15 22 * * *", html)
        self.assertIn("Cron Endpoint Secret: Configured", html)
        self.assertIn("Franchisee Client Billing: OFF", html)
        self.assertIn("Dry Run Preview", html)
        self.assertNotIn("ait-cron-super-secret-token-2026", html)

        # Trigger Dry Run Preview via Admin button
        r_dry = self.client.post(
            "/admin/pm-subscriptions",
            data={"action": "dry_run"},
            follow_redirects=True,
        )
        self.assertEqual(r_dry.status_code, 200)
        dry_html = r_dry.get_data(as_text=True)
        self.assertIn("Dry Run complete", dry_html)
        self.assertIn("Last Execution (Manual (Admin))", dry_html)
        self.assertIn("Dry Run — Activation OFF", dry_html)
        self.assertEqual(self._wallet_balance(10), Decimal("100.00"))

        # Verify native Render Cron CLI execution (without HTTP cron secret) reflects cleanly in Admin monitoring
        with patch.dict(os.environ, {"AIT_SUBSCRIPTION_CRON_SECRET": ""}, clear=False):
            self.app.config.pop("AIT_SUBSCRIPTION_CRON_SECRET", None)
            runner = self.app.test_cli_runner()
            cli_live_off = runner.invoke(args=["run-pm-subscriptions"])
            self.assertEqual(cli_live_off.exit_code, 0, cli_live_off.output)
            self.assertIn("'outcome': 'disabled'", cli_live_off.output)

            r_after_cli = self.client.get("/admin/pm-subscriptions")
            self.assertEqual(r_after_cli.status_code, 200)
            cli_html = r_after_cli.get_data(as_text=True)
            self.assertIn("ait-subscription-scheduler", cli_html)
            self.assertIn("flask run-pm-subscriptions", cli_html)
            self.assertIn("HTTP Cron Endpoint: Disabled (Native CLI)", cli_html)
            self.assertIn("Last Execution (Native CLI (Render Cron))", cli_html)
            self.assertIn("Skipped — Activation OFF", cli_html)
            self.assertEqual(self._wallet_balance(10), Decimal("100.00"))


if __name__ == "__main__":
    unittest.main()
