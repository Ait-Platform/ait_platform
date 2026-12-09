"""Focused verification for ProTrade Stage 6 — Shared Automatic Subscription Scheduler.

Runs against isolated pg_temp tables cloned from verified local PostgreSQL (ait_local_db),
including Alembic migrations franchise_client_001, protrade_business_identity_023, and
protrade_subscription_documents_024 inside pg_temp.

Covers all Stage 6 requirements:
1. Shared multi-programme scheduler dispatcher (PM `billing` + PT `mechanic` via registry).
2. `flask run-programme-subscriptions` CLI with `--dry-run` (and optional `--programme`),
   plus preservation of `flask run-pm-subscriptions`.
3. Independent programme activation controls, independent Franchisee Client Billing switches,
   and independent execution statistics per programme.
4. Independent PostgreSQL advisory locks (holding one programme's lock never blocks the other).
5. Bi-directional failure isolation and transaction boundary rollback (a PT failure or DB error
   never aborts PM, and a PM failure never aborts PT).
6. Missing PT migrations (`protrade_business` / `business_id` / `token_transaction_id NOT NULL`)
   cannot interfere with PM execution in live or `--dry-run` mode.
7. Connected PT Admin scheduler monitoring interface (`/admin/pt-subscriptions`) displaying
   shared Render Cron metadata and live/dry-run CLI execution outcomes.
"""
from __future__ import annotations

import json
import os
import unittest
from datetime import date, datetime, timezone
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


class ProTradeStage6SchedulerTests(unittest.TestCase):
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
        from app.cli import register_cli
        from app.models.auth import User
        from app.admin.user_activity_notifications import is_authorised_platform_admin
        import app.admin.general.routes  # noqa: F401

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "app" / "static"),
        )
        app.config.update(
            SECRET_KEY="test-secret-pt-stage6-scheduler",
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

        app.register_blueprint(admin_bp)
        app.register_blueprint(auth_bp)
        register_cli(app)
        return app

    def setUp(self):
        from app.extensions import db
        from app.franchisees import set_franchise_programme_enabled

        self.app = self._build_app()
        self.ctx = self.app.app_context()
        self.ctx.push()

        db.session.execute(text("CREATE TEMP TABLE _s6_init (x INT)"))
        db.session.execute(text("DROP TABLE _s6_init"))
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
            "mech_shops",
            "protrade_document",
        )
        for tbl in cloned_tables:
            clean = tbl.strip('"')
            if db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"public.{clean}"}).scalar():
                db.session.execute(text(f"CREATE TEMP TABLE {tbl} (LIKE public.{tbl} INCLUDING DEFAULTS)"))

        if not db.session.execute(text("SELECT to_regclass('pg_temp.protrade_document')")).scalar():
            db.session.execute(
                text("""
                    CREATE TEMP TABLE protrade_document (
                        id SERIAL PRIMARY KEY,
                        user_id INTEGER NOT NULL,
                        shop_id INTEGER,
                        debtor_id INTEGER,
                        kind VARCHAR(32) NOT NULL,
                        document_key VARCHAR(120) NOT NULL,
                        tokens INTEGER NOT NULL DEFAULT 0,
                        token_transaction_id INTEGER NOT NULL,
                        snapshot JSON NOT NULL DEFAULT '{}'::json,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                    )
                """)
            )

        # Strip migration-added columns if public already has them so migrations run cleanly in pg_temp
        for stmt in (
            "ALTER TABLE pg_temp.mech_shops DROP COLUMN IF EXISTS business_id",
            "ALTER TABLE pg_temp.protrade_document ALTER COLUMN token_transaction_id SET NOT NULL",
        ):
            try:
                with db.session.begin_nested():
                    db.session.execute(text(stmt))
            except Exception:
                pass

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
            "mech_shops",
            "protrade_document",
        )
        for t in seq_tables:
            if not db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"pg_temp.{t}"}).scalar():
                continue
            q = f'"{t}"' if t == "user" else t
            s = f"tmp_s6_{t}_seq"
            db.session.execute(text(f"CREATE TEMP SEQUENCE {s} START WITH 1"))
            db.session.execute(text(f"ALTER TABLE pg_temp.{q} ALTER COLUMN id SET DEFAULT nextval('pg_temp.{s}')"))
            if t in ("user", "ait_program_subscription", "ait_program_subscription_period", "mech_shops"):
                db.session.execute(text(f"ALTER TABLE pg_temp.{q} ADD PRIMARY KEY (id)"))

        db.session.execute(
            text("""
                ALTER TABLE pg_temp.ait_token_wallet ADD CONSTRAINT uq_s6_wallet_uid UNIQUE (user_id);
                ALTER TABLE pg_temp.system_settings ADD CONSTRAINT pk_s6_ss PRIMARY KEY (key);
                ALTER TABLE pg_temp.universal_token_tariff ADD CONSTRAINT uq_s6_utt UNIQUE (program_slug, action_name);
                ALTER TABLE pg_temp.universal_signup_bonus ADD CONSTRAINT uq_s6_usb UNIQUE (program_slug);
                ALTER TABLE pg_temp.ait_program_subscription ADD CONSTRAINT uq_s6_sub_up UNIQUE (user_id, program_slug);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_s6_sp_sk UNIQUE (subscription_id, period_key);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_s6_sp_ref UNIQUE (period_reference);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_s6_sp_tx UNIQUE (wallet_transaction_id);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT ck_s6_sp_paid CHECK (
                    (is_paid = TRUE AND status = 'paid' AND wallet_transaction_id IS NOT NULL AND deducted_at IS NOT NULL)
                    OR (is_paid = FALSE AND status IN ('grace_period', 'suspended') AND wallet_transaction_id IS NULL)
                );
            """)
        )
        db.session.execute(text("CREATE TEMP TABLE alembic_version (version_num VARCHAR(64) NOT NULL PRIMARY KEY)"))
        db.session.execute(text("SET search_path TO pg_temp"))
        db.session.commit()

        cfg = AlembicConfig(str(ROOT / "migrations" / "alembic.ini"))
        cfg.set_main_option("script_location", str(ROOT / "migrations"))
        cfg.attributes["connection"] = db.session.connection()
        cfg.attributes["skip_app_metadata"] = True
        alembic_command.upgrade(cfg, "franchise_client_001")
        alembic_command.stamp(cfg, "protrade_output_email_022")
        alembic_command.upgrade(cfg, "protrade_subscription_documents_024")
        db.session.commit()

        pw = generate_password_hash("TestPass123!")
        db.session.execute(
            text("""
                INSERT INTO ref_country_currency (alpha2, name, currency)
                VALUES ('ZA', 'South Africa', 'ZAR');

                INSERT INTO auth_subject (id, slug, name, is_active, commercial_mode, requires_price, billing_scope)
                VALUES
                    (1, 'billing', 'Property Management', 1, 'free', 0, 'user'),
                    (2, 'mechanic', 'ProTrade', 1, 'free', 0, 'user');

                INSERT INTO universal_signup_bonus (program_slug, bonus_tokens)
                VALUES ('billing', 50), ('mechanic', 50);

                INSERT INTO universal_token_tariff (program_slug, action_name, base_token_cost)
                VALUES
                    ('billing', 'pm_basic_monthly_tokens', 50),
                    ('billing', 'pm_comprehensive_monthly_tokens', 75),
                    ('billing', 'pm_commercial_qualifying_clients', 3),
                    ('billing', 'pm_commercial_discount_pct', 50),
                    ('billing', 'pm_commercial_additional_rate_pct', 50),
                    ('billing', 'pm_minimum_topup_tokens', 50),
                    ('mechanic', 'pt_basic_monthly_tokens', 50),
                    ('mechanic', 'pt_comprehensive_monthly_tokens', 75),
                    ('mechanic', 'pt_commercial_qualifying_clients', 3),
                    ('mechanic', 'pt_commercial_discount_pct', 50),
                    ('mechanic', 'pt_minimum_topup_tokens', 50);

                INSERT INTO "user" (id, email, name, password_hash, is_active)
                VALUES
                    (1, 'admin@ait.test', 'Platform Admin', :pw, 1),
                    (10, 'bill@ait.test', 'Bill PM Franchisee', :pw, 1),
                    (20, 'happiness@ait.test', 'Happiness PT Franchisee', :pw, 1),
                    (21, 'ordinary_pt@ait.test', 'Ordinary PT User', :pw, 1),
                    (22, 'shortfall_pt@ait.test', 'Shortfall PT User', :pw, 1);

                INSERT INTO auth_approved_admin (email) VALUES ('admin@ait.test');

                INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency)
                VALUES
                    (10, 1, 'active', 'ZA', 'ZAR'),
                    (20, 2, 'active', 'ZA', 'ZAR'),
                    (21, 2, 'active', 'ZA', 'ZAR'),
                    (22, 2, 'active', 'ZA', 'ZAR');

                INSERT INTO franchise_registration (
                    id, email, user_id, status, full_name, created_by, reviewed_by, franchisee_number
                )
                VALUES
                    (1, 'bill@ait.test', 10, 'Approved', 'Bill PM Franchisee', 1, 1, 'FR-0001'),
                    (2, 'happiness@ait.test', 20, 'Approved', 'Happiness PT Franchisee', 1, 1, 'FR-0002');
            """),
            {"pw": pw},
        )
        set_franchise_programme_enabled("billing", True, session=db.session)
        set_franchise_programme_enabled("mechanic", True, session=db.session)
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

    def _add_pm_property(self, manager_id: int, name: str, owner_name: str, comprehensive: bool = False) -> int:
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

    def _add_pt_business(self, user_id: int, biz_name: str, trade: str = "carpentry") -> int:
        from app.extensions import db

        bid = int(
            db.session.execute(
                text("""
                    INSERT INTO protrade_business (user_id, business_name, is_archived)
                    VALUES (:u, :n, FALSE)
                    RETURNING id
                """),
                {"u": user_id, "n": biz_name},
            ).scalar_one()
        )
        db.session.execute(
            text("""
                INSERT INTO mech_shops (user_id, business_name, trade, onboarding_status, business_id)
                VALUES (:u, :n, :tr, 'active', :b)
            """),
            {"u": user_id, "n": f"{biz_name} Shop", "tr": trade, "b": bid},
        )
        db.session.commit()
        return bid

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
    # 1. Safe OFF behaviour, --dry-run, and backwards-compatible PM CLI
    # ------------------------------------------------------------------
    def test_01_shared_cli_safe_off_dry_run_and_pm_cli_preserved(self):
        from app.extensions import db
        from app.program_subscriptions import (
            get_pm_scheduling_status,
            get_pt_scheduling_status,
            registered_subscription_programmes,
        )

        self.assertEqual(registered_subscription_programmes(), ("billing", "mechanic"))

        self._set_wallet(10, "300.00")
        self._set_wallet(20, "300.00")
        self._add_pm_property(10, "PM Unit 1", "PM Owner 1")
        self._add_pt_business(20, "PT Biz 1", trade="plumbing")

        runner = self.app.test_cli_runner()

        # 0) Before any shared CLI run: implementation ready, Render update pending, NOT yet verified!
        pt_pre = get_pt_scheduling_status(app_config=self.app.config, session=db.session)
        self.assertTrue(pt_pre["automatic_scheduler_implemented"])
        self.assertTrue(pt_pre["render_configuration_pending"])
        self.assertFalse(pt_pre["automatic_scheduler_verified"])
        self.assertEqual(pt_pre["automatic_scheduler_state"], "pending_render_verification")
        self.assertIn("Render Update Pending", pt_pre["automatic_scheduler_status_label"])

        # 0b) Unified CLI --dry-run while OFF does NOT mark live execution verified!
        res_dry_pre = runner.invoke(args=["run-programme-subscriptions", "--dry-run"])
        self.assertEqual(res_dry_pre.exit_code, 0, res_dry_pre.output)
        self.assertFalse(get_pt_scheduling_status(session=db.session)["automatic_scheduler_verified"])
        self.assertTrue(get_pt_scheduling_status(session=db.session)["render_configuration_pending"])

        # 1) Unified CLI while ALL switches are OFF -> safe skip, exit 0, zero mutations, AND verifies live shared CLI execution!
        res_off = runner.invoke(args=["run-programme-subscriptions"])
        self.assertEqual(res_off.exit_code, 0, res_off.output)
        self.assertIn("PROGRAMME[billing]:", res_off.output)
        self.assertIn("PROGRAMME[mechanic]:", res_off.output)
        self.assertIn("'outcome': 'disabled'", res_off.output)

        pm_st = get_pm_scheduling_status(app_config=self.app.config, session=db.session)
        pt_st = get_pt_scheduling_status(app_config=self.app.config, session=db.session)
        self.assertFalse(pm_st["pm_billing_enabled"])
        self.assertFalse(pm_st["franchise_billing_enabled"])
        self.assertFalse(pt_st["pt_billing_enabled"])
        self.assertFalse(pt_st["franchise_billing_enabled"])
        self.assertTrue(pt_st["automatic_scheduler_implemented"])
        self.assertFalse(pt_st["render_configuration_pending"])
        self.assertTrue(pt_st["automatic_scheduler_verified"])
        self.assertTrue(pt_st["automatic_scheduler_connected"])
        self.assertEqual(pt_st["automatic_scheduler_state"], "verified")
        self.assertEqual(pt_st["scheduler_command"], "flask run-programme-subscriptions")
        self.assertEqual(pm_st["last_run"]["trigger"], "cli")
        self.assertEqual(pm_st["last_run"]["outcome"], "disabled")
        self.assertEqual(pt_st["last_run"]["trigger"], "cli")
        self.assertEqual(pt_st["last_run"]["outcome"], "disabled")

        # 2) Subsequent CLI --dry-run while OFF preserves verified shared CLI timestamp, zero mutations
        res_dry = runner.invoke(args=["run-programme-subscriptions", "--dry-run"])
        self.assertEqual(res_dry.exit_code, 0, res_dry.output)
        self.assertIn("dry_run_disabled", res_dry.output)
        self.assertEqual(get_pm_scheduling_status(session=db.session)["last_run"]["outcome"], "dry_run_disabled")
        pt_after_dry = get_pt_scheduling_status(session=db.session)
        self.assertEqual(pt_after_dry["last_run"]["outcome"], "dry_run_disabled")
        self.assertTrue(pt_after_dry["automatic_scheduler_verified"])

        # 3) Legacy PM CLI preserved 100% — touches ONLY PM status, NOT PT status!
        res_pm = runner.invoke(args=["run-pm-subscriptions"])
        self.assertEqual(res_pm.exit_code, 0, res_pm.output)
        self.assertIn("OK: run-pm-subscriptions", res_pm.output)
        self.assertEqual(get_pm_scheduling_status(session=db.session)["last_run"]["outcome"], "disabled")
        self.assertEqual(get_pt_scheduling_status(session=db.session)["last_run"]["outcome"], "dry_run_disabled")

        # 4) Unknown --programme rejected cleanly
        res_bad = runner.invoke(args=["run-programme-subscriptions", "--programme", "nonexistent"])
        self.assertNotEqual(res_bad.exit_code, 0)
        self.assertIn("Unregistered subscription programme", res_bad.output)

        # Confirm zero wallet/period/ledger mutations across all safe runs
        self.assertEqual(self._wallet_balance(10), Decimal("300.00"))
        self.assertEqual(self._wallet_balance(20), Decimal("300.00"))
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM ait_program_subscription_period")).scalar(), 0)
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM ait_token_transaction")).scalar(), 0)
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM franchise_client_transaction")).scalar(), 0)

        # Verify app/__init__.py registers both CLI commands on create_app()
        init_src = (ROOT / "app" / "__init__.py").read_text(encoding="utf-8")
        self.assertIn('@app.cli.command("run-pm-subscriptions")', init_src)
        self.assertIn('@app.cli.command("run-programme-subscriptions")', init_src)

    # ------------------------------------------------------------------
    # 2. Independent activation controls, Franchisee reconciliation & PT Admin UI
    # ------------------------------------------------------------------
    def test_02_independent_activation_reconciliation_and_pt_admin_monitoring(self):
        from app.extensions import db
        from app.franchise_client_billing import (
            set_franchise_client_billing_enabled,
            set_pt_franchise_client_billing_enabled,
        )
        from app.program_subscriptions import (
            run_all_programme_subscription_sweeps,
            set_pm_monthly_billing_enabled,
            set_pt_monthly_billing_enabled,
        )

        # PM user (Bill, FR-0001): 1 Basic property = 50.00
        self._set_wallet(10, "300.00")
        self._add_pm_property(10, "Bill PM Prop", "PM Client Alpha")

        # PT Franchisee (Happiness, FR-0002): 3 businesses (2 Basic + 1 Comp BOQ) = 175.00 std -> 50% = 87.50 AIT
        self._set_wallet(20, "300.00")
        self._add_pt_business(20, "H Biz 1", trade="carpentry")
        self._add_pt_business(20, "H Biz 2", trade="painting")
        self._add_pt_business(20, "H Biz 3 BOQ", trade="boq")

        # Ordinary PT user (uid=21): 1 Basic = 50.00
        self._set_wallet(21, "100.00")
        self._add_pt_business(21, "Ord PT Biz", trade="plumbing")

        # Shortfall PT user (uid=22): 1 Basic = 50.00, wallet 10.00 -> enters grace period
        self._set_wallet(22, "10.00")
        self._add_pt_business(22, "Shortfall PT Biz", trade="mechanic")

        day1 = date(2026, 8, 1)
        now1 = datetime(2026, 8, 1, 22, 15, tzinfo=timezone.utc)

        # Step A: PM ON (plus PM Franchisee Client Billing ON), PT OFF -> ONLY PM renews!
        set_franchise_client_billing_enabled(True, actor_email="admin@ait.test", now_utc=datetime(2026, 8, 1, 20, 0, tzinfo=timezone.utc), session=db.session)
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=day1, session=db.session)

        r_pm_only = run_all_programme_subscription_sweeps(
            as_of_date=day1, now_utc=now1, trigger="cli", dry_run=False, session=db.session
        )
        self.assertEqual(r_pm_only["errors"], 0)
        self.assertEqual(r_pm_only["programmes"]["billing"]["outcome"], "completed")
        self.assertEqual(r_pm_only["programmes"]["billing"]["paid"], 1)
        self.assertEqual(r_pm_only["programmes"]["mechanic"]["outcome"], "disabled")
        self.assertEqual(r_pm_only["programmes"]["mechanic"]["paid"], 0)
        self.assertEqual(self._wallet_balance(10), Decimal("250.00"))
        self.assertEqual(self._wallet_balance(20), Decimal("300.00"))
        self.assertEqual(self._wallet_balance(21), Decimal("100.00"))

        # Step B: Now turn PM OFF and turn PT ON (plus PT Franchisee Client Billing ON)
        set_pm_monthly_billing_enabled(False, actor_email="admin@ait.test", as_of_date=day1, session=db.session)
        set_pt_franchise_client_billing_enabled(True, actor_email="admin@ait.test", now_utc=datetime(2026, 8, 1, 21, 0, tzinfo=timezone.utc), session=db.session)
        set_pt_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=day1, session=db.session)

        # First run dry-run across both: PM dry_run_disabled, PT predicts 2 paid + 1 grace, ZERO mutations!
        r_dry = run_all_programme_subscription_sweeps(
            as_of_date=day1, now_utc=now1, trigger="cli", dry_run=True, session=db.session
        )
        self.assertEqual(r_dry["programmes"]["billing"]["outcome"], "dry_run_disabled")
        self.assertEqual(r_dry["programmes"]["mechanic"]["outcome"], "dry_run")
        self.assertEqual(r_dry["programmes"]["mechanic"]["paid"], 2)
        self.assertEqual(r_dry["programmes"]["mechanic"]["grace_period"], 1)
        self.assertEqual(self._wallet_balance(20), Decimal("300.00"))
        self.assertEqual(self._wallet_balance(21), Decimal("100.00"))

        # Now run live via shared dispatcher -> PT renews & posts 3 Franchisee client charges (175.00 std); PM disabled!
        r_pt_only = run_all_programme_subscription_sweeps(
            as_of_date=day1, now_utc=now1, trigger="cli", dry_run=False, session=db.session
        )
        self.assertEqual(r_pt_only["errors"], 0)
        self.assertEqual(r_pt_only["programmes"]["billing"]["outcome"], "disabled")
        self.assertEqual(r_pt_only["programmes"]["mechanic"]["outcome"], "completed")
        self.assertEqual(r_pt_only["programmes"]["mechanic"]["examined"], 3)
        self.assertEqual(r_pt_only["programmes"]["mechanic"]["paid"], 2)
        self.assertEqual(r_pt_only["programmes"]["mechanic"]["insufficient_balance"], 1)
        self.assertEqual(r_pt_only["programmes"]["mechanic"]["grace_period"], 1)
        self.assertEqual(r_pt_only["programmes"]["mechanic"]["franchise_charges_reconciled"], 3)

        self.assertEqual(self._wallet_balance(10), Decimal("250.00"))  # PM untouched
        self.assertEqual(self._wallet_balance(20), Decimal("212.50"))  # 300 - 87.50
        self.assertEqual(self._wallet_balance(21), Decimal("50.00"))   # 100 - 50.00
        self.assertEqual(self._wallet_balance(22), Decimal("10.00"))   # untouched, grace period

        pt_fc_sum = db.session.execute(
            text("""
                SELECT COALESCE(SUM(t.debit_amount), 0)
                  FROM franchise_client_transaction t
                  JOIN franchise_client_account a ON a.id = t.client_account_id
                 WHERE a.program_slug = 'mechanic' AND t.tx_type = 'monthly_charge'
            """)
        ).scalar()
        self.assertEqual(Decimal(str(pt_fc_sum)).quantize(Decimal("0.01")), Decimal("175.00"))

        # Immediate repeat run on same day is 100% idempotent (0 extra deductions, 0 extra client charges)
        r_dup = run_all_programme_subscription_sweeps(
            as_of_date=day1, now_utc=now1, trigger="cli", dry_run=False, session=db.session
        )
        self.assertEqual(r_dup["paid"], 0)
        self.assertEqual(r_dup["franchise_charges_reconciled"], 0)
        self.assertEqual(self._wallet_balance(20), Decimal("212.50"))

        # Step C: Verify connected PT Admin scheduler monitoring reflects the native CLI execution!
        self._login_as(1, is_admin=True)
        resp = self.client.get("/admin/pt-subscriptions")
        self.assertEqual(resp.status_code, 200)
        html = resp.get_data(as_text=True)
        self.assertIn("pt-sub-scheduling-status", html)
        self.assertIn("ait-subscription-scheduler", html)
        self.assertIn("flask run-programme-subscriptions", html)
        self.assertIn("Verified — Shared Render Cron Active", html)
        self.assertIn("00:15 SAST (daily)", html)
        self.assertIn("15 22 * * *", html)
        self.assertIn("Last Execution (Native CLI (Render Cron))", html)
        self.assertIn("Completed", html)

    # ------------------------------------------------------------------
    # 3. Bi-directional failure isolation & independent PostgreSQL advisory locks
    # ------------------------------------------------------------------
    def test_03_failure_isolation_and_independent_advisory_locks(self):
        from app.extensions import db
        from app.program_subscriptions import (
            PT_SWEEP_ADVISORY_LOCK_KEY,
            SWEEP_ADVISORY_LOCK_KEY,
            get_pm_scheduling_status,
            get_pt_scheduling_status,
            run_all_programme_subscription_sweeps,
            run_programme_monthly_subscription_sweep,
            set_pm_monthly_billing_enabled,
            set_pt_monthly_billing_enabled,
        )

        self._set_wallet(10, "300.00")
        self._add_pm_property(10, "Iso PM Prop", "Iso PM Owner")

        self._set_wallet(21, "300.00")
        self._add_pt_business(21, "Iso PT Biz", trade="carpentry")

        day1 = date(2027, 1, 1)
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=day1, session=db.session)
        set_pt_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=day1, session=db.session)

        # A) Simulated catastrophic PT failure (including an aborted SQL statement!) MUST NOT abort PM!
        real_sweep = run_programme_monthly_subscription_sweep

        def _fail_pt(slug, **kw):
            if slug == "mechanic":
                # Poison the SQL transaction before raising to prove rollback isolation!
                try:
                    db.session.execute(text("SELECT 1 FROM nonexistent_pt_boom_table"))
                except Exception:
                    raise RuntimeError("Simulated PT DB failure")
            return real_sweep(slug, **kw)

        with patch("app.program_subscriptions.run_programme_monthly_subscription_sweep", side_effect=_fail_pt):
            res_a = run_all_programme_subscription_sweeps(as_of_date=day1, trigger="cli", session=db.session)

        self.assertEqual(res_a["outcome"], "completed_with_errors")
        self.assertEqual(res_a["failed_programmes"], ["mechanic"])
        self.assertEqual(res_a["programmes"]["billing"]["outcome"], "completed")
        self.assertEqual(res_a["programmes"]["billing"]["paid"], 1)
        self.assertEqual(res_a["programmes"]["billing"]["errors"], 0)
        self.assertEqual(res_a["programmes"]["mechanic"]["outcome"], "completed_with_errors")
        self.assertEqual(res_a["programmes"]["mechanic"]["errors"], 1)
        self.assertEqual(self._wallet_balance(10), Decimal("250.00"))  # PM succeeded!
        self.assertEqual(self._wallet_balance(21), Decimal("300.00"))  # PT untouched!
        self.assertEqual(get_pm_scheduling_status(session=db.session)["last_run"]["outcome"], "completed")
        self.assertEqual(get_pt_scheduling_status(session=db.session)["last_run"]["outcome"], "completed_with_errors")

        # B) Simulated PM failure MUST NOT abort PT!
        def _fail_pm(slug, **kw):
            if slug == "billing":
                raise RuntimeError("Simulated PM failure")
            return real_sweep(slug, **kw)

        with patch("app.program_subscriptions.run_programme_monthly_subscription_sweep", side_effect=_fail_pm):
            res_b = run_all_programme_subscription_sweeps(as_of_date=day1, trigger="cli", session=db.session)

        self.assertEqual(res_b["outcome"], "completed_with_errors")
        self.assertEqual(res_b["failed_programmes"], ["billing"])
        self.assertEqual(res_b["programmes"]["billing"]["outcome"], "completed_with_errors")
        self.assertEqual(res_b["programmes"]["mechanic"]["outcome"], "completed")
        self.assertEqual(res_b["programmes"]["mechanic"]["paid"], 1)
        self.assertEqual(res_b["programmes"]["mechanic"]["errors"], 0)
        self.assertEqual(self._wallet_balance(21), Decimal("250.00"))  # PT succeeded!

        # C) Independent PostgreSQL advisory locks: holding PT lock never blocks PM, and vice versa!
        day2 = date(2027, 2, 1)
        other_engine = create_engine(self.db_url)
        other_conn = other_engine.connect()
        try:
            # Hold ONLY PT advisory lock
            self.assertTrue(
                other_conn.execute(
                    text("SELECT pg_try_advisory_lock(hashtextextended(:k, 0))"),
                    {"k": PT_SWEEP_ADVISORY_LOCK_KEY},
                ).scalar()
            )
            r_pt_locked = run_all_programme_subscription_sweeps(as_of_date=day2, trigger="cli", session=db.session)
            self.assertEqual(r_pt_locked["programmes"]["mechanic"]["outcome"], "already_running")
            self.assertTrue(r_pt_locked["programmes"]["mechanic"]["skipped_due_to_lock"])
            self.assertEqual(r_pt_locked["programmes"]["billing"]["outcome"], "completed")
            self.assertEqual(r_pt_locked["programmes"]["billing"]["paid"], 1)
            self.assertEqual(self._wallet_balance(10), Decimal("200.00"))  # PM renewed!
            self.assertEqual(self._wallet_balance(21), Decimal("250.00"))  # PT skipped due to its own lock!
            other_conn.execute(
                text("SELECT pg_advisory_unlock(hashtextextended(:k, 0))"),
                {"k": PT_SWEEP_ADVISORY_LOCK_KEY},
            )

            # Now hold ONLY PM advisory lock -> PT still executes and renews cleanly!
            self.assertTrue(
                other_conn.execute(
                    text("SELECT pg_try_advisory_lock(hashtextextended(:k, 0))"),
                    {"k": SWEEP_ADVISORY_LOCK_KEY},
                ).scalar()
            )
            r_pm_locked = run_all_programme_subscription_sweeps(as_of_date=day2, trigger="cli", session=db.session)
            self.assertEqual(r_pm_locked["programmes"]["billing"]["outcome"], "already_running")
            self.assertTrue(r_pm_locked["programmes"]["billing"]["skipped_due_to_lock"])
            self.assertEqual(r_pm_locked["programmes"]["mechanic"]["outcome"], "completed")
            self.assertEqual(r_pm_locked["programmes"]["mechanic"]["paid"], 1)
            self.assertEqual(self._wallet_balance(21), Decimal("200.00"))  # PT renewed!
        finally:
            try:
                other_conn.execute(
                    text("SELECT pg_advisory_unlock_all()")
                )
            except Exception:
                pass
            other_conn.close()
            other_engine.dispose()

        # D) CLI exits non-zero when a programme errors while still preserving committed work of healthy programmes
        runner = self.app.test_cli_runner()
        with patch("app.program_subscriptions.run_programme_monthly_subscription_sweep", side_effect=_fail_pt):
            cli_err = runner.invoke(args=["run-programme-subscriptions"])
        self.assertEqual(cli_err.exit_code, 1, cli_err.output)
        self.assertIn("PROGRAMME[billing]:", cli_err.output)
        self.assertIn("PROGRAMME[mechanic]:", cli_err.output)

    # ------------------------------------------------------------------
    # 4. Missing PT migrations cannot interfere with PM execution
    # ------------------------------------------------------------------
    def test_04_missing_pt_migrations_cannot_interfere_with_pm_execution(self):
        from app.extensions import db
        from app.program_subscriptions import (
            PT_CONTROL_SETTINGS_KEY,
            get_pm_scheduling_status,
            get_pt_scheduling_status,
            run_all_programme_subscription_sweeps,
            set_pm_monthly_billing_enabled,
        )

        self._set_wallet(10, "300.00")
        self._add_pm_property(10, "PreMig PM Prop", "PreMig PM Owner")

        # Simulate production BEFORE PT migrations 023 & 024 have been applied:
        # drop mech_shops.business_id + protrade_business AND enforce token_transaction_id NOT NULL!
        db.session.execute(text("ALTER TABLE pg_temp.mech_shops DROP COLUMN IF EXISTS business_id"))
        db.session.execute(text("DROP TABLE IF EXISTS pg_temp.protrade_business CASCADE"))
        db.session.execute(text("ALTER TABLE pg_temp.protrade_document ALTER COLUMN token_transaction_id SET NOT NULL"))
        db.session.execute(
            text("""
                INSERT INTO mech_shops (user_id, business_name, trade, onboarding_status)
                VALUES (21, 'Legacy Unmigrated Shop', 'mechanic', 'active')
            """)
        )
        db.session.commit()

        pt_st = get_pt_scheduling_status(session=db.session)
        self.assertTrue(pt_st["automatic_scheduler_implemented"])
        self.assertTrue(pt_st["render_configuration_pending"])
        self.assertFalse(pt_st["automatic_scheduler_verified"])
        self.assertFalse(pt_st["pt_schema_ready"])
        self.assertFalse(pt_st["prerequisites"]["ready"])
        self.assertTrue(any("protrade_business_identity_023" in m for m in pt_st["prerequisites"]["missing"]))
        self.assertTrue(any("protrade_subscription_documents_024" in m for m in pt_st["prerequisites"]["missing"]))

        # Enable PM while PT migrations are missing and PT switch is OFF
        day1 = date(2026, 11, 1)
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=day1, session=db.session)

        # 1) --dry-run succeeds cleanly (0 errors, PM dry_run predicts 1 paid, PT dry_run_disabled)
        r_dry = run_all_programme_subscription_sweeps(
            as_of_date=day1, trigger="cli", dry_run=True, session=db.session
        )
        self.assertEqual(r_dry["errors"], 0)
        self.assertEqual(r_dry["programmes"]["billing"]["outcome"], "dry_run")
        self.assertEqual(r_dry["programmes"]["billing"]["paid"], 1)
        self.assertEqual(r_dry["programmes"]["mechanic"]["outcome"], "dry_run_disabled")
        self.assertFalse(r_dry["programmes"]["mechanic"]["schema_ready"])

        # 2) Live run via unified CLI succeeds cleanly (exit 0, PM renews, PT safely skipped)
        r_live = run_all_programme_subscription_sweeps(
            as_of_date=day1, trigger="cli", dry_run=False, session=db.session
        )
        self.assertEqual(r_live["errors"], 0)
        self.assertEqual(r_live["programmes"]["billing"]["outcome"], "completed")
        self.assertEqual(r_live["programmes"]["billing"]["paid"], 1)
        self.assertEqual(r_live["programmes"]["mechanic"]["outcome"], "disabled")
        self.assertEqual(r_live["programmes"]["mechanic"]["errors"], 0)
        self.assertEqual(self._wallet_balance(10), Decimal("250.00"))
        self.assertEqual(get_pm_scheduling_status(session=db.session)["last_run"]["outcome"], "completed")

        # 3) Even if PT switch were somehow forced ON in system_settings while migrations are missing,
        # PT safely reports schema_not_ready with 0 errors and 0 deductions, and PM still runs unaffected!
        forced_payload = json.dumps({"enabled": True, "activated_date": "2026-11-01"})
        db.session.execute(
            text("""
                INSERT INTO system_settings (key, value, updated_at)
                VALUES (:k, :v, CURRENT_TIMESTAMP)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = CURRENT_TIMESTAMP
            """),
            {"k": PT_CONTROL_SETTINGS_KEY, "v": forced_payload},
        )
        db.session.commit()

        day2 = date(2026, 12, 1)
        r_forced = run_all_programme_subscription_sweeps(
            as_of_date=day2, trigger="cli", dry_run=False, session=db.session
        )
        self.assertEqual(r_forced["errors"], 0)
        self.assertEqual(r_forced["programmes"]["billing"]["outcome"], "completed")
        self.assertEqual(r_forced["programmes"]["billing"]["paid"], 1)
        self.assertEqual(r_forced["programmes"]["mechanic"]["outcome"], "schema_not_ready")
        self.assertFalse(r_forced["programmes"]["mechanic"]["enabled"])
        self.assertFalse(r_forced["programmes"]["mechanic"]["schema_ready"])
        self.assertEqual(r_forced["programmes"]["mechanic"]["paid"], 0)
        self.assertEqual(self._wallet_balance(10), Decimal("200.00"))

        # CLI runner also exits 0 cleanly while PT is schema_not_ready
        runner = self.app.test_cli_runner()
        cli_res = runner.invoke(args=["run-programme-subscriptions"])
        self.assertEqual(cli_res.exit_code, 0, cli_res.output)
        self.assertIn("schema_not_ready", cli_res.output)


if __name__ == "__main__":
    unittest.main()
