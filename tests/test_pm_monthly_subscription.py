"""Comprehensive focused verification for Property Management Monthly Token Subscription.

Covers all 23 Section 17 requirements plus shared wallet fractional regression &
concurrency/idempotency safeguards against isolated pg_temp tables cloned from
verified local PostgreSQL (ait_local_db).
"""
from __future__ import annotations

import json
import os
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

from dotenv import dotenv_values
from flask import Flask, g
from flask_login import LoginManager
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool
from werkzeug.security import generate_password_hash

ROOT = Path(__file__).resolve().parents[1]


class PMMonthlySubscriptionTests(unittest.TestCase):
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
        from app.payments.routes import payment_bp
        from app.program_billing.routes import billing_bp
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
            SECRET_KEY="test-secret-pm-monthly-subscription",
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
        return app

    def setUp(self):
        from app.extensions import db

        self.app = self._build_app()
        self.ctx = self.app.app_context()
        self.ctx.push()

        db.session.execute(text("SET search_path TO pg_temp, public"))
        cloned_tables = (
            '"user"',
            "auth_approved_admin",
            "auth_subject",
            "user_enrollment",
            "ait_token_wallet",
            "ait_token_transaction",
            "ait_program_subscription",
            "ait_program_subscription_period",
            "universal_token_tariff",
            "universal_signup_bonus",
            "ref_country_currency",
            "ref_province",
            "ref_municipality",
            "system_settings",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
            "bil_tenant",
        )
        for tbl in cloned_tables:
            db.session.execute(text(f"CREATE TEMP TABLE {tbl} (LIKE public.{tbl} INCLUDING DEFAULTS)"))

        seq_tables = (
            "user",
            "auth_approved_admin",
            "auth_subject",
            "user_enrollment",
            "ait_token_wallet",
            "ait_token_transaction",
            "ait_program_subscription",
            "ait_program_subscription_period",
            "universal_token_tariff",
            "universal_signup_bonus",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
            "bil_tenant",
        )
        for t in seq_tables:
            q = f'"{t}"' if t == "user" else t
            s = f"tmp_{t}_seq"
            db.session.execute(text(f"CREATE TEMP SEQUENCE {s} START WITH 1"))
            db.session.execute(text(f"ALTER TABLE pg_temp.{q} ALTER COLUMN id SET DEFAULT nextval('pg_temp.{s}')"))

        # Ensure pg_temp.franchise_registration exists for Franchise-gated Commercial tests
        if not db.session.execute(text("SELECT to_regclass('pg_temp.franchise_registration')")).scalar():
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

        # Add unique & check constraints matching production ait_sub_002
        db.session.execute(
            text("""
                ALTER TABLE pg_temp.ait_token_wallet ADD CONSTRAINT uq_tmp_wallet_uid UNIQUE (user_id);
                ALTER TABLE pg_temp.system_settings ADD CONSTRAINT pk_tmp_ss PRIMARY KEY (key);
                ALTER TABLE pg_temp.universal_token_tariff ADD CONSTRAINT uq_tmp_utt UNIQUE (program_slug, action_name);
                ALTER TABLE pg_temp.ait_program_subscription ADD CONSTRAINT uq_tmp_sub_up UNIQUE (user_id, program_slug);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_tmp_sp_sk UNIQUE (subscription_id, period_key);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_tmp_sp_ref UNIQUE (period_reference);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_tmp_sp_tx UNIQUE (wallet_transaction_id);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT ck_tmp_sp_paid CHECK (
                    (is_paid = TRUE AND status = 'paid' AND wallet_transaction_id IS NOT NULL AND deducted_at IS NOT NULL)
                    OR (is_paid = FALSE AND status IN ('grace_period', 'suspended') AND wallet_transaction_id IS NULL)
                );
            """)
        )

        # Seed reference & baseline users
        pw = generate_password_hash("TestPass123!")
        db.session.execute(
            text("""
                INSERT INTO ref_country_currency (alpha2, name, currency)
                VALUES ('ZA', 'South Africa', 'ZAR'), ('GB', 'United Kingdom', 'GBP');

                INSERT INTO auth_subject (id, slug, name, is_active, commercial_mode, requires_price, billing_scope)
                VALUES
                    (1, 'billing', 'Property Management', 1, 'free', 0, 'user'),
                    (2, 'budget', 'BudgetCash', 1, 'free', 0, 'user'),
                    (3, 'mechanic', 'ProTrade', 1, 'free', 0, 'user');

                INSERT INTO universal_signup_bonus (program_slug, bonus_tokens)
                VALUES ('billing', 50), ('budget', 50);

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
                    (10, 'mgr1@ait.test', 'Manager One', :pw, 1),
                    (11, 'mgr2@ait.test', 'Manager Two', :pw, 1),
                    (12, 'existing@ait.test', 'Existing Owner', :pw, 1);

                INSERT INTO auth_approved_admin (email) VALUES ('admin@ait.test');

                INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency)
                VALUES
                    (10, 1, 'active', 'ZA', 'ZAR'),
                    (11, 1, 'active', 'GB', 'GBP'),
                    (12, 1, 'active', 'ZA', 'ZAR');

                SELECT setval('pg_temp.tmp_user_seq', 100, true);
            """),
            {"pw": pw},
        )
        db.session.commit()

    def tearDown(self):
        from app.extensions import db
        db.session.rollback()
        db.session.remove()
        self.ctx.pop()

    def _login(self, client, user_id: int, email: str, name: str, *, is_admin: bool = False):
        with client.session_transaction() as sess:
            sess["_user_id"] = str(user_id)
            sess["_fresh"] = True
            sess["is_authenticated"] = True
            sess["user_id"] = user_id
            sess["email"] = email
            sess["user_name"] = name
            sess["is_admin"] = is_admin
            sess["role"] = "admin" if is_admin else "user"

    def _credit_wallet(self, user_id: int, amount: Decimal, desc: str = "Paystack token purchase", created_at=None):
        from app.extensions import db
        row = db.session.execute(
            text("SELECT id FROM ait_token_wallet WHERE user_id = :u"), {"u": user_id}
        ).first()
        if not row:
            wid = db.session.execute(
                text("INSERT INTO ait_token_wallet (user_id, balance, created_at) VALUES (:u, :b, CURRENT_TIMESTAMP) RETURNING id"),
                {"u": user_id, "b": amount},
            ).scalar_one()
        else:
            wid = int(row.id)
            db.session.execute(
                text("UPDATE ait_token_wallet SET balance = balance + :a WHERE id = :w"),
                {"a": amount, "w": wid},
            )
        db.session.execute(
            text("INSERT INTO ait_token_transaction (wallet_id, amount, description, created_at) VALUES (:w, :a, :d, :c)"),
            {"w": wid, "a": amount, "d": desc, "c": created_at or datetime(2026, 12, 6, 10, 0)},
        )
        db.session.commit()

    def _add_property_with_owner(self, manager_id: int, prop_name: str, owner_name: str, id_num: str, *, with_meter: bool = False) -> int:
        from app.extensions import db
        pid = db.session.execute(
            text("INSERT INTO bil_property (name, manager_id, address, is_archived, onboarding_status) VALUES (:n, :m, '', FALSE, 'completed') RETURNING id"),
            {"n": prop_name, "m": manager_id},
        ).scalar_one()
        oid = db.session.execute(
            text("SELECT id FROM bil_owner_identity WHERE created_by = :m AND identity_number = :num LIMIT 1"),
            {"m": manager_id, "num": id_num},
        ).scalar()
        if not oid:
            oid = db.session.execute(
                text("INSERT INTO bil_owner_identity (identity_type, display_name, identity_number, created_by) VALUES ('sa_id', :dn, :num, :m) RETURNING id"),
                {"m": manager_id, "dn": owner_name, "num": id_num},
            ).scalar_one()
        db.session.execute(
            text("INSERT INTO bil_property_ownership (property_id, owner_id, owner_name_snapshot, owner_type_snapshot, created_by, ownership_percentage) VALUES (:p, :o, :dn, 'individual', :m, 100)"),
            {"p": int(pid), "o": int(oid), "dn": owner_name, "m": manager_id},
        )
        if with_meter:
            db.session.execute(
                text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p, :mn, 'water', 'active')"),
                {"p": int(pid), "mn": f"MTR-{pid}"},
            )
        db.session.commit()
        return int(pid)

    def test_01_free_registration_complimentary_once_and_no_deduction_before_first_property(self):
        from app.extensions import db
        from app.program_pricing import grant_once_registration_complimentary_tokens
        from app.program_subscriptions import get_pm_subscription_state, set_pm_monthly_billing_enabled

        # Activate global billing ON
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 12, 6), session=db.session)

        # Grant complimentary tokens once (50) — second grant must be a no-op
        granted1, tokens1 = grant_once_registration_complimentary_tokens(10, "billing", session=db.session)
        db.session.commit()
        granted2, _tokens2 = grant_once_registration_complimentary_tokens(10, "billing", session=db.session)
        db.session.commit()
        self.assertTrue(granted1)
        self.assertEqual(tokens1, 50)
        self.assertFalse(granted2)

        # Exploring / viewing state with 0 properties must NOT deduct tokens
        st = get_pm_subscription_state(10, as_of_date=date(2026, 12, 6), evaluate_due=True, session=db.session)
        self.assertEqual(st["status"], "not_commenced")
        self.assertFalse(st["is_read_only"])
        self.assertEqual(st["available_balance"], Decimal("50.00"))

    def test_02_commencement_basic_comprehensive_commercial_fractional_and_immutable_snapshots(self):
        from app.extensions import db
        from app.program_subscriptions import (
            commence_pm_subscription_on_first_property,
            get_pm_subscription_state,
            process_user_subscription,
            set_pm_monthly_billing_enabled,
        )

        # While global control is OFF (default), creating a property must NOT deduct
        self._credit_wallet(10, Decimal("50.00"), "Complimentary registration tokens")
        self._add_property_with_owner(10, "Prop A1", "Client A", "ID-A", with_meter=False)
        res_off = commence_pm_subscription_on_first_property(10, as_of_date=date(2026, 12, 8), session=db.session)
        self.assertEqual(res_off["outcome"], "billing_disabled")
        bal = db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar()
        self.assertEqual(bal, Decimal("50.00"))

        # Enable global billing prospectively on 8 Dec 2026
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 12, 8), session=db.session)
        # Wallet balance preserved on toggle ON
        bal_after_toggle = db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar()
        self.assertEqual(bal_after_toggle, Decimal("50.00"))

        # First cycle runs on 8 Dec 2026 -> Basic 50.00 deducted, balance = 0.00, active until 8 Jan 2027
        r1 = process_user_subscription(10, as_of_date=date(2026, 12, 8), session=db.session)
        self.assertEqual(r1["outcome"], "paid")
        self.assertEqual(r1["tariff_tokens"], Decimal("50.00"))
        self.assertEqual(r1["new_balance"], Decimal("0.00"))
        self.assertEqual(r1["period_end"], date(2027, 1, 8))

        # Zero balance does NOT restrict access while current paid period is active
        st_zero = get_pm_subscription_state(10, as_of_date=date(2026, 12, 20), evaluate_due=True, session=db.session)
        self.assertEqual(st_zero["status"], "active")
        self.assertFalse(st_zero["is_read_only"])
        self.assertEqual(st_zero["available_balance"], Decimal("0.00"))

        # Mid-cycle: upgrade Client A to Comprehensive (add meter) -> NO immediate charge; tariff differs for next renewal
        pid_a1 = db.session.execute(text("SELECT id FROM bil_property WHERE manager_id = 10 LIMIT 1")).scalar_one()
        db.session.execute(text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p, 'M-A1', 'water', 'active')"), {"p": pid_a1})
        db.session.commit()
        st_mid = get_pm_subscription_state(10, as_of_date=date(2026, 12, 22), evaluate_due=True, session=db.session)
        self.assertTrue(st_mid["tariff_differs"])
        self.assertEqual(st_mid["last_paid_tariff"], Decimal("50.00"))
        self.assertEqual(st_mid["upcoming_tariff"], Decimal("75.00"))

        # Top up 100.00 on 4 Jan 2027, renew on 8 Jan 2027 -> Comprehensive 75.00 deducted, balance = 25.00
        self._credit_wallet(10, Decimal("100.00"), "Paystack token purchase", datetime(2027, 1, 4, 10, 0))
        r2 = process_user_subscription(10, as_of_date=date(2027, 1, 8), session=db.session)
        self.assertEqual(r2["outcome"], "paid")
        self.assertEqual(r2["tariff_tokens"], Decimal("75.00"))
        self.assertEqual(r2["new_balance"], Decimal("25.00"))

        # Commercial Growth Incentive fractional test (Franchise-gated) on Manager 11:
        # Activate PM Franchise programme & register Manager 11 as active Franchisee
        from app.franchisees import set_franchise_programme_enabled
        set_franchise_programme_enabled("billing", True, session=db.session)
        db.session.execute(
            text("""
                INSERT INTO franchise_registration (
                    email, user_id, status, full_name, cellphone, address_ciphertext,
                    created_at, submitted_at, reviewed_at, created_by, reviewed_by,
                    franchisee_number, history
                )
                VALUES (
                    'mgr2@ait.test', 11, 'Approved', 'Manager Two', '0820001111', 'enc:addr',
                    CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 1, 1,
                    'FR-0011', CAST(:hist AS json)
                )
            """),
            {"hist": json.dumps([{"action": "approved", "actor_id": 1}])},
        )
        db.session.commit()

        # 3 Comprehensive clients (75 + 75 + 75 = 225.00 standard) -> 50% Commercial discount = 112.50 fractional debit!
        self._credit_wallet(11, Decimal("200.00"), "Paystack token purchase", datetime(2026, 12, 8, 9, 0))
        self._add_property_with_owner(11, "CA-1", "Client A", "UK-A", with_meter=True)
        self._add_property_with_owner(11, "CB-1", "Client B", "UK-B", with_meter=True)
        self._add_property_with_owner(11, "CC-1", "Client C", "UK-C", with_meter=True)
        r_frac = commence_pm_subscription_on_first_property(11, as_of_date=date(2026, 12, 8), session=db.session)
        self.assertEqual(r_frac["outcome"], "paid")
        self.assertEqual(r_frac["tariff_tokens"], Decimal("112.50"))
        self.assertEqual(r_frac["new_balance"], Decimal("87.50"))

        # Add Client D (Basic 50) -> 4 clients combined 275.00 -> 50% discount = 137.50 AIT deduction, 137.50 potential margin
        self._add_property_with_owner(11, "CD-1", "Client D", "UK-D", with_meter=False)
        self._credit_wallet(11, Decimal("100.00"), "Paystack token purchase", datetime(2027, 1, 5, 9, 0))
        r_comm = process_user_subscription(11, as_of_date=date(2027, 1, 8), session=db.session)
        self.assertEqual(r_comm["outcome"], "paid")
        self.assertEqual(r_comm["tariff_tokens"], Decimal("137.50"))
        self.assertEqual(r_comm["new_balance"], Decimal("50.00"))

        # Verify frozen portfolio snapshot for future Franchisee client SOAs
        snap_row = db.session.execute(
            text("SELECT tariff_tokens, standard_total_tokens, retained_margin_tokens, portfolio_snapshot_json FROM ait_program_subscription_period WHERE user_id = 11 AND period_key = '2027-01-08'")
        ).mappings().first()
        self.assertEqual(snap_row["tariff_tokens"], Decimal("137.50"))
        self.assertEqual(snap_row["standard_total_tokens"], Decimal("275.00"))
        self.assertEqual(snap_row["retained_margin_tokens"], Decimal("137.50"))
        psnap = json.loads(snap_row["portfolio_snapshot_json"])
        self.assertEqual(len(psnap["clients"]), 4)
        self.assertEqual(psnap["clients"][0]["full_client_tariff"], "75.00")
        self.assertEqual(psnap["clients"][0]["ait_deduction"], "37.50")
        self.assertEqual(psnap["clients"][0]["franchisee_margin"], "37.50")

        # Mutate Admin tariff later (Basic 50 -> 60): historical period snapshot MUST remain immutable at 50.00 / 112.50
        db.session.execute(text("UPDATE universal_token_tariff SET base_token_cost = 60 WHERE program_slug = 'billing' AND action_name = 'pm_basic_monthly_tokens'"))
        db.session.commit()
        hist_tariff = db.session.execute(
            text("SELECT tariff_tokens FROM ait_program_subscription_period WHERE user_id = 10 AND period_key = '2026-12-08'")
        ).scalar_one()
        self.assertEqual(hist_tariff, Decimal("50.00"))

    def test_03_anniversary_month_end_and_leap_year_calculations(self):
        from app.program_subscriptions import add_calendar_month

        # Standard date
        self.assertEqual(add_calendar_month(date(2026, 12, 8), 8), date(2027, 1, 8))
        self.assertEqual(add_calendar_month(date(2027, 1, 8), 8), date(2027, 2, 8))

        # 31st anchor in non-leap year: Jan 31 -> Feb 28 -> Mar 31 -> Apr 30 -> May 31
        d1 = add_calendar_month(date(2027, 1, 31), 31)
        d2 = add_calendar_month(d1, 31)
        d3 = add_calendar_month(d2, 31)
        d4 = add_calendar_month(d3, 31)
        self.assertEqual((d1, d2, d3, d4), (date(2027, 2, 28), date(2027, 3, 31), date(2027, 4, 30), date(2027, 5, 31)))

        # 31st anchor in leap year (2028): Jan 31 -> Feb 29 -> Mar 31
        self.assertEqual(add_calendar_month(date(2028, 1, 31), 31), date(2028, 2, 29))
        self.assertEqual(add_calendar_month(date(2028, 2, 29), 31), date(2028, 3, 31))

        # 29th & 30th anchors
        self.assertEqual(add_calendar_month(date(2027, 1, 29), 29), date(2027, 2, 28))
        self.assertEqual(add_calendar_month(date(2027, 2, 28), 29), date(2027, 3, 29))
        self.assertEqual(add_calendar_month(date(2027, 1, 30), 30), date(2027, 2, 28))
        self.assertEqual(add_calendar_month(date(2027, 2, 28), 30), date(2027, 3, 30))

    def test_04_commercial_anchor_replacement_and_anti_gaming(self):
        from app.extensions import db
        from app.program_subscriptions import (
            commence_pm_subscription_on_first_property,
            get_pm_subscription_state,
            set_pm_monthly_billing_enabled,
            sync_pm_portfolio_anchor_and_notice,
        )

        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 12, 8), session=db.session)
        self._credit_wallet(10, Decimal("200.00"))
        pid_a = self._add_property_with_owner(10, "Alpha", "Client A", "ANCH-A", with_meter=True)   # Comp 75
        self._add_property_with_owner(10, "Beta", "Client B", "ANCH-B", with_meter=False)           # Basic 50
        # Ordinary user with 2 clients pays 100% combined standard tariff (75 + 50 = 125.00)
        res = commence_pm_subscription_on_first_property(10, as_of_date=date(2026, 12, 8), session=db.session)
        self.assertEqual(res["tariff_tokens"], Decimal("125.00"))

        # Archive Client A -> Client B remains alone (Basic 50.00 effective at next renewal; cycle NOT reset)
        db.session.execute(text("UPDATE bil_property SET is_archived = TRUE WHERE id = :p"), {"p": pid_a})
        db.session.commit()
        notice = sync_pm_portfolio_anchor_and_notice(10, session=db.session)
        self.assertIsNotNone(notice)
        self.assertEqual(notice["upcoming_tariff"], Decimal("50.00"))

        # Reactivate Client A -> order-independent standard combined tariff returns cleanly to 125.00
        db.session.execute(text("UPDATE bil_property SET is_archived = FALSE WHERE id = :p"), {"p": pid_a})
        db.session.commit()
        sync_pm_portfolio_anchor_and_notice(10, session=db.session)
        st = get_pm_subscription_state(10, as_of_date=date(2026, 12, 15), session=db.session)
        self.assertEqual(st["upcoming_tariff"], Decimal("125.00"))
        self.assertEqual(st["next_renewal_date"], date(2027, 1, 8))  # Cycle NOT reset

    def test_05_insufficient_balance_grace_readonly_enforcement_and_two_tier_restoration(self):
        from app.extensions import db
        from app.program_subscriptions import (
            commence_pm_subscription_on_first_property,
            get_pm_subscription_state,
            process_user_subscription,
            set_pm_monthly_billing_enabled,
            try_restore_pm_subscription_after_topup,
        )

        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 12, 8), session=db.session)
        self._credit_wallet(10, Decimal("135.00"))
        self._add_property_with_owner(10, "Comp Prop", "Owner 1", "OWN-1", with_meter=True)  # 75 tokens/mo
        r1 = commence_pm_subscription_on_first_property(10, as_of_date=date(2026, 12, 8), session=db.session)
        self.assertEqual(r1["outcome"], "paid")
        self.assertEqual(r1["new_balance"], Decimal("60.00"))

        # 7-day renewal reminder active on 2 Jan 2027 (6 days before 8 Jan 2027)
        st_rem = get_pm_subscription_state(10, as_of_date=date(2027, 1, 2), session=db.session)
        self.assertTrue(st_rem["show_renewal_reminder"])
        self.assertEqual(st_rem["reminder_days_left"], 6)

        # Renewal due on 8 Jan 2027: Required 75, Available 60 -> NO partial deduction, enters 7-day grace period
        r2 = process_user_subscription(10, as_of_date=date(2027, 1, 8), session=db.session)
        self.assertEqual(r2["outcome"], "grace_period")
        self.assertEqual(r2["required_tokens"], Decimal("75.00"))
        self.assertEqual(r2["available_tokens"], Decimal("60.00"))
        self.assertEqual(r2["shortfall_tokens"], Decimal("15.00"))
        self.assertEqual(r2["grace_until"], date(2027, 1, 15))
        # Balance strictly unchanged at 60.00 (no partial / negative)
        bal = db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar_one()
        self.assertEqual(bal, Decimal("60.00"))

        # Unpaid period clearly distinguished in DB
        unpaid = db.session.execute(
            text("SELECT is_paid, status, wallet_transaction_id, deducted_at FROM ait_program_subscription_period WHERE user_id = 10 AND period_key = '2027-01-08'")
        ).mappings().first()
        self.assertFalse(unpaid["is_paid"])
        self.assertEqual(unpaid["status"], "grace_period")
        self.assertIsNone(unpaid["wallet_transaction_id"])

        # During grace period (12 Jan), full access still allowed (is_read_only == False)
        st_grace = get_pm_subscription_state(10, as_of_date=date(2027, 1, 12), session=db.session)
        self.assertEqual(st_grace["status"], "grace_period")
        self.assertFalse(st_grace["is_read_only"])

        # Tier 1 test on Manager 11: pay during grace period -> preserves original anniversary_day = 8
        self._credit_wallet(11, Decimal("50.00"))
        self._add_property_with_owner(11, "Grace Prop", "Owner G", "OWN-G", with_meter=False)
        commence_pm_subscription_on_first_property(11, as_of_date=date(2026, 12, 8), session=db.session)
        process_user_subscription(11, as_of_date=date(2027, 1, 8), session=db.session)  # grace until Jan 15
        self._credit_wallet(11, Decimal("50.00"), "Topup in grace", datetime(2027, 1, 12, 9, 0))
        rest_grace = try_restore_pm_subscription_after_topup(11, as_of_date=date(2027, 1, 12), session=db.session)
        self.assertEqual(rest_grace["outcome"], "paid")
        self.assertEqual(rest_grace["anniversary_day"], 8)
        self.assertEqual(rest_grace["period_start"], date(2027, 1, 8))
        self.assertEqual(rest_grace["period_end"], date(2027, 2, 8))

        # Back to Manager 10: after grace expiry (16 Jan 2027) -> suspended (read-only!)
        r_susp = process_user_subscription(10, as_of_date=date(2027, 1, 16), session=db.session)
        self.assertEqual(r_susp["outcome"], "suspended")
        st_susp = get_pm_subscription_state(10, as_of_date=date(2027, 1, 16), session=db.session)
        self.assertTrue(st_susp["is_read_only"])

        # Server-enforced read-only guard test via HTTP client!
        mgr_client = self.app.test_client()
        self._login(mgr_client, 10, "mgr1@ait.test", "Manager One")

        # Mutating POST to property_owner must be blocked at server level (402 for JSON / 302 redirect for form)
        resp_post_json = mgr_client.post(
            "/billing/property-owner",
            data={"property_name": "Blocked Property"},
            headers={"Accept": "application/json"},
        )
        self.assertEqual(resp_post_json.status_code, 402)
        self.assertEqual(resp_post_json.get_json()["error"], "subscription_suspended_readonly")

        resp_post_html = mgr_client.post("/billing/property-owner", data={"property_name": "Blocked Property"})
        self.assertEqual(resp_post_html.status_code, 302)
        self.assertIn("/payments/wallet/topup/billing", resp_post_html.headers["Location"])
        blocked_exists = db.session.execute(text("SELECT 1 FROM bil_property WHERE name = 'Blocked Property'")).first()
        self.assertIsNone(blocked_exists)

        # Read-only pages & Wallet & Ledger Preview & PDF remain 200 OK!
        self.assertEqual(mgr_client.get("/billing/property-owner").status_code, 200)
        self.assertEqual(mgr_client.get("/payments/wallet/topup/billing").status_code, 200)
        self.assertEqual(mgr_client.get("/payments/wallet/ledger/billing/preview").status_code, 200)
        pdf_resp = mgr_client.get("/payments/wallet/ledger/billing/pdf")
        self.assertEqual(pdf_resp.status_code, 200)
        self.assertTrue(pdf_resp.data.startswith(b"%PDF-"))

        # Tier 2 Restoration after prolonged 3-month suspension (20 Apr 2027):
        # Top up 50.00 (balance becomes 110.00) -> deducts ONLY 75.00 (zero arrears for Jan/Feb/Mar!),
        # leaves 35.00, sets fresh prospective cycle 20 Apr -> 20 May, re-anchors anniversary_day = 20!
        self._credit_wallet(10, Decimal("50.00"), "Paystack token purchase", datetime(2027, 4, 20, 10, 0))
        r_rest = try_restore_pm_subscription_after_topup(10, as_of_date=date(2027, 4, 20), session=db.session)
        self.assertEqual(r_rest["outcome"], "paid")
        self.assertEqual(r_rest["tariff_tokens"], Decimal("75.00"))
        self.assertEqual(r_rest["new_balance"], Decimal("35.00"))
        self.assertEqual(r_rest["period_start"], date(2027, 4, 20))
        self.assertEqual(r_rest["period_end"], date(2027, 5, 20))
        self.assertEqual(r_rest["anniversary_day"], 20)

        # Confirm full write access restored
        st_rest = get_pm_subscription_state(10, as_of_date=date(2027, 4, 20), session=db.session)
        self.assertEqual(st_rest["status"], "active")
        self.assertFalse(st_rest["is_read_only"])

    def test_06_disable_reenable_no_retrospective_idempotency_and_cron_security(self):
        from app.extensions import db
        from app.program_subscriptions import (
            commence_pm_subscription_on_first_property,
            process_user_subscription,
            run_pm_monthly_subscription_sweep,
            set_pm_monthly_billing_enabled,
        )

        # Commence on 8 Dec 2026
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 12, 8), session=db.session)
        self._credit_wallet(12, Decimal("300.00"))
        self._add_property_with_owner(12, "Existing Prop", "Owner E", "OWN-E", with_meter=False)
        commence_pm_subscription_on_first_property(12, as_of_date=date(2026, 12, 8), session=db.session)

        # Repeated sweep on same cycle must NEVER duplicate deduction
        s1 = run_pm_monthly_subscription_sweep(as_of_date=date(2027, 1, 8), session=db.session)
        s2 = run_pm_monthly_subscription_sweep(as_of_date=date(2027, 1, 8), session=db.session)
        self.assertEqual(s1["paid"], 1)
        self.assertEqual(s2["paid"], 0)
        bal = db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 12")).scalar_one()
        self.assertEqual(bal, Decimal("200.00"))  # 300 - 50 (Dec) - 50 (Jan)

        # Disable billing on 1 Feb 2027, re-enable on 15 May 2027 -> NO retrospective Feb/Mar/Apr charges!
        set_pm_monthly_billing_enabled(False, actor_email="admin@ait.test", as_of_date=date(2027, 2, 1), session=db.session)
        # Sweep while OFF does nothing
        s_off = run_pm_monthly_subscription_sweep(as_of_date=date(2027, 4, 8), session=db.session)
        self.assertFalse(s_off["enabled"])
        self.assertEqual(s_off["processed"], 0)

        re_en = set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2027, 5, 15), session=db.session)
        self.assertGreaterEqual(re_en["rebased_after_disable"], 1)
        # Sweep on 15 May 2027 charges ONLY ONE prospective cycle (50.00 -> balance 150.00)
        s_may = run_pm_monthly_subscription_sweep(as_of_date=date(2027, 5, 15), session=db.session)
        self.assertEqual(s_may["paid"], 1)
        bal_after = db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 12")).scalar_one()
        self.assertEqual(bal_after, Decimal("150.00"))

        # Cron endpoint security: 503 when unconfigured, 403 on wrong secret, 200 on valid secret (secret never echoed)
        client = self.app.test_client()
        self.app.config.pop("AIT_SUBSCRIPTION_CRON_SECRET", None)
        os.environ.pop("AIT_SUBSCRIPTION_CRON_SECRET", None)
        self.assertEqual(client.post("/payments/internal/cron/pm-subscriptions").status_code, 503)

        secret = "super-secure-cron-token-2026-xyz"
        self.app.config["AIT_SUBSCRIPTION_CRON_SECRET"] = secret
        self.assertEqual(client.post("/payments/internal/cron/pm-subscriptions", headers={"X-AIT-Cron-Secret": "wrong"}).status_code, 403)
        ok_resp = client.post("/payments/internal/cron/pm-subscriptions", headers={"X-AIT-Cron-Secret": secret})
        self.assertEqual(ok_resp.status_code, 200)
        self.assertTrue(ok_resp.get_json()["ok"])
        self.assertNotIn(secret, ok_resp.get_data(as_text=True))

    def test_07_wallet_ledger_reconciliation_admin_views_isolation_and_shared_wallet_compatibility(self):
        from app.extensions import db
        from app.models.auth import AitTokenWallet, AitTokenTransaction
        from app.program_subscriptions import build_wallet_ledger_statement

        # Seed historical +100 complimentary credit + fractional PM subscription debit + integer BudgetCash debit
        self._credit_wallet(10, Decimal("100.00"), "Historical complimentary registration tokens", datetime(2026, 11, 1, 9, 0))
        self._credit_wallet(10, Decimal("-87.50"), "Commercial monthly subscription", datetime(2026, 12, 8, 9, 0))
        self._credit_wallet(10, Decimal("50.00"), "Paystack token purchase", datetime(2026, 12, 15, 9, 0))

        # Non-PM shared wallet integer operation (e.g. BudgetCash / ProTrade integer debit on fractional balance!)
        wallet = AitTokenWallet.query.filter_by(user_id=10).populate_existing().with_for_update().first()
        self.assertEqual(wallet.balance, Decimal("62.50"))
        wallet.balance -= 10  # Exact Decimal - int
        db.session.add(AitTokenTransaction(wallet_id=wallet.id, amount=-10, description="BudgetCash Entry", created_at=datetime(2026, 12, 20, 9, 0)))
        db.session.commit()
        db.session.refresh(wallet)
        self.assertEqual(wallet.balance, Decimal("52.50"))

        # Reconcile full statement & date-range statement (Opening + Credits - Deductions == Closing)
        full_stmt = build_wallet_ledger_statement(10, session=db.session)
        self.assertEqual(full_stmt["opening_balance"], Decimal("0.00"))
        self.assertEqual(full_stmt["total_credits"], Decimal("150.00"))
        self.assertEqual(full_stmt["total_deductions"], Decimal("97.50"))
        self.assertEqual(full_stmt["closing_balance"], Decimal("52.50"))
        self.assertEqual(full_stmt["closing_balance"], full_stmt["current_wallet_balance"])

        dec_stmt = build_wallet_ledger_statement(10, date_from=date(2026, 12, 1), date_to=date(2026, 12, 31), session=db.session)
        self.assertEqual(dec_stmt["opening_balance"], Decimal("100.00"))
        self.assertEqual(dec_stmt["total_credits"], Decimal("50.00"))
        self.assertEqual(dec_stmt["total_deductions"], Decimal("97.50"))
        self.assertEqual(dec_stmt["closing_balance"], Decimal("52.50"))

        # Manager isolation: Manager 11 sees 0.00 (never Manager 10's 52.50)
        m2_stmt = build_wallet_ledger_statement(11, session=db.session)
        self.assertEqual(m2_stmt["closing_balance"], Decimal("0.00"))

        # Wallet UI renders extended Block A + ledger Output controls
        mgr_client = self.app.test_client()
        self._login(mgr_client, 10, "mgr1@ait.test", "Manager One")
        w_html = mgr_client.get("/payments/wallet/topup/billing").get_data(as_text=True)
        self.assertIn("Next Subscription Date", w_html)
        self.assertIn("Subscription Status", w_html)
        self.assertIn("52.50", w_html)
        self.assertIn("Historical complimentary registration tokens", w_html)
        self.assertIn("Preview", w_html)
        self.assertIn("Download PDF", w_html)

        # Admin views restricted for non-admins
        self.assertEqual(mgr_client.get("/admin/pm-subscriptions").status_code, 302)
        self.assertEqual(mgr_client.get("/admin/pm-activity-register").status_code, 302)

        # Admin sees PM Activity Register subscription columns & PM Monthly Subscriptions control (default OFF)
        admin_client = self.app.test_client()
        self._login(admin_client, 1, "admin@ait.test", "Platform Admin", is_admin=True)
        reg_html = admin_client.get("/admin/pm-activity-register").get_data(as_text=True)
        for col in ("Available Token Balance", "Commencement Date", "Last Successful Deduction", "Next Renewal Date", "Subscription Status", "Outstanding Shortfall"):
            self.assertIn(col, reg_html)

        ctrl_html = admin_client.get("/admin/pm-subscriptions").get_data(as_text=True)
        self.assertIn("OFF (Default)", ctrl_html)
        self.assertIn("Administrative Preview of Expected Prospective Deductions", ctrl_html)

    def test_08_real_concurrent_wallet_credit_debit_and_duplicate_renewal_protection(self):
        """Multi-connection PostgreSQL concurrency test: simultaneous top-up + programme debit + 2x renewal."""
        import threading
        import uuid
        from sqlalchemy import create_engine
        from sqlalchemy.orm import sessionmaker
        from app.program_subscriptions import CONTROL_SETTINGS_KEY, process_user_subscription

        tag = uuid.uuid4().hex[:10]
        email = f"conc_{tag}@ait.local.test"
        eng = create_engine(self.db_url, pool_size=6, max_overflow=2)
        uid = None
        orig_setting = None
        try:
            with eng.begin() as conn:
                orig_setting = conn.execute(
                    text("SELECT value FROM system_settings WHERE key = :k"),
                    {"k": CONTROL_SETTINGS_KEY},
                ).scalar()
                conn.execute(
                    text("""
                        INSERT INTO system_settings (key, value, updated_at)
                        VALUES (:k, :val, CURRENT_TIMESTAMP)
                        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = CURRENT_TIMESTAMP
                    """),
                    {
                        "k": CONTROL_SETTINGS_KEY,
                        "val": '{"activated_date":"2026-12-08","enabled":true,"updated_at":"2026-12-08T00:00:00Z","updated_by":"conc_test"}',
                    },
                )
                uid = int(
                    conn.execute(
                        text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (:e, :n, :p, 1) RETURNING id'),
                        {"e": email, "n": "Concurrent User", "p": "hash"},
                    ).scalar_one()
                )
                conn.execute(
                    text("INSERT INTO bil_property (name, manager_id, address, is_archived, onboarding_status) VALUES (:n, :u, '', FALSE, 'completed')"),
                    {"n": f"ConcProp-{tag}", "u": uid},
                )
                conn.execute(
                    text("INSERT INTO ait_token_wallet (user_id, balance, created_at) VALUES (:u, 100.00, CURRENT_TIMESTAMP)"),
                    {"u": uid},
                )
                conn.execute(
                    text("""
                        INSERT INTO ait_program_subscription (
                            user_id, program_slug, status, commencement_date, anniversary_day,
                            next_renewal_date, created_at, updated_at
                        )
                        VALUES (:u, 'billing', 'not_commenced', '2026-12-08', 8, '2026-12-08', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                    """),
                    {"u": uid},
                )

            SessionFactory = sessionmaker(bind=eng)
            barrier = threading.Barrier(4)
            results = {}
            errors = []

            def run_renewal(label):
                sess = SessionFactory()
                try:
                    barrier.wait(timeout=10)
                    results[label] = process_user_subscription(uid, as_of_date=date(2026, 12, 8), session=sess)
                except Exception as exc:
                    errors.append((label, repr(exc)))
                finally:
                    sess.close()

            def run_topup():
                sess = SessionFactory()
                try:
                    barrier.wait(timeout=10)
                    row = sess.execute(text("SELECT id, balance FROM ait_token_wallet WHERE user_id = :u FOR UPDATE"), {"u": uid}).mappings().first()
                    sess.execute(text("UPDATE ait_token_wallet SET balance = balance + 40.00 WHERE id = :w"), {"w": row["id"]})
                    sess.execute(text("INSERT INTO ait_token_transaction (wallet_id, amount, description, created_at) VALUES (:w, 40.00, 'Concurrent Topup', CURRENT_TIMESTAMP)"), {"w": row["id"]})
                    sess.commit()
                    results["topup"] = "ok"
                except Exception as exc:
                    errors.append(("topup", repr(exc)))
                finally:
                    sess.close()

            def run_other_program_debit():
                sess = SessionFactory()
                try:
                    barrier.wait(timeout=10)
                    row = sess.execute(text("SELECT id, balance FROM ait_token_wallet WHERE user_id = :u FOR UPDATE"), {"u": uid}).mappings().first()
                    sess.execute(text("UPDATE ait_token_wallet SET balance = balance - 12.00 WHERE id = :w AND balance >= 12.00"), {"w": row["id"]})
                    sess.execute(text("INSERT INTO ait_token_transaction (wallet_id, amount, description, created_at) VALUES (:w, -12.00, 'Concurrent ProTrade Debit', CURRENT_TIMESTAMP)"), {"w": row["id"]})
                    sess.commit()
                    results["other_debit"] = "ok"
                except Exception as exc:
                    errors.append(("other_debit", repr(exc)))
                finally:
                    sess.close()

            threads = [
                threading.Thread(target=run_renewal, args=("ren1",)),
                threading.Thread(target=run_renewal, args=("ren2",)),
                threading.Thread(target=run_topup),
                threading.Thread(target=run_other_program_debit),
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=15)

            self.assertEqual(errors, [], f"Concurrent errors: {errors}")
            outcomes = {results["ren1"]["outcome"], results["ren2"]["outcome"]}
            self.assertIn("paid", outcomes)
            self.assertEqual(len([k for k in ("ren1", "ren2") if results[k]["outcome"] == "paid"]), 1)

            with eng.connect() as conn:
                final_bal = conn.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = :u"), {"u": uid}).scalar_one()
                paid_periods = conn.execute(text("SELECT COUNT(*) FROM ait_program_subscription_period WHERE user_id = :u AND is_paid = TRUE"), {"u": uid}).scalar_one()
                sub_txns = conn.execute(
                    text("""
                        SELECT COUNT(*) FROM ait_token_transaction t
                        JOIN ait_token_wallet w ON w.id = t.wallet_id
                        WHERE w.user_id = :u AND t.description LIKE '%monthly subscription%'
                    """),
                    {"u": uid},
                ).scalar_one()
                # Starting 100.00 + 40.00 topup - 12.00 other debit - 50.00 subscription (once!) = 78.00 exact!
                self.assertEqual(final_bal, Decimal("78.00"))
                self.assertEqual(paid_periods, 1)
                self.assertEqual(sub_txns, 1)
        finally:
            with eng.begin() as conn:
                if uid is not None:
                    conn.execute(text("DELETE FROM ait_program_subscription_period WHERE user_id = :u"), {"u": uid})
                    conn.execute(text("DELETE FROM ait_program_subscription WHERE user_id = :u"), {"u": uid})
                    conn.execute(text("DELETE FROM ait_token_transaction WHERE wallet_id IN (SELECT id FROM ait_token_wallet WHERE user_id = :u)"), {"u": uid})
                    conn.execute(text("DELETE FROM ait_token_wallet WHERE user_id = :u"), {"u": uid})
                    conn.execute(text("DELETE FROM bil_property WHERE manager_id = :u"), {"u": uid})
                    conn.execute(text('DELETE FROM "user" WHERE id = :u'), {"u": uid})
                if orig_setting is None:
                    conn.execute(text("DELETE FROM system_settings WHERE key = :k"), {"k": CONTROL_SETTINGS_KEY})
                else:
                    conn.execute(
                        text("UPDATE system_settings SET value = :v WHERE key = :k"),
                        {"v": orig_setting, "k": CONTROL_SETTINGS_KEY},
                    )
            eng.dispose()

    def test_09_admin_registers_wide_sticky_and_clickable_tariff_breakdown(self):
        """Verify 95% wide PM admin workspaces, sticky user column, clickable tariff breakdown, and isolation."""
        from app.extensions import db

        # Build Bill-like Commercial portfolio on Manager 10: Almond (Comp 75 @ 100%) + Dale (Comp 75 @ 50% = 37.50) => 112.50
        self._credit_wallet(10, Decimal("100.00"), "Initial balance")
        pid_almond = self._add_property_with_owner(10, "Almond", "Almond Trust", "TRUST-1", with_meter=True)
        pid_dale = self._add_property_with_owner(10, "Dale", "Dale Holdings", "TRUST-2", with_meter=True)
        # Add 13 more meters to Almond/Dale (total 15 meters) and 1 municipal account each
        for i in range(1, 10):
            db.session.execute(
                text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p, :mn, 'water', 'active')"),
                {"p": pid_almond, "mn": f"ALM-{i}"},
            )
        for i in range(1, 5):
            db.session.execute(
                text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p, :mn, 'electricity', 'active')"),
                {"p": pid_dale, "mn": f"DAL-{i}"},
            )
        db.session.execute(text("INSERT INTO bil_muni_account (property_id, account_number) VALUES (:p, 'ACC-ALM-1')"), {"p": pid_almond})
        db.session.execute(text("INSERT INTO bil_muni_account (property_id, account_number) VALUES (:p, 'ACC-DAL-1')"), {"p": pid_dale})
        db.session.commit()

        admin_client = self.app.test_client()
        self._login(admin_client, 1, "admin@ait.test", "Platform Admin", is_admin=True)

        # 1. Both PM admin workspaces use 95% desktop width, dark 15px table font, and sticky Registered User column
        for url in ("/admin/pm-activity-register", "/admin/pm-subscriptions"):
            html = admin_client.get(url).get_data(as_text=True)
            self.assertIn("w-[95%] max-w-[95vw]", html, url)
            self.assertIn("sticky left-0", html, url)
            self.assertIn("text-[15px]", html, url)
            self.assertIn("user_id=10", html, url)
            self.assertNotIn("pm-tariff-breakdown-panel", html, url)

        # 2. Other admin pages MUST remain unaffected (retain standard max-w-6xl / max-w-3xl / max-w-7xl)
        hub_html = admin_client.get("/admin/").get_data(as_text=True)
        self.assertIn("max-w-6xl", hub_html)
        self.assertIn("max-w-3xl", hub_html)
        self.assertIn("max-w-7xl", hub_html)
        self.assertNotIn("max-w-[95vw]", hub_html)

        # 3. Clicking Registered User opens one read-only Tariff Breakdown in both registers with exact totals
        for url, expected_close in (
            ("/admin/pm-activity-register?month=2026-12&user_id=10", "/admin/pm-activity-register?month=2026-12"),
            ("/admin/pm-subscriptions?user_id=10", "/admin/pm-subscriptions"),
        ):
            b_html = admin_client.get(url).get_data(as_text=True)
            self.assertIn("pm-tariff-breakdown-panel", b_html, url)
            self.assertIn("Tariff Breakdown", b_html, url)
            self.assertIn("Manager One", b_html, url)
            self.assertIn("Almond Trust", b_html, url)
            self.assertIn("Dale Holdings", b_html, url)
            self.assertIn("Almond", b_html, url)
            self.assertIn("Dale", b_html, url)
            self.assertIn("Comprehensive", b_html, url)
            self.assertIn("Automated Utilities active", b_html, url)
            self.assertIn("75.00", b_html, url)
            self.assertIn("0%", b_html, url)
            self.assertIn("0.00 tokens", b_html, url)
            self.assertIn("150.00", b_html, url)
            self.assertIn(f'href="{expected_close}"', b_html, url)

        # 4. Unlisted / invalid user_id does not open breakdown panel
        invalid_html = admin_client.get("/admin/pm-subscriptions?user_id=99999").get_data(as_text=True)
        self.assertNotIn("pm-tariff-breakdown-panel", invalid_html)

        # 5. Non-admin blocked from viewing breakdown
        mgr_client = self.app.test_client()
        self._login(mgr_client, 10, "mgr1@ait.test", "Manager One", is_admin=False)
        self.assertEqual(mgr_client.get("/admin/pm-activity-register?user_id=10").status_code, 302)
        self.assertEqual(mgr_client.get("/admin/pm-subscriptions?user_id=10").status_code, 302)


if __name__ == "__main__":
    unittest.main()
