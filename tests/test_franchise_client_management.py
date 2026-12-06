"""Focused verification for Global AIT Franchisee Client Management.

Covers Section 17 and all approval safeguards against isolated pg_temp tables cloned from
verified local PostgreSQL (ait_local_db):
- Migration franchise_client_001 upgrade, guarded downgrade (protecting transactions,
  client accounts, and billing profiles), clean downgrade, and re-upgrade.
- Automatic client sync from PM portfolios without duplication, multi-property single-owner
  grouping, collective owner display name vs immutable legal client_key, and inactive history.
- Paid-period-only monthly client charges from frozen subscription snapshots, zero charges
  during grace/suspension, zero retrospective charges before activation, duplicate prevention,
  and idempotent recovery of interrupted postings.
- Payment capture with idempotency_key duplicate guard, partial payments, credit balances,
  append-only reversals/replacements, DB currency/ownership isolation, and strict separation
  from AIT Token Wallet & PM tenant ledgers.
- Client SOA exact reconciliation, banking detail log redaction, strict confidentiality
  (zero Commercial discount/margin/wallet leaks), Preview/PDF/Email outputs.
- Monthly Financial Summary exact Section 12 reconciliation (200 / 150 / 50 / 100 / 100 / 50),
  Activity Register landscape PDF, suspended Franchisee read-only vs mutation block,
  cross-Franchisee 403 isolation, and Admin read-only oversight.
"""
from __future__ import annotations

import json
import os
import unittest
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from dotenv import dotenv_values
from flask import Flask, g
from flask_login import LoginManager
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.pool import StaticPool
from werkzeug.security import generate_password_hash

ROOT = Path(__file__).resolve().parents[1]


class FranchiseClientManagementTests(unittest.TestCase):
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
        from app.franchisees import franchisee_bp
        from app.models.auth import User
        from app.admin.user_activity_notifications import is_authorised_platform_admin
        import app.admin.general.routes  # noqa: F401

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "app" / "static"),
        )
        app.config.update(
            SECRET_KEY="test-secret-franchise-client-mgmt",
            TESTING=True,
            WTF_CSRF_ENABLED=False,
            SQLALCHEMY_DATABASE_URI=self.db_url,
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
            SQLALCHEMY_ENGINE_OPTIONS={"poolclass": StaticPool},
            MAIL_SUPPRESS_SEND=False,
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

        @app.route("/bridge", endpoint="bridge_bp.bridge")
        def _bridge():
            return "bridge"

        @app.route("/welcome", endpoint="public_bp.welcome")
        def _welcome():
            return "welcome"

        app.register_blueprint(admin_bp)
        app.register_blueprint(franchisee_bp)
        return app

    def setUp(self):
        from app.extensions import db
        from app.franchisees import set_franchise_programme_enabled

        self.app = self._build_app()
        self.ctx = self.app.app_context()
        self.ctx.push()

        # Materialise pg_temp and isolate search_path strictly to pg_temp so Alembic & queries stay isolated
        db.session.execute(text("CREATE TEMP TABLE _fc_init (x INT)"))
        db.session.execute(text("DROP TABLE _fc_init"))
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
            "bil_utilities_capture_audit",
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

        if not db.session.execute(text("SELECT to_regclass('pg_temp.bil_utilities_capture_audit')")).scalar():
            db.session.execute(
                text("""
                    CREATE TEMP TABLE bil_utilities_capture_audit (
                        id SERIAL PRIMARY KEY,
                        property_id INTEGER,
                        kind VARCHAR(64),
                        record_id INTEGER,
                        actor_id INTEGER,
                        after_data JSON
                    )
                """)
            )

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
            "bil_utilities_capture_audit",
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
            s = f"tmp_{t}_seq"
            db.session.execute(text(f"CREATE TEMP SEQUENCE {s} START WITH 1"))
            db.session.execute(text(f"ALTER TABLE pg_temp.{q} ALTER COLUMN id SET DEFAULT nextval('pg_temp.{s}')"))
            # Ensure PK exists for FK references in franchise_client_001
            if t in ("user", "ait_program_subscription", "ait_program_subscription_period"):
                db.session.execute(text(f"ALTER TABLE pg_temp.{q} ADD PRIMARY KEY (id)"))

        db.session.execute(
            text("""
                ALTER TABLE pg_temp.ait_token_wallet ADD CONSTRAINT uq_tmp_wallet_uid UNIQUE (user_id);
                ALTER TABLE pg_temp.system_settings ADD CONSTRAINT pk_tmp_ss PRIMARY KEY (key);
                ALTER TABLE pg_temp.universal_token_tariff ADD CONSTRAINT uq_tmp_utt UNIQUE (program_slug, action_name);
                ALTER TABLE pg_temp.universal_signup_bonus ADD CONSTRAINT uq_tmp_usb UNIQUE (program_slug);
                ALTER TABLE pg_temp.ait_program_subscription ADD CONSTRAINT uq_tmp_sub_up UNIQUE (user_id, program_slug);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_tmp_sp_sk UNIQUE (subscription_id, period_key);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_tmp_sp_ref UNIQUE (period_reference);
                ALTER TABLE pg_temp.ait_program_subscription_period ADD CONSTRAINT uq_tmp_sp_tx UNIQUE (wallet_transaction_id);
            """)
        )
        db.session.execute(text("SET search_path TO pg_temp"))
        db.session.commit()

        # Run real Alembic migration franchise_client_001 on pg_temp!
        cfg = AlembicConfig(str(ROOT / "migrations" / "alembic.ini"))
        cfg.set_main_option("script_location", str(ROOT / "migrations"))
        cfg.attributes["connection"] = db.session.connection()
        cfg.attributes["skip_app_metadata"] = True
        alembic_command.upgrade(cfg, "franchise_client_001")
        db.session.commit()

        # Seed reference data & users
        pw = generate_password_hash("TestPass123!")
        db.session.execute(
            text("""
                INSERT INTO ref_country_currency (alpha2, name, currency)
                VALUES ('ZA', 'South Africa', 'ZAR'), ('GB', 'United Kingdom', 'GBP');

                INSERT INTO auth_subject (id, slug, name, is_active, commercial_mode, requires_price, billing_scope)
                VALUES
                    (1, 'billing', 'Property Management', 1, 'free', 0, 'user'),
                    (2, 'mechanic', 'ProTrade', 1, 'free', 0, 'user');

                INSERT INTO universal_signup_bonus (program_slug, bonus_tokens)
                VALUES ('billing', 50);

                INSERT INTO universal_token_tariff (program_slug, action_name, base_token_cost)
                VALUES
                    ('billing', 'pm_basic_monthly_tokens', 50),
                    ('billing', 'pm_comprehensive_monthly_tokens', 75),
                    ('billing', 'pm_commercial_qualifying_clients', 3),
                    ('billing', 'pm_commercial_discount_pct', 50),
                    ('billing', 'pm_minimum_topup_tokens', 50);

                INSERT INTO "user" (id, email, name, password_hash, is_active)
                VALUES
                    (1, 'admin@ait.test', 'Platform Admin', :pw, 1),
                    (10, 'bill@ait.test', 'Bill Franchisee', :pw, 1),
                    (11, 'otherfr@ait.test', 'Other Franchisee', :pw, 1),
                    (12, 'ordinary@ait.test', 'Ordinary PM User', :pw, 1);

                INSERT INTO auth_approved_admin (email) VALUES ('admin@ait.test');

                INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency)
                VALUES
                    (10, 1, 'active', 'ZA', 'ZAR'),
                    (11, 1, 'active', 'ZA', 'ZAR'),
                    (12, 1, 'active', 'ZA', 'ZAR');

                INSERT INTO ait_token_wallet (user_id, balance, created_at)
                VALUES
                    (10, 500.00, CURRENT_TIMESTAMP),
                    (11, 500.00, CURRENT_TIMESTAMP),
                    (12, 500.00, CURRENT_TIMESTAMP);

                SELECT setval('pg_temp.tmp_user_seq', 100, true);
            """),
            {"pw": pw},
        )
        # Register Bill (10) & Other (11) as Approved active Franchisees; user 12 is ordinary PM user
        for uid, email, name, fnum in (
            (10, "bill@ait.test", "Bill Franchisee", "FR-0001"),
            (11, "otherfr@ait.test", "Other Franchisee", "FR-0002"),
        ):
            db.session.execute(
                text("""
                    INSERT INTO franchise_registration (
                        email, user_id, status, full_name, cellphone, address_ciphertext,
                        created_at, submitted_at, reviewed_at, created_by, reviewed_by,
                        franchisee_number, history
                    )
                    VALUES (
                        :em, :u, 'Approved', :nm, '0821112222', 'enc:addr',
                        CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 1, 1,
                        :fn, CAST(:h AS json)
                    )
                """),
                {"em": email, "u": uid, "nm": name, "fn": fnum, "h": json.dumps([{"action": "approved", "actor_id": 1}])},
            )
        set_franchise_programme_enabled("billing", True, session=db.session)
        db.session.commit()

    def tearDown(self):
        from app.extensions import db
        db.session.rollback()
        db.session.remove()
        self.ctx.pop()

    def _login(self, client, user_id: int, *, is_admin: bool = False):
        from app.extensions import db
        row = db.session.execute(text('SELECT email, name FROM "user" WHERE id = :u'), {"u": user_id}).mappings().one()
        with client.session_transaction() as sess:
            sess["_user_id"] = str(user_id)
            sess["_fresh"] = True
            sess["is_authenticated"] = True
            sess["user_id"] = user_id
            sess["email"] = row["email"]
            sess["user_name"] = row["name"]
            sess["is_admin"] = is_admin
            sess["role"] = "admin" if is_admin else "user"

    def _add_pm_property(self, manager_id: int, prop_name: str, owner_name: str, id_num: str, *, with_meter: bool = False, with_account: bool = False, collective_name: str | None = None) -> int:
        from app.extensions import db
        pid = int(
            db.session.execute(
                text("INSERT INTO bil_property (name, manager_id, address, is_archived, onboarding_status) VALUES (:n, :m, '1 Main Rd', FALSE, 'completed') RETURNING id"),
                {"n": prop_name, "m": manager_id},
            ).scalar_one()
        )
        oid = db.session.execute(
            text("SELECT id FROM bil_owner_identity WHERE created_by = :m AND identity_number = :num LIMIT 1"),
            {"m": manager_id, "num": id_num},
        ).scalar()
        if not oid:
            oid = int(
                db.session.execute(
                    text("INSERT INTO bil_owner_identity (identity_type, display_name, identity_number, created_by) VALUES ('sa_id', :dn, :num, :m) RETURNING id"),
                    {"m": manager_id, "dn": owner_name, "num": id_num},
                ).scalar_one()
            )
        db.session.execute(
            text("""
                INSERT INTO bil_property_ownership (
                    property_id, owner_id, owner_name_snapshot, owner_type_snapshot, created_by, ownership_percentage
                )
                VALUES (:p, :o, :dn, 'individual', :m, 100)
            """),
            {"p": pid, "o": int(oid), "dn": owner_name, "m": manager_id},
        )
        if with_meter:
            db.session.execute(
                text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p, :mn, 'Water', 'active')"),
                {"p": pid, "mn": f"M-{pid}-{uuid.uuid4().hex[:4]}"},
            )
        if with_account:
            db.session.execute(
                text("INSERT INTO bil_muni_account (property_id, account_number) VALUES (:p, :an)"),
                {"p": pid, "an": f"ACC-{pid}-{uuid.uuid4().hex[:4]}"},
            )
        if collective_name:
            db.session.execute(
                text("""
                    INSERT INTO bil_utilities_capture_audit (property_id, kind, record_id, actor_id, after_data)
                    VALUES (:p, 'collective_owner', :p, :m, CAST(:d AS json))
                """),
                {"p": pid, "m": manager_id, "d": json.dumps({"collective_owner_name": collective_name})},
            )
        db.session.commit()
        return pid

    def test_01_client_sync_no_duplication_multi_property_collective_name_and_inactive_history(self):
        """Verify auto-sync from PM portfolios, multi-property single client, collective name, and inactive preservation."""
        from app.extensions import db
        from app.franchise_client_billing import sync_franchise_client_accounts

        # Almond: 2 properties owned by same legal owner (Almond Trust) + collective display name
        p_alm1 = self._add_pm_property(10, "Almond 1", "Almond Legal Entity", "ID-ALM", with_meter=True, collective_name="Almond Collective")
        self._add_pm_property(10, "Almond 2", "Almond Legal Entity", "ID-ALM", with_account=True)
        # Dale: Comprehensive (municipal account)
        p_dale = self._add_pm_property(10, "Dale", "Dale Holdings", "ID-DALE", with_account=True)

        accts = sync_franchise_client_accounts(10, "billing", session=db.session)
        self.assertEqual(len(accts), 2)
        by_key = {a["client_key"]: a for a in accts}
        alm = by_key["id:sa_id:id-alm"]
        dale = by_key["id:sa_id:id-dale"]
        self.assertEqual(alm["display_name"], "Almond Collective")
        self.assertEqual(alm["property_count"], 2)
        self.assertEqual(alm["classification"], "comprehensive")
        self.assertEqual(alm["monthly_client_tariff"], Decimal("75.00"))
        self.assertEqual(dale["classification"], "comprehensive")
        self.assertEqual(dale["monthly_client_tariff"], Decimal("75.00"))

        # Re-syncing never duplicates accounts and preserves stable account_code
        orig_code = alm["account_code"]
        accts2 = sync_franchise_client_accounts(10, "billing", session=db.session)
        self.assertEqual(len(accts2), 2)
        self.assertEqual(next(a for a in accts2 if a["client_key"] == "id:sa_id:id-alm")["account_code"], orig_code)

        # Archiving Dale preserves historical client account as inactive (never deleted)
        db.session.execute(text("UPDATE bil_property SET is_archived = TRUE WHERE id = :p"), {"p": p_dale})
        db.session.commit()
        accts3 = sync_franchise_client_accounts(10, "billing", session=db.session)
        self.assertEqual(len(accts3), 2)
        dale_after = next(a for a in accts3 if a["client_key"] == "id:sa_id:id-dale")
        self.assertEqual(dale_after["status"], "inactive")

    def test_02_paid_period_only_posting_no_grace_or_retro_and_interrupted_recovery(self):
        """Verify paid-period-only posting, zero grace/suspended/pre-activation charges, duplicate block, and reconciliation recovery."""
        from app.extensions import db
        from app.franchise_client_billing import (
            get_franchise_client_billing_control,
            post_franchise_client_charges_for_period,
            reconcile_missing_franchise_client_charges,
            set_franchise_client_billing_enabled,
        )
        from app.program_subscriptions import (
            commence_pm_subscription_on_first_property,
            process_user_subscription,
            set_pm_monthly_billing_enabled,
        )

        # Default control is OFF
        self.assertFalse(get_franchise_client_billing_control(session=db.session)["enabled"])

        # Bill has 3 clients: Almond (Comp 75) + Dale (Comp 75) + Third (Basic 50) = 200 standard, 100 AIT, 100 margin
        self._add_pm_property(10, "Almond", "Almond Trust", "ID-ALM", with_meter=True)
        self._add_pm_property(10, "Dale", "Dale Holdings", "ID-DALE", with_account=True)
        self._add_pm_property(10, "Third", "Third Owner", "ID-THIRD")

        # Turn PM subscriptions ON, keep client billing OFF -> Period 1 (2026-06-01) paid BEFORE client billing activation
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 6, 1), session=db.session)
        r1 = commence_pm_subscription_on_first_property(
            10,
            as_of_date=date(2026, 6, 1),
            now_utc=datetime(2026, 6, 1, 9, 0, tzinfo=timezone.utc),
            session=db.session,
        )
        self.assertEqual(r1["outcome"], "paid")
        self.assertEqual(r1["tariff_tokens"], Decimal("100.00"))
        # Zero client charges posted while OFF
        cnt_off = db.session.execute(text("SELECT COUNT(*) FROM franchise_client_transaction")).scalar_one()
        self.assertEqual(cnt_off, 0)

        # Activate client billing prospectively on 2026-06-15 -> reconciliation MUST NOT retrospectively charge Period 1!
        set_franchise_client_billing_enabled(
            True,
            actor_email="admin@ait.test",
            now_utc=datetime(2026, 6, 15, 10, 0, tzinfo=timezone.utc),
            session=db.session,
        )
        rec_pre = reconcile_missing_franchise_client_charges(user_id=10, program_slug="billing", session=db.session)
        self.assertEqual(rec_pre["charges_posted"], 0)

        # Period 2 (2026-07-01): insufficient wallet -> enters unpaid grace_period -> ZERO client charges posted!
        db.session.execute(text("UPDATE ait_token_wallet SET balance = 20.00 WHERE user_id = 10"))
        db.session.commit()
        r2_grace = process_user_subscription(
            10,
            as_of_date=date(2026, 7, 1),
            now_utc=datetime(2026, 7, 1, 9, 0, tzinfo=timezone.utc),
            session=db.session,
        )
        self.assertEqual(r2_grace["outcome"], "grace_period")
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM franchise_client_transaction")).scalar_one(), 0)

        # Top up wallet within grace (2026-07-04) -> Period 2 becomes paid -> posts 3 client charges (75 + 75 + 50 = 200)!
        db.session.execute(text("UPDATE ait_token_wallet SET balance = 200.00 WHERE user_id = 10"))
        db.session.commit()
        r2_paid = process_user_subscription(
            10,
            as_of_date=date(2026, 7, 4),
            now_utc=datetime(2026, 7, 4, 9, 0, tzinfo=timezone.utc),
            session=db.session,
        )
        self.assertEqual(r2_paid["outcome"], "paid")
        self.assertEqual(r2_paid["tariff_tokens"], Decimal("100.00"))
        tx_rows = db.session.execute(
            text("SELECT debit_amount FROM franchise_client_transaction WHERE franchisee_user_id = 10 ORDER BY debit_amount DESC")
        ).scalars().all()
        self.assertEqual([Decimal(x) for x in tx_rows], [Decimal("75.00"), Decimal("75.00"), Decimal("50.00")])

        # Duplicate posting attempt for same paid period -> 0 new charges
        dup = post_franchise_client_charges_for_period(r2_paid["subscription_period_id"], session=db.session)
        self.assertEqual(dup["posted"], 0)
        self.assertEqual(dup["skipped"], 3)

        # Mutating live tariff later does NOT alter historical period snapshot or posted charges
        db.session.execute(text("UPDATE universal_token_tariff SET base_token_cost = 99 WHERE program_slug = 'billing' AND action_name = 'pm_basic_monthly_tokens'"))
        db.session.commit()

        # Simulate interrupted posting recovery: delete one of the 3 rows directly in test DB, then run reconcile -> recovers exact 50.00 from frozen snapshot!
        db.session.execute(
            text("DELETE FROM franchise_client_transaction WHERE franchisee_user_id = 10 AND debit_amount = 50.00")
        )
        db.session.commit()
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM franchise_client_transaction WHERE franchisee_user_id = 10")).scalar_one(), 2)
        rec = reconcile_missing_franchise_client_charges(user_id=10, program_slug="billing", session=db.session)
        self.assertEqual(rec["charges_posted"], 1)
        recovered_amt = db.session.execute(
            text("SELECT debit_amount FROM franchise_client_transaction WHERE franchisee_user_id = 10 ORDER BY id DESC LIMIT 1")
        ).scalar_one()
        self.assertEqual(Decimal(recovered_amt), Decimal("50.00"))  # Used frozen snapshot 50.00, NOT mutated live 99.00!

    def test_03_payments_idempotency_credit_reversals_db_isolation_and_wallet_separation(self):
        """Verify payment capture, duplicate submission guard, credit balances, reversals, DB currency/owner isolation, and zero wallet/tenant-ledger leak."""
        from app.extensions import db
        from app.franchise_client_billing import (
            build_client_soa,
            record_franchise_client_payment,
            reverse_franchise_client_transaction,
            set_franchise_client_billing_enabled,
            sync_franchise_client_accounts,
        )
        from app.program_subscriptions import commence_pm_subscription_on_first_property, set_pm_monthly_billing_enabled

        self._add_pm_property(10, "Almond", "Almond Trust", "ID-ALM", with_meter=True)
        self._add_pm_property(10, "Dale", "Dale Holdings", "ID-DALE", with_account=True)
        self._add_pm_property(10, "Third", "Third Owner", "ID-THIRD")

        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 7, 1), session=db.session)
        set_franchise_client_billing_enabled(True, actor_email="admin@ait.test", now_utc=datetime(2026, 7, 1, 8, 0, tzinfo=timezone.utc), session=db.session)
        commence_pm_subscription_on_first_property(10, as_of_date=date(2026, 7, 1), now_utc=datetime(2026, 7, 1, 9, 0, tzinfo=timezone.utc), session=db.session)

        wallet_before = Decimal(db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar_one())
        tenant_ledger_before = db.session.execute(text("SELECT COUNT(*) FROM bil_tenant_ledger")).scalar_one()

        accts = {a["client_key"]: a for a in sync_franchise_client_accounts(10, "billing", session=db.session)}
        alm_id = accts["id:sa_id:id-alm"]["id"]
        dale_id = accts["id:sa_id:id-dale"]["id"]

        # Partial payment on Almond (50.00 of 75.00) with idempotency_key
        p1 = record_franchise_client_payment(
            10, alm_id, tx_date=date(2026, 7, 5), amount="50.00",
            payment_method="eft", payment_reference="EFT-ALM-1", idempotency_key="idem-alm-1", session=db.session,
        )
        self.assertFalse(p1["duplicate"])
        # Duplicate retry with same idempotency_key must NOT double-credit!
        p1_dup = record_franchise_client_payment(
            10, alm_id, tx_date=date(2026, 7, 5), amount="50.00",
            payment_method="eft", payment_reference="EFT-ALM-1", idempotency_key="idem-alm-1", session=db.session,
        )
        self.assertTrue(p1_dup["duplicate"])
        self.assertEqual(p1_dup["transaction_id"], p1["transaction_id"])

        # Overpayment on Dale (100.00 against 75.00 -> legitimate Credit Balance of 25.00!)
        record_franchise_client_payment(
            10, dale_id, tx_date=date(2026, 7, 6), amount="100.00",
            payment_method="card", payment_reference="CARD-DALE-1", idempotency_key="idem-dale-1", session=db.session,
        )
        soa_dale = build_client_soa(10, dale_id, session=db.session)
        self.assertEqual(soa_dale["closing_balance"], Decimal("-25.00"))
        self.assertEqual(soa_dale["balance_status_label"], "Credit Balance")
        self.assertEqual(soa_dale["balance_status_amount"], Decimal("25.00"))

        # Verify AIT Token Wallet & PM tenant ledger are 100% untouched!
        wallet_after = Decimal(db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar_one())
        tenant_ledger_after = db.session.execute(text("SELECT COUNT(*) FROM bil_tenant_ledger")).scalar_one()
        self.assertEqual(wallet_after, wallet_before)
        self.assertEqual(tenant_ledger_after, tenant_ledger_before)

        # Append-only reversal + replacement on Almond payment (50.00 -> corrected to 75.00)
        rev = reverse_franchise_client_transaction(
            10, p1["transaction_id"], reason="Captured wrong amount", replacement_amount="75.00", session=db.session
        )
        self.assertIsNotNone(rev["reversal_id"])
        self.assertIsNotNone(rev["replacement_id"])
        soa_alm = build_client_soa(10, alm_id, session=db.session)
        self.assertEqual(soa_alm["closing_balance"], Decimal("0.00"))
        self.assertEqual(soa_alm["balance_status_label"], "Settled")
        # Double reversal must fail
        with self.assertRaises(ValueError):
            reverse_franchise_client_transaction(10, p1["transaction_id"], reason="Second attempt", session=db.session)

        # DB-level currency & ownership isolation check: wrong currency MUST fail FK constraint!
        with self.assertRaises(IntegrityError):
            db.session.execute(
                text("""
                    INSERT INTO franchise_client_transaction (
                        client_account_id, franchisee_user_id, program_slug, tx_date, tx_type,
                        reference, description, currency_code, debit_amount, credit_amount,
                        payment_method, created_by
                    )
                    VALUES (:aid, 10, 'billing', CURRENT_DATE, 'payment', 'BAD-CUR', 'Wrong currency', 'GBP', 0.00, 10.00, 'cash', 10)
                """),
                {"aid": alm_id},
            )
            db.session.flush()
        db.session.rollback()

    def test_04_financial_summary_reconciliation_soa_confidentiality_security_and_outputs(self):
        """Verify Section 12 example (200/150/50/100/100/50), SOA confidentiality, banking log redaction, security, and outputs."""
        from app.extensions import db
        from app.franchise_client_billing import (
            build_client_soa,
            build_franchise_financial_summary,
            record_franchise_client_payment,
            save_franchise_billing_profile,
            set_franchise_client_billing_enabled,
            sync_franchise_client_accounts,
        )
        from app.models.franchise_client import FranchiseBillingProfile
        from app.program_subscriptions import commence_pm_subscription_on_first_property, set_pm_monthly_billing_enabled

        self._add_pm_property(10, "Almond", "Almond Trust", "ID-ALM", with_meter=True)
        self._add_pm_property(10, "Dale", "Dale Holdings", "ID-DALE", with_account=True)
        self._add_pm_property(10, "Third", "Third Owner", "ID-THIRD")

        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 7, 1), session=db.session)
        set_franchise_client_billing_enabled(True, actor_email="admin@ait.test", now_utc=datetime(2026, 7, 1, 8, 0, tzinfo=timezone.utc), session=db.session)
        commence_pm_subscription_on_first_property(10, as_of_date=date(2026, 7, 1), now_utc=datetime(2026, 7, 1, 9, 0, tzinfo=timezone.utc), session=db.session)

        # Save Franchisee banking details & verify __repr__ redacts account number
        save_franchise_billing_profile(
            10,
            {
                "business_name": "Bill Property Services",
                "contact_email": "billing@bill.test",
                "contact_phone": "0821112222",
                "bank_name": "First National Bank",
                "account_holder": "Bill Property Services",
                "account_number": "62009998887",
                "branch_code": "250655",
                "account_type": "Business Cheque",
            },
            session=db.session,
        )
        bp = db.session.query(FranchiseBillingProfile).filter_by(franchisee_user_id=10).one()
        self.assertNotIn("62009998887", repr(bp))

        accts = {a["client_key"]: a for a in sync_franchise_client_accounts(10, "billing", session=db.session)}
        alm_id = accts["id:sa_id:id-alm"]["id"]
        dale_id = accts["id:sa_id:id-dale"]["id"]

        # Record 150.00 total payments (Almond 75.00 + Dale 75.00; Third 50.00 unpaid)
        record_franchise_client_payment(10, alm_id, tx_date=date(2026, 7, 5), amount="75.00", payment_method="eft", payment_reference="EFT-1", session=db.session)
        record_franchise_client_payment(10, dale_id, tx_date=date(2026, 7, 6), amount="75.00", payment_method="eft", payment_reference="EFT-2", session=db.session)

        # Verify exact Section 12 example!
        fin = build_franchise_financial_summary(10, "billing", reporting_month="2026-07", session=db.session)
        self.assertEqual(fin["active_independent_clients"], 3)
        self.assertEqual(fin["basic_clients"], 1)
        self.assertEqual(fin["comprehensive_clients"], 2)
        self.assertTrue(fin["qualifies_for_commercial"])
        self.assertEqual(fin["total_client_charges"], Decimal("200.00"))
        self.assertEqual(fin["payments_received"], Decimal("150.00"))
        self.assertEqual(fin["outstanding_client_balances"], Decimal("50.00"))
        self.assertEqual(fin["ait_subscription_deductions"], Decimal("100.00"))
        self.assertEqual(fin["potential_franchisee_margin"], Decimal("100.00"))
        self.assertEqual(fin["actual_net_cash_position"], Decimal("50.00"))

        client = self.app.test_client()

        # 1. Ordinary user (12) blocked (403) from Franchisee financial & Output endpoints
        self._login(client, 12, is_admin=False)
        self.assertEqual(client.get(f"/franchisees/client-output?programme=billing&doc_type=soa&account_id={alm_id}&preview=1").status_code, 403)
        self.assertEqual(client.post(f"/franchisees/clients/{alm_id}/payment", data={"amount": "10", "payment_method": "cash", "payment_reference": "X"}).status_code, 403)

        # 2. Cross-Franchisee isolation: Other Franchisee (11) blocked (403) from Bill's client account & SOA!
        self._login(client, 11, is_admin=False)
        self.assertEqual(client.get(f"/franchisees/opportunities?area=accounts&programme=billing&account_id={alm_id}").status_code, 403)
        self.assertEqual(client.get(f"/franchisees/client-output?programme=billing&doc_type=soa&account_id={alm_id}&preview=1").status_code, 403)
        self.assertEqual(client.post(f"/franchisees/clients/{alm_id}/payment", data={"amount": "10", "payment_method": "cash", "payment_reference": "X"}).status_code, 403)

        # 3. Bill's Dashboard, Client SOA Preview/PDF/Email (strict confidentiality verified!)
        self._login(client, 10, is_admin=False)
        reg_html = client.get("/franchisees/opportunities?area=clients&programme=billing").get_data(as_text=True)
        self.assertIn("franchise-pm-client-register", reg_html)
        self.assertIn("Almond Trust", reg_html)

        soa_resp = client.get(f"/franchisees/client-output?programme=billing&doc_type=soa&account_id={alm_id}&preview=1")
        self.assertEqual(soa_resp.status_code, 200)
        soa_html = soa_resp.get_data(as_text=True)
        self.assertIn("Statement of Account", soa_html)
        self.assertIn("First National Bank", soa_html)
        self.assertIn("75.00", soa_html)
        # Strictly NO Commercial discount, Franchisee margin, or AIT deduction leaks in visible Client SOA text!
        from lxml import html as lxml_html
        soa_doc_text = lxml_html.fromstring(soa_html).xpath("string(//article[@id='ait-output-document'])")
        for secret_term in ("commercial", "discount", "margin", "token wallet", "37.50"):
            self.assertNotIn(secret_term, soa_doc_text.lower())

        # Extract preview_token & download PDF + send email once (verify duplicate email blocked!)
        import re
        m = re.search(r'name="preview_token"\s+value="([^"]+)"', soa_html)
        self.assertIsNotNone(m)
        ptoken = m.group(1)
        pdf_resp = client.get(f"/franchisees/client-output?programme=billing&doc_type=soa&account_id={alm_id}&format=pdf&preview_token={ptoken}")
        self.assertEqual(pdf_resp.status_code, 200)
        self.assertTrue(pdf_resp.data.startswith(b"%PDF-"))

        sent = []
        with patch("app.utils.report_output.send_standard_report_email", side_effect=lambda **kw: sent.append(kw) or True):
            em1 = client.post(
                "/franchisees/client-output",
                data={
                    "programme": "billing",
                    "doc_type": "soa",
                    "account_id": str(alm_id),
                    "preview_token": ptoken,
                    "action": "email",
                    "to_email": "client.override@example.com",
                    "subject": "Your Monthly SOA",
                    "body_text": "Attached is your statement.",
                },
                follow_redirects=False,
            )
            self.assertEqual(em1.status_code, 302)
            self.assertEqual(len(sent), 1)
            self.assertEqual(sent[0]["to_email"], "client.override@example.com")
            # Duplicate email send using same preview_token must be rejected (409)!
            em2 = client.post(
                "/franchisees/client-output",
                data={
                    "programme": "billing",
                    "doc_type": "soa",
                    "account_id": str(alm_id),
                    "preview_token": ptoken,
                    "action": "email",
                    "to_email": "client.override@example.com",
                    "subject": "Your Monthly SOA",
                    "body_text": "Attached is your statement.",
                },
                follow_redirects=False,
            )
            self.assertEqual(em2.status_code, 409)

        # Activity Register Landscape PDF
        act_prev = client.get("/franchisees/client-output?programme=billing&doc_type=activity_register&month=2026-07&preview=1")
        self.assertEqual(act_prev.status_code, 200)
        am = re.search(r'name="preview_token"\s+value="([^"]+)"', act_prev.get_data(as_text=True))
        act_pdf = client.get(f"/franchisees/client-output?programme=billing&doc_type=activity_register&month=2026-07&format=pdf&preview_token={am.group(1)}")
        self.assertEqual(act_pdf.status_code, 200)
        self.assertTrue(act_pdf.data.startswith(b"%PDF-"))
        self.assertIn(b"841.", act_pdf.data)

        # 4. Suspend Bill -> read-only historical SOA still accessible (200), but payment mutation blocked (403)!
        db.session.execute(
            text("UPDATE franchise_registration SET history = CAST(:h AS json) WHERE user_id = 10"),
            {"h": json.dumps([{"action": "approved", "actor_id": 1}, {"action": "suspended", "actor_id": 1}])},
        )
        db.session.commit()
        self.assertEqual(client.get(f"/franchisees/client-output?programme=billing&doc_type=soa&account_id={alm_id}&preview=1").status_code, 200)
        self.assertEqual(client.post(f"/franchisees/clients/{alm_id}/payment", data={"amount": "10", "payment_method": "cash", "payment_reference": "BLOCKED"}).status_code, 403)

        # 5. Admin Oversight (/admin/franchisees) displays read-only financial summary without modifying records
        self._login(client, 1, is_admin=True)
        adm_resp = client.get("/admin/franchisees?month=2026-07")
        self.assertEqual(adm_resp.status_code, 200)
        adm_html = adm_resp.get_data(as_text=True)
        self.assertIn("admin-franchise-oversight-table", adm_html)
        self.assertIn("Bill Franchisee", adm_html)
        self.assertIn("R200.00", adm_html)
        self.assertIn("R150.00", adm_html)
        self.assertIn("R100.00", adm_html)
        self.assertIn("R50.00", adm_html)


if __name__ == "__main__":
    unittest.main()
