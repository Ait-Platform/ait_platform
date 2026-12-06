"""Focused verification for the Property Management Commercial Growth Incentive policy.

Covers all approved Franchise-gated Commercial Growth Incentive rules against isolated
pg_temp tables cloned from verified local PostgreSQL (ait_local_db):
- Commercial discount requires BOTH an active Franchise registration applicable to
  Property Management AND at least the configured minimum independent clients (default 3).
- Ordinary PM users pay 100% of combined Basic & Comprehensive tariffs irrespective of
  client count and never see Commercial discount rules, thresholds, or Franchisee margins.
- Qualifying Franchisees receive the configured discount (default 50%) across their entire
  combined monthly tariff, including the first client.
- Public /billing/price displays Basic and Comprehensive only.
- Unassigned properties and multi-property single-owner portfolios cannot game Commercial.
- Dynamic Admin tariff configuration, exact Decimal cent-rounding, mid-cycle next-renewal
  updates, immutable historical snapshots, fractional wallet debits, and landscape Admin
  PM Activity Register Preview / Print / PDF / Email outputs.
"""
from __future__ import annotations

import json
import os
import unittest
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from dotenv import dotenv_values
from flask import Flask, g
from flask_login import LoginManager
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool
from werkzeug.security import generate_password_hash

ROOT = Path(__file__).resolve().parents[1]


class PMCommercialGrowthIncentiveTests(unittest.TestCase):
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
            SECRET_KEY="test-secret-pm-commercial-growth",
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
        from app.franchisees import set_franchise_programme_enabled

        self.app = self._build_app()
        self.ctx = self.app.app_context()
        self.ctx.push()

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
            "franchise_registration",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
            "bil_municipal_statement",
            "bil_tenant",
            "subject_country_price",
            "subject_pricing_product",
        )
        for tbl in cloned_tables:
            clean = tbl.strip('"')
            exists = db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"public.{clean}"}).scalar()
            if exists:
                db.session.execute(text(f"CREATE TEMP TABLE {tbl} (LIKE public.{tbl} INCLUDING DEFAULTS)"))

        # Ensure pg_temp.franchise_registration exists even on local DBs without the franchise migration
        if not db.session.execute(text("SELECT to_regclass('pg_temp.franchise_registration')")).scalar():
            db.session.execute(
                text("""
                    CREATE TEMP TABLE franchise_registration (
                        id INTEGER PRIMARY KEY,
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
            "franchise_registration",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
            "bil_municipal_statement",
            "bil_tenant",
        )
        for t in seq_tables:
            if not db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"pg_temp.{t}"}).scalar():
                continue
            q = f'"{t}"' if t == "user" else t
            s = f"tmp_{t}_seq"
            db.session.execute(text(f"CREATE TEMP SEQUENCE {s} START WITH 1"))
            db.session.execute(text(f"ALTER TABLE pg_temp.{q} ALTER COLUMN id SET DEFAULT nextval('pg_temp.{s}')"))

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

        pw = generate_password_hash("TestPass123!")
        db.session.execute(
            text("""
                INSERT INTO ref_country_currency (alpha2, name, currency)
                VALUES ('ZA', 'South Africa', 'ZAR'), ('GB', 'United Kingdom', 'GBP');

                INSERT INTO auth_subject (id, slug, name, is_active, commercial_mode, requires_price, billing_scope)
                VALUES
                    (1, 'billing', 'Property Management', 1, 'free', 0, 'user'),
                    (2, 'budget', 'BudgetCash', 1, 'free', 0, 'user');

                INSERT INTO universal_signup_bonus (program_slug, bonus_tokens)
                VALUES ('billing', 50), ('budget', 50);

                INSERT INTO universal_token_tariff (program_slug, action_name, base_token_cost)
                VALUES
                    ('billing', 'pm_basic_monthly_tokens', 50),
                    ('billing', 'pm_comprehensive_monthly_tokens', 75),
                    ('billing', 'pm_commercial_qualifying_clients', 3),
                    ('billing', 'pm_commercial_discount_pct', 50),
                    ('billing', 'pm_minimum_topup_tokens', 50),
                    ('billing', 'pm_commercial_additional_rate_pct', 50);

                INSERT INTO "user" (id, email, name, password_hash, is_active)
                VALUES (1, 'admin@ait.test', 'Platform Admin', :pw, 1);

                INSERT INTO auth_approved_admin (email) VALUES ('admin@ait.test');

                SELECT setval('pg_temp.tmp_user_seq', 100, true);
            """),
            {"pw": pw},
        )
        set_franchise_programme_enabled("billing", True, session=db.session)
        db.session.commit()

    def tearDown(self):
        from app.extensions import db
        db.session.rollback()
        db.session.remove()
        self.ctx.pop()

    def _create_user(self, name: str, email_prefix: str) -> int:
        from app.extensions import db
        email = f"{email_prefix}-{uuid.uuid4().hex[:6]}@ait.test"
        uid = int(
            db.session.execute(
                text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (:e, :n, :p, 1) RETURNING id'),
                {"e": email, "n": name, "p": generate_password_hash("TestPass123!")},
            ).scalar_one()
        )
        db.session.execute(
            text("INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency) VALUES (:u, 1, 'active', 'ZA', 'ZAR')"),
            {"u": uid},
        )
        db.session.execute(
            text("INSERT INTO ait_token_wallet (user_id, balance, created_at) VALUES (:u, 0.00, CURRENT_TIMESTAMP)"),
            {"u": uid},
        )
        db.session.commit()
        return uid

    def _set_wallet(self, user_id: int, amount: Decimal) -> None:
        from app.extensions import db
        db.session.execute(
            text("UPDATE ait_token_wallet SET balance = :b WHERE user_id = :u"),
            {"b": amount, "u": user_id},
        )
        db.session.commit()

    def _register_franchisee(self, user_id: int, *, status: str = "Approved", suspended: bool = False) -> int:
        from app.extensions import db
        email = db.session.execute(text('SELECT lower(email) FROM "user" WHERE id = :u'), {"u": user_id}).scalar_one()
        fr_num = f"FR-{uuid.uuid4().hex[:5].upper()}" if status == "Approved" else None
        hist = [{"action": "approved", "actor_id": 1, "at": "2026-06-01T10:00:00+00:00"}]
        if suspended:
            hist.append({"action": "suspended", "actor_id": 1, "at": "2026-06-02T10:00:00+00:00"})
        rid = int(
            db.session.execute(
                text("""
                    INSERT INTO franchise_registration (
                        email, user_id, status, full_name, cellphone, address_ciphertext,
                        created_at, submitted_at, reviewed_at, created_by, reviewed_by,
                        franchisee_number, history
                    )
                    VALUES (
                        :email, :uid, :status, 'Test Franchisee', '0821234567', 'enc:addr',
                        CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 1, 1,
                        :fnum, CAST(:hist AS json)
                    )
                    RETURNING id
                """),
                {"email": email, "uid": user_id, "status": status, "fnum": fr_num, "hist": json.dumps(hist)},
            ).scalar_one()
        )
        db.session.commit()
        return rid

    def _add_property(
        self,
        manager_id: int,
        prop_name: str,
        owner_name: str | None = None,
        owner_id_number: str | None = None,
        *,
        with_meter: bool = False,
        with_account: bool = False,
    ) -> int:
        from app.extensions import db
        pid = int(
            db.session.execute(
                text("INSERT INTO bil_property (name, manager_id, address, is_archived, onboarding_status) VALUES (:n, :m, '', FALSE, 'completed') RETURNING id"),
                {"n": prop_name, "m": manager_id},
            ).scalar_one()
        )
        if owner_name:
            id_num = owner_id_number or f"ID-{uuid.uuid4().hex[:8]}"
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
                {"p": pid, "mn": f"MTR-{pid}-{uuid.uuid4().hex[:4]}"},
            )
        if with_account:
            db.session.execute(
                text("INSERT INTO bil_muni_account (property_id, account_number) VALUES (:p, :an)"),
                {"p": pid, "an": f"ACC-{pid}-{uuid.uuid4().hex[:4]}"},
            )
        db.session.commit()
        return pid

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

    def test_01_pricing_matrix_and_amendment_item_9(self):
        """Verify 1/2/3/4 clients across ordinary PM user vs qualifying Franchisee, including Amendment #9."""
        from app.extensions import db
        from app.program_billing.pm_pricing import classify_manager_portfolio

        ordinary_id = self._create_user("Ordinary Manager", "ord")
        franchisee_id = self._create_user("Franchisee Manager", "fr")
        self._register_franchisee(franchisee_id)

        # 1 client Basic (50) -> Comprehensive (75)
        p1 = self._add_property(franchisee_id, "Almond", "Owner A", "A-1")
        s = classify_manager_portfolio(franchisee_id, session=db.session)
        self.assertEqual((s["classification"], s["monthly_tariff"], s["qualifies_for_commercial"]), ("basic", Decimal("50.00"), False))

        db.session.execute(text("INSERT INTO bil_muni_account (property_id, account_number) VALUES (:p, 'ACC-A1')"), {"p": p1})
        db.session.commit()
        s = classify_manager_portfolio(franchisee_id, session=db.session)
        self.assertEqual((s["classification"], s["monthly_tariff"]), ("comprehensive", Decimal("75.00")))

        # 2 clients: Almond (Comp 75) + Dale (Basic 50) = 125.00 (no Commercial discount)
        self._add_property(franchisee_id, "Dale", "Owner B", "B-1")
        s = classify_manager_portfolio(franchisee_id, session=db.session)
        self.assertEqual(s["classification"], "standard_multi_client")
        self.assertFalse(s["qualifies_for_commercial"])
        self.assertEqual(s["standard_total"], Decimal("125.00"))
        self.assertEqual(s["discount_total"], Decimal("0.00"))
        self.assertEqual(s["monthly_tariff"], Decimal("125.00"))

        # Amendment #9 exact scenario: 3 clients (2 Comp + 1 Basic = 200.00 combined standard)
        self._add_property(franchisee_id, "Cedar", "Owner C", "C-1", with_meter=True)
        self._add_property(ordinary_id, "Ord1", "Ord Owner 1", "O-1", with_account=True)
        self._add_property(ordinary_id, "Ord2", "Ord Owner 2", "O-2")
        self._add_property(ordinary_id, "Ord3", "Ord Owner 3", "O-3", with_meter=True)

        ord_s = classify_manager_portfolio(ordinary_id, session=db.session)
        self.assertFalse(ord_s["is_active_franchisee"])
        self.assertFalse(ord_s["qualifies_for_commercial"])
        self.assertEqual(ord_s["classification"], "standard_multi_client")
        self.assertEqual(ord_s["standard_total"], Decimal("200.00"))
        self.assertEqual(ord_s["discount_total"], Decimal("0.00"))
        self.assertEqual(ord_s["monthly_tariff"], Decimal("200.00"))
        self.assertEqual(ord_s["potential_franchisee_margin_total"], Decimal("0.00"))

        fr_s = classify_manager_portfolio(franchisee_id, session=db.session)
        self.assertTrue(fr_s["is_active_franchisee"])
        self.assertTrue(fr_s["is_franchise_eligible"])
        self.assertTrue(fr_s["qualifies_for_commercial"])
        self.assertEqual(fr_s["classification"], "commercial")
        self.assertEqual(fr_s["standard_total"], Decimal("200.00"))
        self.assertEqual(fr_s["discount_total"], Decimal("100.00"))
        self.assertEqual(fr_s["monthly_tariff"], Decimal("100.00"))
        self.assertEqual(fr_s["potential_franchisee_margin_total"], Decimal("100.00"))
        self.assertEqual(sum((c["ait_charge"] for c in fr_s["clients"]), Decimal("0.00")), Decimal("100.00"))

        # 4th client (Basic 50 -> combined 250.00 -> Franchisee 125.00 vs Ordinary 250.00)
        self._add_property(franchisee_id, "Delta", "Owner D", "D-1")
        self._add_property(ordinary_id, "Ord4", "Ord Owner 4", "O-4")
        self.assertEqual(classify_manager_portfolio(franchisee_id, session=db.session)["monthly_tariff"], Decimal("125.00"))
        self.assertEqual(classify_manager_portfolio(ordinary_id, session=db.session)["monthly_tariff"], Decimal("250.00"))

    def test_02_three_basic_three_comprehensive_and_order_independence(self):
        """Verify 3 Basic = 75.00, 3 Comprehensive = 112.50, and complete order independence."""
        from app.extensions import db
        from app.program_billing.pm_pricing import classify_manager_portfolio

        u_b3 = self._create_user("Three Basic", "b3")
        u_c3 = self._create_user("Three Comp", "c3")
        u_oa = self._create_user("Order A", "oa")
        u_ob = self._create_user("Order B", "ob")
        for uid in (u_b3, u_c3, u_oa, u_ob):
            self._register_franchisee(uid)

        for i in range(3):
            self._add_property(u_b3, f"B{i}", f"Basic {i}", f"B3-{i}")
            self._add_property(u_c3, f"C{i}", f"Comp {i}", f"C3-{i}", with_meter=True)

        # Reverse creation order
        self._add_property(u_oa, "P1", "Client 1", "ORD-1")
        self._add_property(u_oa, "P2", "Client 2", "ORD-2", with_meter=True)
        self._add_property(u_oa, "P3", "Client 3", "ORD-3", with_account=True)

        self._add_property(u_ob, "P3", "Client 3", "ORD-3", with_account=True)
        self._add_property(u_ob, "P2", "Client 2", "ORD-2", with_meter=True)
        self._add_property(u_ob, "P1", "Client 1", "ORD-1")

        self.assertEqual(classify_manager_portfolio(u_b3, session=db.session)["monthly_tariff"], Decimal("75.00"))
        self.assertEqual(classify_manager_portfolio(u_c3, session=db.session)["monthly_tariff"], Decimal("112.50"))
        sa = classify_manager_portfolio(u_oa, session=db.session)
        sb = classify_manager_portfolio(u_ob, session=db.session)
        self.assertEqual(sa["monthly_tariff"], Decimal("100.00"))
        self.assertEqual(sb["monthly_tariff"], Decimal("100.00"))
        self.assertEqual([c["ait_charge"] for c in sa["clients"]], [c["ait_charge"] for c in sb["clients"]])

    def test_03_anti_gaming_unassigned_single_owner_suspended_and_programme_gate(self):
        """Unassigned properties, multi-property single owner, suspended Franchisee, and disabled PM Franchise cannot trigger Commercial."""
        from app.extensions import db
        from app.franchisees import set_franchise_programme_enabled
        from app.program_billing.pm_pricing import classify_manager_portfolio

        u_unass = self._create_user("Unassigned Fr", "unass")
        u_mix = self._create_user("TwoPlusUnassigned Fr", "mix")
        u_single = self._create_user("Single Owner Multi", "single")
        u_susp = self._create_user("Suspended Fr", "susp")
        u_tog = self._create_user("Toggle Fr", "tog")
        for uid in (u_unass, u_mix, u_single, u_tog):
            self._register_franchisee(uid)
        self._register_franchisee(u_susp, suspended=True)

        # 3 unassigned properties -> 1 non-qualifying bucket -> Basic 50.00 (NEVER Commercial)
        for i in range(3):
            self._add_property(u_unass, f"Unassigned {i}", owner_name=None)
        su = classify_manager_portfolio(u_unass, session=db.session)
        self.assertEqual(su["qualifying_client_count"], 0)
        self.assertFalse(su["qualifies_for_commercial"])
        self.assertEqual(su["monthly_tariff"], Decimal("50.00"))

        # 2 registered clients + 1 unassigned -> qualifying_client_count=2 < 3 -> NOT Commercial
        self._add_property(u_mix, "Reg1", "Reg Owner 1", "RO-1", with_meter=True)
        self._add_property(u_mix, "Reg2", "Reg Owner 2", "RO-2")
        self._add_property(u_mix, "Unlinked3", owner_name=None)
        sm = classify_manager_portfolio(u_mix, session=db.session)
        self.assertEqual(sm["qualifying_client_count"], 2)
        self.assertFalse(sm["qualifies_for_commercial"])
        self.assertEqual(sm["monthly_tariff"], Decimal("175.00"))

        # 1 registered owner with 4 properties -> qualifying_client_count=1 -> NOT Commercial
        for i in range(4):
            self._add_property(u_single, f"Same {i}", "Shared Owner", "SHARED-1")
        ss = classify_manager_portfolio(u_single, session=db.session)
        self.assertEqual((ss["qualifying_client_count"], ss["property_count"], ss["qualifies_for_commercial"], ss["monthly_tariff"]), (1, 4, False, Decimal("50.00")))

        # Suspended Franchisee with 3 registered clients -> pays 100% standard (200.00)
        for i in range(3):
            self._add_property(u_susp, f"S{i}", f"Susp Owner {i}", f"SO-{i}", with_meter=(i < 2))
        ssusp = classify_manager_portfolio(u_susp, session=db.session)
        self.assertFalse(ssusp["is_active_franchisee"])
        self.assertFalse(ssusp["qualifies_for_commercial"])
        self.assertEqual(ssusp["monthly_tariff"], Decimal("200.00"))

        # Disable franchise_enabled_billing -> active Franchisee with 3 clients reverts to 200.00
        for i in range(3):
            self._add_property(u_tog, f"T{i}", f"Tog Owner {i}", f"TO-{i}", with_meter=(i < 2))
        self.assertEqual(classify_manager_portfolio(u_tog, session=db.session)["monthly_tariff"], Decimal("100.00"))
        set_franchise_programme_enabled("billing", False, session=db.session)
        db.session.commit()
        s_off = classify_manager_portfolio(u_tog, session=db.session)
        self.assertFalse(s_off["programme_franchise_enabled"])
        self.assertFalse(s_off["qualifies_for_commercial"])
        self.assertEqual(s_off["monthly_tariff"], Decimal("200.00"))

    def test_04_dynamic_threshold_and_odd_percentage_cent_rounding(self):
        """Verify dynamic threshold/discount updates and exact Decimal cent allocation for odd percentages."""
        from app.extensions import db
        from app.program_billing.pm_pricing import classify_manager_portfolio
        from app.program_pricing import TierTariffConfig, q2

        for pct in (0, 7, 15, 17, 33, 50, 67, 100):
            cfg = TierTariffConfig(
                program_slug="billing",
                program_label="Property Management",
                complimentary_tokens=50,
                complimentary_tokens_configured=True,
                basic_monthly_tokens=Decimal("50.00"),
                comprehensive_monthly_tokens=Decimal("75.00"),
                commercial_qualifying_clients=3,
                commercial_discount_pct=pct,
                minimum_topup_tokens=50,
            )
            items = [("c1", Decimal("75.00")), ("c2", Decimal("75.00")), ("c3", Decimal("50.00")), ("c4", Decimal("33.33"))]
            alloc = cfg.allocate_commercial_charges(items, qualifies_for_commercial=True)
            sum_ait = q2(sum((v["ait_charge"] for v in alloc["per_client"].values()), Decimal("0.00")))
            sum_disc = q2(sum((v["discount_amount"] for v in alloc["per_client"].values()), Decimal("0.00")))
            self.assertEqual(sum_ait, alloc["total_ait_charge"])
            self.assertEqual(sum_disc, alloc["total_discount"])
            self.assertEqual(q2(sum_ait + sum_disc), alloc["combined_standard"])

        # Dynamic DB config: raise threshold from 3 -> 4
        uid = self._create_user("Dyn Threshold", "dyn")
        self._register_franchisee(uid)
        for i in range(3):
            self._add_property(uid, f"D{i}", f"Dyn Owner {i}", f"DO-{i}", with_meter=(i < 2))
        self.assertEqual(classify_manager_portfolio(uid, session=db.session)["monthly_tariff"], Decimal("100.00"))

        db.session.execute(
            text("UPDATE universal_token_tariff SET base_token_cost = 4 WHERE program_slug = 'billing' AND action_name = 'pm_commercial_qualifying_clients'")
        )
        db.session.commit()
        s_t4 = classify_manager_portfolio(uid, session=db.session)
        self.assertFalse(s_t4["qualifies_for_commercial"])
        self.assertEqual(s_t4["monthly_tariff"], Decimal("200.00"))

    def test_05_mid_cycle_transitions_franchise_suspension_fractional_debit_and_immutable_snapshots(self):
        """Verify 2->3->suspension transitions apply at next renewal only, with exact fractional debit & immutable snapshots."""
        from app.extensions import db
        from app.program_pricing import q2
        from app.program_subscriptions import (
            commence_pm_subscription_on_first_property,
            process_user_subscription,
            set_pm_monthly_billing_enabled,
            sync_pm_portfolio_anchor_and_notice,
        )

        uid = self._create_user("Lifecycle Fr", "life")
        reg_id = self._register_franchisee(uid)
        self._set_wallet(uid, Decimal("1000.00"))
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 6, 1), session=db.session)

        # Period 1 (2 clients: 75 + 50 = 125.00)
        self._add_property(uid, "P1", "L1", "L-1", with_meter=True)
        p2 = self._add_property(uid, "P2", "L2", "L-2")
        r1 = commence_pm_subscription_on_first_property(uid, as_of_date=date(2026, 6, 1), session=db.session)
        self.assertEqual((r1["outcome"], r1["tariff_tokens"], r1["new_balance"]), ("paid", Decimal("125.00"), Decimal("875.00")))

        # Mid-cycle add 3rd client (Comp) -> Commercial qualifies for NEXT renewal (no immediate refund/charge!)
        self._add_property(uid, "P3", "L3", "L-3", with_meter=True)
        notice = sync_pm_portfolio_anchor_and_notice(uid, session=db.session)
        self.assertIsNotNone(notice)
        self.assertTrue(notice["qualifies_for_commercial"])
        self.assertEqual(notice["upcoming_tariff"], Decimal("100.00"))
        self.assertEqual(q2(db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = :u"), {"u": uid}).scalar()), Decimal("875.00"))

        # Make P2 Comprehensive -> 3 Comp clients = 225.00 standard -> 112.50 fractional Commercial debit!
        db.session.execute(text("INSERT INTO bil_muni_account (property_id, account_number) VALUES (:p, 'ACC-P2')"), {"p": p2})
        db.session.commit()

        r2 = process_user_subscription(uid, as_of_date=date(2026, 7, 1), session=db.session)
        self.assertEqual((r2["outcome"], r2["tariff_tokens"], r2["new_balance"]), ("paid", Decimal("112.50"), Decimal("762.50")))

        # Duplicate renewal attempt is idempotent
        r2_dup = process_user_subscription(uid, as_of_date=date(2026, 7, 1), session=db.session)
        self.assertEqual(r2_dup["outcome"], "active_current")
        self.assertEqual(q2(db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = :u"), {"u": uid}).scalar()), Decimal("762.50"))

        # Suspend Franchise registration mid-cycle -> Period 3 reverts to 225.00 (100% standard)
        db.session.execute(
            text("UPDATE franchise_registration SET history = CAST(:h AS json) WHERE id = :r"),
            {"h": json.dumps([{"action": "suspended", "actor_id": 1, "at": "2026-07-15T10:00:00+00:00"}]), "r": reg_id},
        )
        db.session.commit()
        r3 = process_user_subscription(uid, as_of_date=date(2026, 8, 1), session=db.session)
        self.assertEqual((r3["outcome"], r3["tariff_tokens"], r3["new_balance"]), ("paid", Decimal("225.00"), Decimal("537.50")))

        # Verify historical paid snapshots remained immutable & complete
        periods = db.session.execute(
            text("SELECT period_key, tariff_tokens, standard_total_tokens, retained_margin_tokens, portfolio_snapshot_json FROM ait_program_subscription_period WHERE user_id = :u ORDER BY period_start ASC"),
            {"u": uid},
        ).mappings().all()
        self.assertEqual(len(periods), 3)
        self.assertEqual(q2(periods[0]["tariff_tokens"]), Decimal("125.00"))
        self.assertEqual(q2(periods[1]["tariff_tokens"]), Decimal("112.50"))
        self.assertEqual(q2(periods[1]["retained_margin_tokens"]), Decimal("112.50"))
        self.assertEqual(q2(periods[2]["tariff_tokens"]), Decimal("225.00"))
        self.assertEqual(q2(periods[2]["retained_margin_tokens"]), Decimal("0.00"))

        p2_snap = json.loads(periods[1]["portfolio_snapshot_json"])
        self.assertEqual(p2_snap["pricing_policy_version"], "commercial-growth-incentive-v2-franchise")
        self.assertTrue(p2_snap["qualifies_for_commercial"])
        self.assertEqual(p2_snap["combined_standard_tariff"], "225.00")
        self.assertEqual(p2_snap["commercial_discount_amount"], "112.50")
        self.assertEqual(p2_snap["actual_ait_deduction"], "112.50")
        self.assertEqual(p2_snap["potential_franchisee_margin"], "112.50")

    def test_06_public_pricing_wallet_confidentiality_admin_tariffs_and_landscape_outputs(self):
        """Verify public pricing Basic/Comprehensive only, wallet confidentiality, Admin tariffs, breakdown, and landscape outputs."""
        ordinary_id = self._create_user("Ordinary UI User", "ordui")
        franchisee_id = self._create_user("Franchisee UI User", "frui")
        self._register_franchisee(franchisee_id)

        for uid in (ordinary_id, franchisee_id):
            self._add_property(uid, "PropA", "Owner 1", "U-1", with_meter=True)
            self._add_property(uid, "PropB", "Owner 2", "U-2", with_account=True)
            self._add_property(uid, "PropC", "Owner 3", "U-3")

        client = self.app.test_client()

        # 1. Public /billing/price: Basic & Comprehensive ONLY (zero Commercial / 50% / margin / Franchise disclosure)
        p_resp = client.get("/billing/price?country_code=ZA")
        self.assertEqual(p_resp.status_code, 200)
        p_html = p_resp.get_data(as_text=True)
        self.assertIn("Tier 1 &mdash; Basic", p_html)
        self.assertIn("Tier 2 &mdash; Comprehensive", p_html)
        self.assertIn("R50/month", p_html)
        self.assertIn("R75/month", p_html)
        self.assertNotIn("Tier 3", p_html)
        self.assertNotIn("Weighted monthly tariff", p_html)
        self.assertNotIn("Commercial", p_html)
        self.assertNotIn("50% discount", p_html)
        self.assertNotIn("Franchise", p_html)

        # International currency check (GB -> £50/month, £75/month)
        gb_html = client.get("/billing/price?country_code=GB").get_data(as_text=True)
        self.assertIn("£50/month", gb_html)
        self.assertIn("£75/month", gb_html)

        # 2. Ordinary PM user Token Wallet: 200 tokens, ZERO Commercial discount/margin/threshold leak
        self._login(client, ordinary_id, is_admin=False)
        w_ord = client.get("/payments/wallet/topup/billing").get_data(as_text=True)
        self.assertIn("Standard Multi-Client", w_ord)
        self.assertIn("200 tokens", w_ord)
        self.assertNotIn("Commercial Discount", w_ord)
        self.assertNotIn("Potential Franchisee Margin", w_ord)
        self.assertNotIn("pm-wallet-commercial-breakdown", w_ord)

        # Non-admin blocked from Admin Activity Register Outputs
        self.assertIn(client.get("/admin/pm-activity-register/preview").status_code, (302, 403))
        self.assertIn(client.get("/admin/pm-activity-register/pdf").status_code, (302, 403))
        self.assertIn(client.post("/admin/pm-activity-register/email", data={"recipient_email": "x@example.com"}).status_code, (302, 400, 403))

        # 3. Qualifying Franchisee Token Wallet: concise Commercial breakdown (200 -> -100 -> 100, margin 100)
        self._login(client, franchisee_id, is_admin=False)
        w_fr = client.get("/payments/wallet/topup/billing").get_data(as_text=True)
        self.assertIn("pm-wallet-commercial-breakdown", w_fr)
        self.assertIn("Commercial", w_fr)
        self.assertIn("200.00 tokens", w_fr)
        self.assertIn("-100.00 tokens", w_fr)
        self.assertIn("100.00 tokens", w_fr)
        self.assertIn("Potential Franchisee Margin", w_fr)

        # 4. Admin Tariffs (6 settings in exact order; retired key hidden)
        self._login(client, 1, is_admin=True)
        tar_html = client.get("/admin/tariffs?programme=billing").get_data(as_text=True)
        for label in (
            "Complimentary registration tokens",
            "Basic monthly tariff",
            "Comprehensive monthly tariff",
            "Commercial qualifying client count",
            "Commercial discount percentage",
            "Minimum token top-up",
        ):
            self.assertIn(label, tar_html)
        self.assertNotIn("Commercial additional client rate", tar_html)

        # 5. Admin Activity Register + Revised Breakdown + Municipal Bill Reporting Month
        reg_html = client.get(f"/admin/pm-activity-register?month=2026-06&user_id={franchisee_id}").get_data(as_text=True)
        self.assertIn("Municipal Bill Reporting Month", reg_html)
        self.assertIn("pm-register-output-bar", reg_html)
        self.assertIn("pm-tariff-breakdown-panel", reg_html)
        self.assertIn(">Client<", reg_html)
        self.assertIn(">Discount<", reg_html)
        self.assertIn(">AIT Charge<", reg_html)
        self.assertNotIn(">Weight<", reg_html)
        self.assertNotIn(">Anchor<", reg_html)
        self.assertIn("50%", reg_html)
        self.assertIn("100.00 tokens", reg_html)

        # 6. Landscape Preview
        prev_resp = client.get("/admin/pm-activity-register/preview?month=2026-06")
        self.assertEqual(prev_resp.status_code, 200)
        prev_html = prev_resp.get_data(as_text=True)
        self.assertIn("size: A4 landscape", prev_html)
        self.assertIn("Municipal Bill Reporting Month", prev_html)
        self.assertIn("Franchisee UI User", prev_html)

        # 7. Landscape PDF Download (A4 landscape = 841.89 x 595.28 pts -> width > height)
        pdf_resp = client.get("/admin/pm-activity-register/pdf?month=2026-06")
        self.assertEqual(pdf_resp.status_code, 200)
        self.assertEqual(pdf_resp.mimetype, "application/pdf")
        self.assertTrue(pdf_resp.data.startswith(b"%PDF-"))
        self.assertIn(b"841.", pdf_resp.data)
        self.assertIn(b"595.", pdf_resp.data)

        # 8. Email Output (mocked transport verifies landscape PDF attachment & recipient)
        sent = []
        with patch("app.utils.mailer.send_standard_report_email", side_effect=lambda **kw: sent.append(kw) or True):
            mail_resp = client.post(
                "/admin/pm-activity-register/email",
                data={"month": "2026-06", "recipient_email": "audit@example.com"},
                follow_redirects=False,
            )
        self.assertEqual(mail_resp.status_code, 302)
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0]["to_email"], "audit@example.com")
        self.assertTrue(sent[0]["pdf_bytes"].startswith(b"%PDF-"))
        self.assertEqual(sent[0]["filename"], "pm-activity-register-2026-06.pdf")


if __name__ == "__main__":
    unittest.main()
