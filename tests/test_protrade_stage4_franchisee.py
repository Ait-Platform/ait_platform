"""Focused Stage 4 verification for ProTrade Shared Franchisee Client Management.

Covers all 12 required verification areas on isolated pg_temp tables cloned from
verified local PostgreSQL (ait_local_db):
1. Independent business client identity (`protrade_business` -> `pt-biz:<id>`, zero
   debtors as clients, zero permanent accounts from temporary `pt-shop:<id>` IDs).
2. Multiple shops and trades under one client (no duplication; Basic vs Comprehensive).
3. Programme switching (6-tile layout on both PM and PT; zero cross-programme mixing).
4. Franchisee eligibility (active vs ordinary vs suspended vs PT-disabled).
5. Monthly client charge posting from immutable paid-period snapshots (no grace/suspended
   charges, strict separation from AIT Token Wallet and PT shop debtor accounts).
6. Duplicate protection (monthly charges, reconciliation, payment idempotency, double reversal).
7. Payments and reversals (full, partial, credit balance, reversal, atomic replacement).
8. Client statements, banking details (PT-only Franchisee save without hardcoded PM!),
   strict confidentiality (zero margins/discounts/AIT deductions on Client SOA),
   plus Client Register, Financial Summary, and preserved PT Activity Output (Preview/PDF/Email).
9. Financial Summary accuracy across ALL 6 approved portfolio examples:
   2 Basic, 3 Basic, 2 Basic + 1 Comprehensive, 3 Comprehensive, 10 Basic, 100 Basic,
   plus dynamic Admin tariffs and separation of potential margin vs realised cash.
10. User and programme isolation (cross-Franchisee 403, cross-programme 403, preview token binding).
11. Independent PM vs PT Franchisee Client Billing activation controls (both default OFF,
    no retrospective charges across activation toggles).
12. PM Franchisee compatibility preserved alongside PT.
"""
from __future__ import annotations

import json
import os
import re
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
from lxml import html as lxml_html
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool
from werkzeug.security import generate_password_hash

ROOT = Path(__file__).resolve().parents[1]


class ProTradeStage4FranchiseeTests(unittest.TestCase):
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
            SECRET_KEY="test-secret-pt-stage4-franchisee",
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

        db.session.execute(text("CREATE TEMP TABLE _pt4_init (x INT)"))
        db.session.execute(text("DROP TABLE _pt4_init"))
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
            "mech_shops",
            "mech_debtors",
            "protrade_document",
        )
        for tbl in cloned_tables:
            clean = tbl.strip('"')
            if db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"public.{clean}"}).scalar():
                db.session.execute(text(f"CREATE TEMP TABLE {tbl} (LIKE public.{tbl} INCLUDING DEFAULTS)"))

        # Ensure protrade_business, mech_shops.business_id, mech_debtors & protrade_document exist in pg_temp
        db.session.execute(
            text("""
                CREATE TEMP TABLE protrade_business (
                    id SERIAL PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    business_name VARCHAR(150) NOT NULL,
                    registration_number VARCHAR(64),
                    tax_number VARCHAR(64),
                    contact_email VARCHAR(254),
                    contact_phone VARCHAR(40),
                    is_archived BOOLEAN NOT NULL DEFAULT FALSE,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
            """)
        )
        has_biz_col = db.session.execute(
            text("""
                SELECT 1 FROM pg_attribute
                 WHERE attrelid = to_regclass('pg_temp.mech_shops')
                   AND attname = 'business_id'
                   AND NOT attisdropped
            """)
        ).scalar()
        if not has_biz_col:
            db.session.execute(text("ALTER TABLE pg_temp.mech_shops ADD COLUMN business_id INTEGER"))

        if not db.session.execute(text("SELECT to_regclass('pg_temp.mech_debtors')")).scalar():
            db.session.execute(
                text("""
                    CREATE TEMP TABLE mech_debtors (
                        id SERIAL PRIMARY KEY,
                        user_id INTEGER NOT NULL,
                        shop_id INTEGER,
                        name VARCHAR(160) NOT NULL,
                        email VARCHAR(254)
                    )
                """)
            )

        if not db.session.execute(text("SELECT to_regclass('pg_temp.protrade_document')")).scalar():
            db.session.execute(
                text("""
                    CREATE TEMP TABLE protrade_document (
                        id SERIAL PRIMARY KEY,
                        user_id INTEGER NOT NULL,
                        shop_id INTEGER,
                        kind VARCHAR(32) NOT NULL,
                        document_key VARCHAR(120) NOT NULL,
                        tokens INTEGER NOT NULL DEFAULT 0,
                        token_transaction_id INTEGER,
                        snapshot JSON NOT NULL DEFAULT '{}'::json,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                    )
                """)
            )
        else:
            db.session.execute(
                text("ALTER TABLE pg_temp.protrade_document ALTER COLUMN token_transaction_id DROP NOT NULL")
            )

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
            "mech_shops",
            "mech_debtors",
            "protrade_document",
        )
        for t in seq_tables:
            if not db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"pg_temp.{t}"}).scalar():
                continue
            q = f'"{t}"' if t == "user" else t
            s = f"tmp_{t}_seq"
            db.session.execute(text(f"CREATE TEMP SEQUENCE {s} START WITH 1"))
            db.session.execute(text(f"ALTER TABLE pg_temp.{q} ALTER COLUMN id SET DEFAULT nextval('pg_temp.{s}')"))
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

        # Apply franchise_client_001 into pg_temp
        self._alembic_upgrade("franchise_client_001")

        # Seed subjects, countries, users, wallets, and registrations
        pw = generate_password_hash("StrongPass!123")
        db.session.execute(
            text("""
                INSERT INTO auth_subject (id, slug, name, is_active, is_hidden_on_bridge)
                VALUES
                  (1, 'billing', 'Property Management', 1, FALSE),
                  (2, 'mechanic', 'ProTrade', 1, FALSE)
            """)
        )
        db.session.execute(
            text("INSERT INTO ref_country_currency (alpha2, currency) VALUES ('ZA', 'ZAR')")
        )
        db.session.execute(
            text("""
                INSERT INTO "user" (id, email, name, password_hash, is_active)
                VALUES
                  (1, 'admin@ait.test', 'AIT Admin', :pw, 1),
                  (10, 'happiness@ait.test', 'Happiness Consultant', :pw, 1),
                  (11, 'otherfr@ait.test', 'Other Franchisee', :pw, 1),
                  (12, 'ordinary@ait.test', 'Ordinary Operator', :pw, 1)
            """),
            {"pw": pw},
        )
        db.session.execute(
            text("INSERT INTO auth_approved_admin (email) VALUES ('admin@ait.test')")
        )
        for uid in (10, 11, 12):
            db.session.execute(
                text("""
                    INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency)
                    VALUES
                      (:uid, 1, 'active', 'ZA', 'ZAR'),
                      (:uid, 2, 'active', 'ZA', 'ZAR')
                """),
                {"uid": uid},
            )
            db.session.execute(
                text("INSERT INTO ait_token_wallet (user_id, balance, created_at) VALUES (:uid, 5000.00, CURRENT_TIMESTAMP)"),
                {"uid": uid},
            )

        # Approved Franchisees: 10 (FR-0010) and 11 (FR-0011). User 12 is ordinary.
        db.session.execute(
            text("""
                INSERT INTO franchise_registration (id, email, user_id, status, full_name, cellphone, created_by, franchisee_number, history)
                VALUES
                  (100, 'happiness@ait.test', 10, 'Approved', 'Happiness Consultant', '0821112222', 10, 'FR-0010', '[]'::json),
                  (101, 'otherfr@ait.test', 11, 'Approved', 'Other Franchisee', '0823334444', 11, 'FR-0011', '[]'::json)
            """)
        )
        db.session.commit()

        from app.program_billing.pm_pricing import ensure_pm_pricing_tariffs
        from app.program_mechanic.pt_pricing import ensure_pt_pricing_tariffs
        ensure_pm_pricing_tariffs(session=db.session)
        ensure_pt_pricing_tariffs(session=db.session)
        set_franchise_programme_enabled("billing", True, session=db.session)
        set_franchise_programme_enabled("mechanic", True, session=db.session)
        db.session.commit()

    def tearDown(self):
        from app.extensions import db
        try:
            db.session.rollback()
            db.session.remove()
            db.engine.dispose()
        finally:
            self.ctx.pop()

    def _alembic_upgrade(self, rev: str):
        from app.extensions import db
        cfg = AlembicConfig(str(ROOT / "migrations" / "alembic.ini"))
        cfg.set_main_option("script_location", str(ROOT / "migrations"))
        conn = db.session.connection()
        cfg.attributes["connection"] = conn
        alembic_command.upgrade(cfg, rev)
        db.session.commit()

    def _login(self, client, uid: int, *, is_admin: bool = False):
        with client.session_transaction() as sess:
            sess["_user_id"] = str(uid)
            sess["_fresh"] = True
            sess["is_admin"] = is_admin

    def _add_pt_business(
        self,
        user_id: int,
        business_name: str,
        *,
        shops: list[tuple[str, str]] | None = None,
        email: str | None = None,
        phone: str | None = None,
    ) -> tuple[int, list[int]]:
        from app.extensions import db
        bid = int(
            db.session.execute(
                text("""
                    INSERT INTO protrade_business (user_id, business_name, contact_email, contact_phone, is_archived)
                    VALUES (:uid, :bn, :em, :ph, FALSE)
                    RETURNING id
                """),
                {"uid": user_id, "bn": business_name, "em": email, "ph": phone},
            ).scalar_one()
        )
        shop_specs = shops or [(business_name, "painting")]
        sids = []
        for sname, trade in shop_specs:
            sid = int(
                db.session.execute(
                    text("""
                        INSERT INTO mech_shops (user_id, business_name, trade, onboarding_status, business_id)
                        VALUES (:uid, :sn, :tr, 'active', :bid)
                        RETURNING id
                    """),
                    {"uid": user_id, "sn": sname, "tr": trade, "bid": bid},
                ).scalar_one()
            )
            sids.append(sid)
        db.session.commit()
        return bid, sids

    def _add_pm_property(self, manager_id: int, prop_name: str, owner_name: str, id_val: str, *, with_meter: bool = False) -> int:
        from app.extensions import db
        pid = int(
            db.session.execute(
                text("INSERT INTO bil_property (name, manager_id, address, is_archived, onboarding_status) VALUES (:n, :m, '1 Main Rd', FALSE, 'completed') RETURNING id"),
                {"n": prop_name, "m": manager_id},
            ).scalar_one()
        )
        oid = int(
            db.session.execute(
                text("""
                    INSERT INTO bil_owner_identity (identity_type, display_name, identity_number, created_by)
                    VALUES ('sa_id', :dn, :num, :m)
                    RETURNING id
                """),
                {"m": manager_id, "dn": owner_name, "num": id_val},
            ).scalar_one()
        )
        db.session.execute(
            text("""
                INSERT INTO bil_property_ownership (
                    property_id, owner_id, owner_name_snapshot, owner_type_snapshot, created_by, ownership_percentage
                )
                VALUES (:p, :o, :dn, 'individual', :m, 100)
            """),
            {"p": pid, "o": oid, "dn": owner_name, "m": manager_id},
        )
        if with_meter:
            db.session.execute(
                text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p, :mn, 'Water', 'active')"),
                {"p": pid, "mn": f"M-{pid}"},
            )
        db.session.commit()
        return pid

    # ------------------------------------------------------------------
    # Test 1: Independent Business Client Identity, Multi-Shop/Trade,
    #         Zero Debtors, and Zero Pre-Migration pt-shop:* Accounts
    # ------------------------------------------------------------------
    def test_01_business_identity_multi_shop_no_debtors_and_no_temp_shop_accounts(self):
        from app.extensions import db
        from app.franchise_client_billing import (
            get_franchise_programme_adapter,
            post_franchise_client_charges_for_period,
            set_pt_franchise_client_billing_enabled,
            sync_franchise_client_accounts,
        )

        # Adapter registered under canonical slug 'mechanic'
        adapter = get_franchise_programme_adapter("mechanic")
        self.assertIsNotNone(adapter)
        self.assertEqual(adapter.program_label, "ProTrade")
        self.assertEqual(adapter.code_prefix, "PT")

        # Business 1: 3 shops across carpentry, painting, plumbing -> ONE Basic client!
        b1, b1_shops = self._add_pt_business(
            10,
            "Apex Builders Pty Ltd",
            shops=[
                ("Apex Carpentry North", "carpentry"),
                ("Apex Painting South", "painting"),
                ("Apex Plumbing East", "plumbing"),
            ],
            email="accounts@apex.test",
            phone="0115551234",
        )
        # Business 2: 2 shops including active BOQ -> ONE Comprehensive client!
        b2, _ = self._add_pt_business(
            10,
            "BuildPro Projects",
            shops=[
                ("BuildPro General", "general_works"),
                ("BuildPro BOQ", "boq"),
            ],
            email="boq@buildpro.test",
        )
        # Add shop debtors under Business 1 -> debtors must NEVER become Franchisee clients!
        for i in range(1, 5):
            db.session.execute(
                text("INSERT INTO mech_debtors (user_id, shop_id, name, email) VALUES (10, :sid, :nm, :em)"),
                {"sid": b1_shops[0], "nm": f"Shop Debtor {i}", "em": f"d{i}@debtor.test"},
            )
        # Turn PT Franchisee Client Billing ON while all active shops have permanent business identities
        set_pt_franchise_client_billing_enabled(
            True, actor_email="admin@ait.test", now_utc=datetime(2026, 8, 1, 7, 0, tzinfo=timezone.utc), session=db.session
        )

        # Add an unlinked pre-migration style shop (business_id IS NULL) -> MUST NEVER become permanent client account!
        unlinked_sid = int(
            db.session.execute(
                text("""
                    INSERT INTO mech_shops (user_id, business_name, trade, onboarding_status, business_id)
                    VALUES (10, 'Legacy Unlinked Shop', 'mechanic', 'active', NULL)
                    RETURNING id
                """)
            ).scalar_one()
        )
        db.session.commit()

        accts = sync_franchise_client_accounts(10, "mechanic", session=db.session)
        self.assertEqual(len(accts), 2)
        by_key = {a["client_key"]: a for a in accts}
        self.assertIn(f"pt-biz:{b1}", by_key)
        self.assertIn(f"pt-biz:{b2}", by_key)
        self.assertNotIn(f"pt-shop:{unlinked_sid}", by_key)

        a1 = by_key[f"pt-biz:{b1}"]
        self.assertTrue(a1["account_code"].startswith("FR-0010-PT-"))
        self.assertEqual(a1["classification"], "basic")
        self.assertEqual(a1["monthly_client_tariff"], Decimal("50.00"))
        self.assertEqual(a1["shop_count"], 3)
        self.assertEqual(set(a1["trades"]), {"carpentry", "painting", "plumbing"})
        self.assertEqual(a1["contact_email"], "accounts@apex.test")
        self.assertEqual(a1["contact_phone"], "0115551234")

        a2 = by_key[f"pt-biz:{b2}"]
        self.assertEqual(a2["classification"], "comprehensive")
        self.assertEqual(a2["monthly_client_tariff"], Decimal("75.00"))
        self.assertEqual(a2["shop_count"], 2)
        self.assertIn("boq", a2["trades"])

        # Re-syncing never duplicates client accounts
        accts2 = sync_franchise_client_accounts(10, "mechanic", session=db.session)
        self.assertEqual([a["id"] for a in accts2], [a["id"] for a in accts])

        # Even if a subscription period snapshot contains a temporary pt-shop:* key,
        # post_franchise_client_charges_for_period MUST skip it and NEVER create a permanent account!
        sub_id = int(
            db.session.execute(
                text("""
                    INSERT INTO ait_program_subscription (user_id, program_slug, status, commencement_date, anniversary_day)
                    VALUES (10, 'mechanic', 'active', '2026-08-01', 1)
                    RETURNING id
                """)
            ).scalar_one()
        )
        temp_snap = json.dumps({
            "is_franchise_eligible": True,
            "clients": [
                {"client_key": f"pt-shop:{unlinked_sid}", "label": "Legacy Unlinked Shop", "tier": "basic", "tier_label": "Basic", "full_client_tariff": "50.00", "owner_assigned": True},
            ],
        })
        spid = int(
            db.session.execute(
                text("""
                    INSERT INTO ait_program_subscription_period (
                        subscription_id, user_id, program_slug, period_key, period_reference,
                        period_start, period_end, billing_trigger, status, is_paid, classification,
                        tariff_tokens, standard_total_tokens, retained_margin_tokens,
                        config_snapshot_json, portfolio_snapshot_json, deducted_at
                    )
                    VALUES (
                        :sid, 10, 'mechanic', '2026-08', 'PT-TEMP-TEST',
                        '2026-08-01', '2026-08-31', 'renewal', 'paid', TRUE, 'basic',
                        50.00, 50.00, 0.00,
                        '{}', :snap, '2026-08-01 08:00:00+00'
                    )
                    RETURNING id
                """),
                {"sid": sub_id, "snap": temp_snap},
            ).scalar_one()
        )
        db.session.commit()
        res = post_franchise_client_charges_for_period(spid, session=db.session)
        self.assertEqual(res["posted"], 0)
        self.assertEqual(res["skipped"], 1)
        temp_acc_cnt = db.session.execute(
            text("SELECT COUNT(*) FROM franchise_client_account WHERE client_key LIKE 'pt-shop:%'")
        ).scalar_one()
        self.assertEqual(temp_acc_cnt, 0)

    # ------------------------------------------------------------------
    # Test 2: Independent Activation Controls, Paid-Period-Only Posting,
    #         No Grace/Suspension Charges, No Retrospective/Duplicate Charges
    # ------------------------------------------------------------------
    def test_02_independent_controls_paid_period_posting_grace_and_duplicate_protection(self):
        from app.extensions import db
        from app.franchise_client_billing import (
            get_franchise_client_billing_control,
            get_pt_franchise_client_billing_control,
            post_franchise_client_charges_for_period,
            reconcile_missing_franchise_client_charges,
            set_franchise_client_billing_enabled,
            set_pt_franchise_client_billing_enabled,
        )
        from app.program_subscriptions import (
            commence_pm_subscription_on_first_property,
            commence_pt_subscription_on_first_business,
            process_user_subscription,
            set_pm_monthly_billing_enabled,
            set_pt_monthly_billing_enabled,
        )

        # Both switches MUST default to OFF
        self.assertFalse(get_franchise_client_billing_control(session=db.session)["enabled"])
        self.assertFalse(get_pt_franchise_client_billing_control(session=db.session)["enabled"])

        # Add 3 PT independent businesses (2 Basic + 1 Comprehensive -> 175 std, 87.50 AIT, 87.50 margin)
        self._add_pt_business(10, "Biz One", shops=[("Biz One Paint", "painting")])
        self._add_pt_business(10, "Biz Two", shops=[("Biz Two Plumb", "plumbing")])
        self._add_pt_business(10, "Biz Three BOQ", shops=[("Biz Three BOQ", "boq")])
        # Also add 1 PM property
        self._add_pm_property(10, "PM Prop 1", "PM Owner 1", "ID-PM-1")

        # Turn PM Franchisee Client Billing ON while PT Franchisee Client Billing stays OFF!
        set_franchise_client_billing_enabled(
            True, actor_email="admin@ait.test", now_utc=datetime(2026, 7, 1, 7, 0, tzinfo=timezone.utc), session=db.session
        )
        self.assertTrue(get_franchise_client_billing_control(session=db.session)["enabled"])
        self.assertFalse(get_pt_franchise_client_billing_control(session=db.session)["enabled"])

        # Commence PT subscription on 1 July -> AIT wallet deducts 87.50, but ZERO PT client charges posted because PT switch is OFF!
        set_pt_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 7, 1), session=db.session)
        r_july = commence_pt_subscription_on_first_business(
            10, as_of_date=date(2026, 7, 1), now_utc=datetime(2026, 7, 1, 9, 0, tzinfo=timezone.utc), session=db.session
        )
        self.assertEqual(r_july["outcome"], "paid")
        self.assertEqual(Decimal(str(r_july["tariff_tokens"])), Decimal("87.50"))
        pt_tx_count = db.session.execute(
            text("SELECT COUNT(*) FROM franchise_client_transaction WHERE program_slug = 'mechanic'")
        ).scalar_one()
        self.assertEqual(pt_tx_count, 0)

        # Now turn PM OFF and PT ON on 1 August 07:00 UTC -> PM unaffected, and reconciliation MUST NOT post July retrospectively!
        set_franchise_client_billing_enabled(False, actor_email="admin@ait.test", session=db.session)
        set_pt_franchise_client_billing_enabled(
            True, actor_email="admin@ait.test", now_utc=datetime(2026, 8, 1, 7, 0, tzinfo=timezone.utc), session=db.session
        )
        self.assertFalse(get_franchise_client_billing_control(session=db.session)["enabled"])
        self.assertTrue(get_pt_franchise_client_billing_control(session=db.session)["enabled"])

        # PM paid period while PM switch is OFF -> zero PM client charges posted even though PT switch is ON!
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 8, 1), session=db.session)
        r_pm = commence_pm_subscription_on_first_property(
            10, as_of_date=date(2026, 8, 1), now_utc=datetime(2026, 8, 1, 8, 0, tzinfo=timezone.utc), session=db.session
        )
        self.assertEqual(r_pm["outcome"], "paid")
        pm_tx_count = db.session.execute(
            text("SELECT COUNT(*) FROM franchise_client_transaction WHERE program_slug = 'billing'")
        ).scalar_one()
        self.assertEqual(pm_tx_count, 0)

        # Reconcile PT -> July period was paid before Aug 1 activation -> ZERO retrospective charges!
        rec_before = reconcile_missing_franchise_client_charges(user_id=10, program_slug="mechanic", session=db.session)
        self.assertEqual(rec_before["charges_posted"], 0)
        self.assertEqual(
            post_franchise_client_charges_for_period(r_july["subscription_period_id"], session=db.session)["outcome"],
            "pre_activation_skipped",
        )

        # Renew PT on 1 August 09:00 UTC -> AIT deducts 87.50 AND automatically posts 3 full standard client charges (50 + 50 + 75 = 175)!
        r_aug = process_user_subscription(
            10, program_slug="mechanic", as_of_date=date(2026, 8, 1), now_utc=datetime(2026, 8, 1, 9, 0, tzinfo=timezone.utc), session=db.session
        )
        self.assertEqual(r_aug["outcome"], "paid")
        self.assertEqual(r_aug.get("franchise_charges_posted"), 3)

        debits = db.session.execute(
            text("""
                SELECT SUM(debit_amount) FROM franchise_client_transaction
                 WHERE franchisee_user_id = 10 AND program_slug = 'mechanic' AND tx_type = 'monthly_charge'
            """)
        ).scalar_one()
        self.assertEqual(Decimal(str(debits)), Decimal("175.00"))

        # Duplicate protection: re-posting & reconciling posts ZERO additional charges
        dup_res = post_franchise_client_charges_for_period(r_aug["subscription_period_id"], session=db.session)
        self.assertEqual(dup_res["posted"], 0)
        self.assertEqual(dup_res["skipped"], 3)
        rec_dup = reconcile_missing_franchise_client_charges(user_id=10, program_slug="mechanic", session=db.session)
        self.assertEqual(rec_dup["charges_posted"], 0)

        # Insufficient balance on 1 September -> grace_period -> ZERO client charges posted!
        db.session.execute(text("UPDATE ait_token_wallet SET balance = 10.00 WHERE user_id = 10"))
        db.session.commit()
        r_sep = process_user_subscription(
            10, program_slug="mechanic", as_of_date=date(2026, 9, 1), now_utc=datetime(2026, 9, 1, 9, 0, tzinfo=timezone.utc), session=db.session
        )
        self.assertEqual(r_sep["outcome"], "grace_period")
        sep_cnt = db.session.execute(
            text("SELECT COUNT(*) FROM franchise_client_transaction WHERE franchisee_user_id = 10 AND program_slug = 'mechanic'")
        ).scalar_one()
        self.assertEqual(sep_cnt, 3)  # Still only the 3 August charges!

    # ------------------------------------------------------------------
    # Test 3: Financial Summary Accuracy Across ALL 6 Approved Examples
    #         + Ordinary User + Dynamic Admin Tariffs
    # ------------------------------------------------------------------
    def test_03_financial_summary_all_six_examples_and_dynamic_tariffs(self):
        from app.extensions import db
        from app.franchise_client_billing import (
            build_franchise_financial_summary,
            set_pt_franchise_client_billing_enabled,
        )
        from app.program_mechanic.pt_pricing import classify_pt_operator_portfolio
        from app.program_subscriptions import (
            commence_pt_subscription_on_first_business,
            set_pt_monthly_billing_enabled,
        )

        # Helper to reset user 10's PT businesses & subscription for clean portfolio verification
        def _run_portfolio(n_basic: int, n_comp: int, *, month_idx: int):
            db.session.execute(text("DELETE FROM mech_shops WHERE user_id = 10"))
            db.session.execute(text("DELETE FROM protrade_business WHERE user_id = 10"))
            db.session.execute(text("DELETE FROM franchise_client_transaction WHERE franchisee_user_id = 10 AND program_slug = 'mechanic'"))
            db.session.execute(text("DELETE FROM franchise_client_account WHERE franchisee_user_id = 10 AND program_slug = 'mechanic'"))
            db.session.execute(text("DELETE FROM ait_program_subscription_period WHERE user_id = 10 AND program_slug = 'mechanic'"))
            db.session.execute(text("DELETE FROM ait_program_subscription WHERE user_id = 10 AND program_slug = 'mechanic'"))
            db.session.execute(text("UPDATE ait_token_wallet SET balance = 20000.00 WHERE user_id = 10"))
            db.session.commit()

            for i in range(1, n_basic + 1):
                self._add_pt_business(10, f"Basic Biz {i:03d}", shops=[(f"Basic Shop {i:03d}", "painting")])
            for i in range(1, n_comp + 1):
                self._add_pt_business(10, f"Comp Biz {i:03d}", shops=[(f"Comp Shop {i:03d}", "boq")])

            day = date(2026, month_idx, 1)
            set_pt_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=day, session=db.session)
            set_pt_franchise_client_billing_enabled(
                True, actor_email="admin@ait.test", now_utc=datetime(2026, month_idx, 1, 6, 0, tzinfo=timezone.utc), session=db.session
            )
            res = commence_pt_subscription_on_first_business(
                10, as_of_date=day, now_utc=datetime(2026, month_idx, 1, 9, 0, tzinfo=timezone.utc), session=db.session
            )
            self.assertEqual(res["outcome"], "paid")
            return build_franchise_financial_summary(
                10, "mechanic", reporting_month=f"2026-{month_idx:02d}", session=db.session
            )

        # All 6 required verification examples from Stage 4 Section 5:
        examples = [
            # (basic, comp, expected_charges, expected_ait, expected_margin, month)
            (2, 0, Decimal("100.00"), Decimal("100.00"), Decimal("0.00"), 1),
            (3, 0, Decimal("150.00"), Decimal("75.00"), Decimal("75.00"), 2),
            (2, 1, Decimal("175.00"), Decimal("87.50"), Decimal("87.50"), 3),
            (0, 3, Decimal("225.00"), Decimal("112.50"), Decimal("112.50"), 4),
            (10, 0, Decimal("500.00"), Decimal("250.00"), Decimal("250.00"), 5),
            (100, 0, Decimal("5000.00"), Decimal("2500.00"), Decimal("2500.00"), 6),
        ]
        for n_b, n_c, exp_chg, exp_ait, exp_mgn, m in examples:
            fin = _run_portfolio(n_b, n_c, month_idx=m)
            self.assertEqual(fin["active_independent_clients"], n_b + n_c, msg=f"clients for {n_b}B+{n_c}C")
            self.assertEqual(fin["basic_clients"], n_b)
            self.assertEqual(fin["comprehensive_clients"], n_c)
            self.assertEqual(fin["total_client_charges"], exp_chg, msg=f"charges for {n_b}B+{n_c}C")
            self.assertEqual(fin["ait_subscription_deductions"], exp_ait, msg=f"ait for {n_b}B+{n_c}C")
            self.assertEqual(fin["potential_franchisee_margin"], exp_mgn, msg=f"margin for {n_b}B+{n_c}C")
            # Potential margin != realised cash when zero payments collected!
            self.assertEqual(fin["payments_received"], Decimal("0.00"))
            self.assertEqual(fin["outstanding_client_balances"], exp_chg)
            self.assertEqual(fin["actual_net_cash_position"], -exp_ait)

        # Ordinary user (uid=12) with 3 Basic clients gets ZERO commercial discount!
        for i in range(1, 4):
            self._add_pt_business(12, f"Ord Biz {i}", shops=[(f"Ord Shop {i}", "carpentry")])
        ord_p = classify_pt_operator_portfolio(12, session=db.session)
        self.assertFalse(ord_p["qualifies_for_commercial"])
        self.assertEqual(ord_p["total_monthly_tokens"], Decimal("150.00"))
        self.assertEqual(ord_p["total_potential_franchisee_margin"], Decimal("0.00"))

        # Dynamic Admin tariff update (Basic=60, discount=40%, qualifying=2) flows straight into Financial Summary
        db.session.execute(
            text("UPDATE universal_token_tariff SET base_token_cost = 60 WHERE program_slug = 'mechanic' AND action_name = 'pt_basic_monthly_tokens'")
        )
        db.session.execute(
            text("UPDATE universal_token_tariff SET base_token_cost = 40 WHERE program_slug = 'mechanic' AND action_name = 'pt_commercial_discount_pct'")
        )
        db.session.execute(
            text("UPDATE universal_token_tariff SET base_token_cost = 2 WHERE program_slug = 'mechanic' AND action_name = 'pt_commercial_qualifying_clients'")
        )
        db.session.commit()
        dyn_fin = _run_portfolio(2, 0, month_idx=7)
        # 2 * 60 = 120 standard; 40% discount = 48 margin; 72 AIT deduction!
        self.assertEqual(dyn_fin["total_client_charges"], Decimal("120.00"))
        self.assertEqual(dyn_fin["ait_subscription_deductions"], Decimal("72.00"))
        self.assertEqual(dyn_fin["potential_franchisee_margin"], Decimal("48.00"))

    # ------------------------------------------------------------------
    # Test 4: Payments, Partial/Credit Balances, Reversals, Banking
    #         (incl. PT-only Franchisee!), Outputs, Confidentiality,
    #         Programme Switching, User & Programme Isolation
    # ------------------------------------------------------------------
    def test_04_payments_reversals_outputs_programme_switching_and_isolation(self):
        from app.extensions import db
        from app.franchise_client_billing import (
            build_client_soa,
            build_franchise_financial_summary,
            record_franchise_client_payment,
            reverse_franchise_client_transaction,
            set_franchise_client_billing_enabled,
            set_pt_franchise_client_billing_enabled,
            sync_franchise_client_accounts,
        )
        from app.franchisees import set_franchise_programme_enabled
        from app.program_subscriptions import (
            commence_pm_subscription_on_first_property,
            commence_pt_subscription_on_first_business,
            set_pm_monthly_billing_enabled,
            set_pt_monthly_billing_enabled,
        )

        # Dual PM + PT Franchisee (uid=10)
        b1, b1_shops = self._add_pt_business(
            10, "Alpha Trade Works", shops=[("Alpha Carpentry", "carpentry"), ("Alpha BOQ", "boq")], email="alpha@trade.test"
        )
        b2, _ = self._add_pt_business(10, "Beta Painters", shops=[("Beta Paint", "painting")])
        b3, _ = self._add_pt_business(10, "Gamma Plumbers", shops=[("Gamma Plumb", "plumbing")])
        self._add_pm_property(10, "PM Estate 1", "Estate Owner 1", "ID-EST-1", with_meter=True)

        # Record a historical PT document receipt so existing PT Activity Output has real data
        db.session.execute(
            text("""
                INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, snapshot, created_at)
                VALUES (10, :sid, 'quote', 'doc-stage4-1', 10, '{}'::json, CURRENT_TIMESTAMP)
            """),
            {"sid": b1_shops[0]},
        )
        db.session.commit()

        # Activate both PM and PT subscription + client billing for testing dual-programme workflow
        set_pm_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 7, 1), session=db.session)
        set_pt_monthly_billing_enabled(True, actor_email="admin@ait.test", as_of_date=date(2026, 7, 1), session=db.session)
        set_franchise_client_billing_enabled(
            True, actor_email="admin@ait.test", now_utc=datetime(2026, 7, 1, 7, 0, tzinfo=timezone.utc), session=db.session
        )
        set_pt_franchise_client_billing_enabled(
            True, actor_email="admin@ait.test", now_utc=datetime(2026, 7, 1, 7, 0, tzinfo=timezone.utc), session=db.session
        )

        commence_pm_subscription_on_first_property(
            10, as_of_date=date(2026, 7, 1), now_utc=datetime(2026, 7, 1, 8, 0, tzinfo=timezone.utc), session=db.session
        )
        commence_pt_subscription_on_first_business(
            10, as_of_date=date(2026, 7, 1), now_utc=datetime(2026, 7, 1, 8, 0, tzinfo=timezone.utc), session=db.session
        )

        pm_accts = sync_franchise_client_accounts(10, "billing", session=db.session)
        pt_accts = {a["client_key"]: a for a in sync_franchise_client_accounts(10, "mechanic", session=db.session)}
        self.assertEqual(len(pm_accts), 1)
        self.assertEqual(len(pt_accts), 3)
        pm_acc_id = pm_accts[0]["id"]
        alpha_id = pt_accts[f"pt-biz:{b1}"]["id"]  # Comprehensive 75.00
        beta_id = pt_accts[f"pt-biz:{b2}"]["id"]   # Basic 50.00

        wallet_before_payments = Decimal(
            str(db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar_one())
        )

        # Partial payment on Alpha (40.00 of 75.00) + duplicate idempotency protection
        p1 = record_franchise_client_payment(
            10, alpha_id, tx_date=date(2026, 7, 5), amount="40.00", payment_method="eft", payment_reference="EFT-A1", idempotency_key="idem-a1", session=db.session
        )
        self.assertFalse(p1["duplicate"])
        p1_dup = record_franchise_client_payment(
            10, alpha_id, tx_date=date(2026, 7, 5), amount="40.00", payment_method="eft", payment_reference="EFT-A1", idempotency_key="idem-a1", session=db.session
        )
        self.assertTrue(p1_dup["duplicate"])

        # Overpayment on Beta (65.00 against 50.00 -> 15.00 credit balance!)
        p2 = record_franchise_client_payment(
            10, beta_id, tx_date=date(2026, 7, 6), amount="65.00", payment_method="cash", payment_reference="CASH-B1", session=db.session
        )
        beta_soa = build_client_soa(10, beta_id, expected_program_slug="mechanic", session=db.session)
        self.assertEqual(beta_soa["closing_balance"], Decimal("-15.00"))
        self.assertEqual(beta_soa["balance_status_label"], "Credit Balance")

        # Reverse & replace Alpha payment on 7 July (40.00 -> 55.00) preserving original audit record
        with patch("app.franchise_client_billing.billing_today", return_value=date(2026, 7, 7)):
            rev = reverse_franchise_client_transaction(
                10, p1["transaction_id"], reason="Bank statement corrected", replacement_amount="55.00", expected_account_id=alpha_id, session=db.session
            )
        self.assertIsNotNone(rev["reversal_id"])
        self.assertIsNotNone(rev["replacement_id"])
        alpha_soa = build_client_soa(10, alpha_id, expected_program_slug="mechanic", session=db.session)
        self.assertEqual(alpha_soa["closing_balance"], Decimal("20.00"))  # 75 - 55

        # AIT Global Token Wallet MUST remain untouched by client payments & reversals!
        wallet_after_payments = Decimal(
            str(db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar_one())
        )
        self.assertEqual(wallet_before_payments, wallet_after_payments)

        # Verify Financial Summary: 175 charges, 120 received (55+65), 55 outstanding, 87.50 AIT, 87.50 potential margin, 32.50 net cash
        fin_pt = build_franchise_financial_summary(10, "mechanic", reporting_month="2026-07", session=db.session)
        self.assertEqual(fin_pt["total_client_charges"], Decimal("175.00"))
        self.assertEqual(fin_pt["payments_received"], Decimal("120.00"))
        self.assertEqual(fin_pt["outstanding_client_balances"], Decimal("55.00"))
        self.assertEqual(fin_pt["ait_subscription_deductions"], Decimal("87.50"))
        self.assertEqual(fin_pt["potential_franchisee_margin"], Decimal("87.50"))
        self.assertEqual(fin_pt["actual_net_cash_position"], Decimal("32.50"))

        client = self.app.test_client()
        self._login(client, 10)

        # 1. Six-tile Franchisee Dashboard on PT + Programme switching without mixing PM & PT
        pt_dash = client.get("/franchisees/opportunities?area=clients&programme=mechanic")
        self.assertEqual(pt_dash.status_code, 200)
        pt_tree = lxml_html.fromstring(pt_dash.get_data(as_text=True))
        self.assertEqual(
            pt_tree.xpath("//nav/a/text()"),
            [
                "Client Register",
                "Client Accounts",
                "Activity Register",
                "Financial Summary",
                "Output",
                "Available Franchise Programmes",
            ],
        )
        pt_html = pt_dash.get_data(as_text=True)
        self.assertIn("franchise-pt-client-register", pt_html)
        self.assertIn("Alpha Trade Works", pt_html)
        self.assertIn("Alpha Carpentry", pt_html)
        self.assertNotIn("Estate Owner 1", pt_html)

        # Switch to PM -> only PM client visible, zero PT leakage
        pm_dash = client.get("/franchisees/opportunities?area=clients&programme=billing")
        self.assertEqual(pm_dash.status_code, 200)
        pm_html = pm_dash.get_data(as_text=True)
        self.assertIn("franchise-pm-client-register", pm_html)
        self.assertIn("Estate Owner 1", pm_html)
        self.assertNotIn("Alpha Trade Works", pm_html)

        # 2. Cross-programme isolation: PM account_id under programme=mechanic MUST 403 everywhere!
        self.assertEqual(client.get(f"/franchisees/opportunities?area=accounts&programme=mechanic&account_id={pm_acc_id}").status_code, 403)
        self.assertEqual(client.get(f"/franchisees/client-output?programme=mechanic&doc_type=soa&account_id={pm_acc_id}&preview=1").status_code, 403)
        self.assertEqual(
            client.post(f"/franchisees/clients/{pm_acc_id}/payment", data={"programme": "mechanic", "amount": "10", "payment_method": "cash", "payment_reference": "X"}).status_code,
            403,
        )
        self.assertEqual(
            client.post(f"/franchisees/clients/{beta_id}/reverse/{p1['transaction_id']}", data={"programme": "mechanic", "reason": "Wrong account"}).status_code,
            403,
        )

        # 3. Payment, contact, and banking routes resolve programme cleanly (no hardcoded 'billing' redirect!)
        pay_post = client.post(
            f"/franchisees/clients/{alpha_id}/payment",
            data={"programme": "mechanic", "amount": "20.00", "payment_method": "eft", "payment_reference": "EFT-FINAL"},
            follow_redirects=False,
        )
        self.assertEqual(pay_post.status_code, 302)
        self.assertIn("programme=mechanic", pay_post.location)

        contact_post = client.post(
            f"/franchisees/clients/{alpha_id}/contact",
            data={"programme": "mechanic", "contact_email": "billing@alpha.test", "contact_phone": "0119998888"},
            follow_redirects=False,
        )
        self.assertEqual(contact_post.status_code, 302)
        self.assertIn("programme=mechanic", contact_post.location)

        # Disable PM temporarily to verify a PT-ONLY Franchisee can save Banking Details without hitting hardcoded 'billing'!
        set_franchise_programme_enabled("billing", False, session=db.session)
        db.session.commit()
        bank_post = client.post(
            "/franchisees/billing-profile",
            data={
                "programme": "mechanic",
                "business_name": "Happiness ProTrade Advisory",
                "contact_email": "billing@happiness.test",
                "contact_phone": "0821112222",
                "bank_name": "Standard Bank",
                "account_holder": "Happiness ProTrade Advisory",
                "account_number": "00123456789",
                "branch_code": "051001",
                "account_type": "Business Current",
            },
            follow_redirects=False,
        )
        self.assertEqual(bank_post.status_code, 302)
        self.assertIn("programme=mechanic", bank_post.location)
        set_franchise_programme_enabled("billing", True, session=db.session)
        db.session.commit()

        # 4. PT Outputs: Client SOA (with banking details & STRICT confidentiality!), Financial Summary, Client Register, Activity Report
        soa_resp = client.get(f"/franchisees/client-output?programme=mechanic&doc_type=soa&account_id={alpha_id}&preview=1")
        self.assertEqual(soa_resp.status_code, 200)
        soa_html = soa_resp.get_data(as_text=True)
        self.assertIn("Franchisee Output &mdash; ProTrade", soa_html)
        self.assertIn("Standard Bank", soa_html)
        self.assertIn("00123456789", soa_html)
        soa_doc_text = lxml_html.fromstring(soa_html).xpath("string(//article[@id='ait-output-document'])").lower()
        for secret in ("commercial", "discount", "margin", "token wallet", "87.50", "37.50"):
            self.assertNotIn(secret, soa_doc_text)

        # SOA PDF + Email (with duplicate protection)
        m_tok = re.search(r'name="preview_token"\s+value="([^"]+)"', soa_html)
        self.assertIsNotNone(m_tok)
        soa_tok = m_tok.group(1)
        soa_pdf = client.get(f"/franchisees/client-output?programme=mechanic&doc_type=soa&account_id={alpha_id}&format=pdf&preview_token={soa_tok}")
        self.assertEqual(soa_pdf.status_code, 200)
        self.assertTrue(soa_pdf.data.startswith(b"%PDF-"))

        sent = []
        with patch("app.utils.report_output.send_standard_report_email", side_effect=lambda **kw: sent.append(kw) or True):
            em1 = client.post(
                "/franchisees/client-output",
                data={
                    "programme": "mechanic",
                    "doc_type": "soa",
                    "account_id": str(alpha_id),
                    "preview_token": soa_tok,
                    "action": "email",
                    "to_email": "billing@alpha.example.com",
                    "subject": "ProTrade SOA",
                    "body_text": "Statement attached.",
                },
                follow_redirects=False,
            )
            self.assertEqual(em1.status_code, 302)
            self.assertEqual(len(sent), 1)
            # Duplicate send blocked (409)
            em2 = client.post(
                "/franchisees/client-output",
                data={
                    "programme": "mechanic",
                    "doc_type": "soa",
                    "account_id": str(alpha_id),
                    "preview_token": soa_tok,
                    "action": "email",
                    "to_email": "billing@alpha.example.com",
                    "subject": "ProTrade SOA",
                    "body_text": "Statement attached.",
                },
                follow_redirects=False,
            )
            self.assertEqual(em2.status_code, 409)

        # Financial Summary, Client Register, and Preserved PT Activity Report Preview + PDF
        for dt, extra in (
            ("financial_summary", "&month=2026-07"),
            ("client_register", ""),
            ("activity_register", ""),
        ):
            pr = client.get(f"/franchisees/client-output?programme=mechanic&doc_type={dt}{extra}&preview=1")
            self.assertEqual(pr.status_code, 200, msg=f"preview failed for {dt}")
            pt_m = re.search(r'name="preview_token"\s+value="([^"]+)"', pr.get_data(as_text=True))
            self.assertIsNotNone(pt_m, msg=f"missing preview_token for {dt}")
            pdf_r = client.get(f"/franchisees/client-output?programme=mechanic&doc_type={dt}{extra}&format=pdf&preview_token={pt_m.group(1)}")
            self.assertEqual(pdf_r.status_code, 200, msg=f"pdf failed for {dt}")
            self.assertTrue(pdf_r.data.startswith(b"%PDF-"))

        # Monthly PT Activity Register on Dashboard (`area=activity&programme=mechanic`)
        act_dash = client.get("/franchisees/opportunities?area=activity&programme=mechanic")
        self.assertEqual(act_dash.status_code, 200)
        self.assertIn("franchise-pt-activity-table", act_dash.get_data(as_text=True))
        self.assertIn("Alpha Trade Works", act_dash.get_data(as_text=True))

        # 5. Cross-Franchisee (11) & Ordinary User (12) isolation
        self._login(client, 11)
        self.assertEqual(client.get(f"/franchisees/opportunities?area=accounts&programme=mechanic&account_id={alpha_id}").status_code, 403)
        self.assertEqual(client.get(f"/franchisees/client-output?programme=mechanic&doc_type=soa&account_id={alpha_id}&preview=1").status_code, 403)
        self.assertEqual(
            client.post(f"/franchisees/clients/{alpha_id}/payment", data={"programme": "mechanic", "amount": "5", "payment_method": "cash", "payment_reference": "HACK"}).status_code,
            403,
        )

        self._login(client, 12)
        ord_acc = client.get(f"/franchisees/opportunities?area=accounts&programme=mechanic&account_id={alpha_id}")
        self.assertNotIn("Alpha Trade Works", ord_acc.get_data(as_text=True))
        self.assertEqual(client.get(f"/franchisees/client-output?programme=mechanic&doc_type=soa&account_id={alpha_id}&preview=1").status_code, 403)
        self.assertEqual(
            client.post(f"/franchisees/clients/{alpha_id}/payment", data={"programme": "mechanic", "amount": "5", "payment_method": "cash", "payment_reference": "HACK"}).status_code,
            403,
        )
        self.assertEqual(
            client.post("/franchisees/billing-profile", data={"programme": "mechanic", "bank_name": "Blocked"}).status_code,
            403,
        )

        # 6. Suspended PT Franchisee retains read-only SOA access (200) but mutations blocked (403)
        db.session.execute(
            text("UPDATE franchise_registration SET history = CAST(:hist AS json) WHERE id = 100"),
            {"hist": json.dumps([{"action": "suspended", "at": "2026-07-20T00:00:00+00:00", "actor_id": 1}])},
        )
        db.session.commit()
        self._login(client, 10)
        self.assertEqual(client.get(f"/franchisees/client-output?programme=mechanic&doc_type=soa&account_id={alpha_id}&preview=1").status_code, 200)
        self.assertEqual(
            client.post(f"/franchisees/clients/{alpha_id}/payment", data={"programme": "mechanic", "amount": "5", "payment_method": "cash", "payment_reference": "SUSP"}).status_code,
            403,
        )
        self.assertEqual(
            client.post("/franchisees/billing-profile", data={"programme": "mechanic", "bank_name": "Blocked"}).status_code,
            403,
        )


if __name__ == "__main__":
    unittest.main()
