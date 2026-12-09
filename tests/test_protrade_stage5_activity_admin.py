"""Focused Stage 5 verification for ProTrade Monthly Activity Register & Admin Monitoring.

Covers all 12 required Stage 5 verification areas on isolated pg_temp tables cloned from
verified local PostgreSQL (ait_local_db):
1. Monthly reporting boundaries (incl. SAST timezone midnight boundary).
2. Independent business grouping & single-workspace shop/trade drill-down with Close.
3. Accurate document counts & zero token deductions during measurement.
4. Draft vs completed document separation (non-mechanic quotes, mechanic quotes, BOQs).
5. Duplicate output exclusion (`protrade_output_email` / repeated Preview/PDF/Email).
6. Multi-trade BOQ identification vs single-trade quotes vs individual BOQ sections, plus
   historical transaction token preservation.
7. Historical monthly reporting & immutable paid-period snapshots.
8. Financial totals distinguishing ordinary users vs eligible Franchisees and projected vs actual.
9. Franchisee & Admin access isolation (strict ownership + admin-only enforcement).
10. Dry-run safety (zero wallet/subscription/period/client-ledger mutations) & scheduler status
    explicitly indicating automatic PT scheduling is not yet connected (pending Stage 6).
11. Independent PT Monthly Subscription & PT Franchisee Client Billing controls (both OFF by
    default, independent of PM, blocked until migrations & business identity prerequisites pass).
12. Landscape PDF & HTML outputs for both Franchisee and Admin PT Activity Registers.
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
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool
from werkzeug.security import generate_password_hash

ROOT = Path(__file__).resolve().parents[1]


class ProTradeStage5ActivityAdminTests(unittest.TestCase):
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
            SECRET_KEY="test-secret-pt-stage5-admin",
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

        db.session.execute(text("CREATE TEMP TABLE _pt5_init (x INT)"))
        db.session.execute(text("DROP TABLE _pt5_init"))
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
            "mech_shops",
            "protrade_boq_quotes",
            "mech_job_cards",
            "protrade_output_email",
            "protrade_document",
        )
        for tbl in cloned_tables:
            clean = tbl.strip('"')
            if db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"public.{clean}"}).scalar():
                db.session.execute(text(f"CREATE TEMP TABLE {tbl} (LIKE public.{tbl} INCLUDING DEFAULTS)"))

        # Ensure protrade_business & mech_shops.business_id exist in pg_temp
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

        if not db.session.execute(text("SELECT to_regclass('pg_temp.protrade_boq_quotes')")).scalar():
            db.session.execute(
                text("""
                    CREATE TEMP TABLE protrade_boq_quotes (
                        id SERIAL PRIMARY KEY,
                        user_id INTEGER NOT NULL,
                        shop_id INTEGER NOT NULL,
                        debtor_id INTEGER,
                        is_draft BOOLEAN,
                        trade VARCHAR(50) NOT NULL,
                        quote_number VARCHAR(50) NOT NULL,
                        boq_sections JSON NOT NULL DEFAULT '[]'::json,
                        client_name VARCHAR(150) NOT NULL DEFAULT 'Client',
                        items JSON NOT NULL DEFAULT '[]'::json,
                        grand_total NUMERIC(28,2) NOT NULL DEFAULT 0.00,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                    )
                """)
            )
        else:
            has_boq_sec = db.session.execute(
                text("""
                    SELECT 1 FROM pg_attribute
                     WHERE attrelid = to_regclass('pg_temp.protrade_boq_quotes')
                       AND attname = 'boq_sections'
                       AND NOT attisdropped
                """)
            ).scalar()
            if not has_boq_sec:
                db.session.execute(
                    text("ALTER TABLE pg_temp.protrade_boq_quotes ADD COLUMN boq_sections JSON NOT NULL DEFAULT '[]'::json")
                )
        if not db.session.execute(text("SELECT to_regclass('pg_temp.mech_job_cards')")).scalar():
            db.session.execute(
                text("""
                    CREATE TEMP TABLE mech_job_cards (
                        id SERIAL PRIMARY KEY,
                        shop_id INTEGER,
                        debtor_id INTEGER,
                        is_draft BOOLEAN,
                        job_number VARCHAR(50) NOT NULL,
                        status VARCHAR(50) NOT NULL DEFAULT 'Quote',
                        created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                    )
                """)
            )
        if not db.session.execute(text("SELECT to_regclass('pg_temp.protrade_output_email')")).scalar():
            db.session.execute(
                text("""
                    CREATE TEMP TABLE protrade_output_email (
                        id SERIAL PRIMARY KEY,
                        request_key VARCHAR(64) NOT NULL,
                        user_id INTEGER NOT NULL,
                        shop_id INTEGER NOT NULL,
                        debtor_id INTEGER,
                        selection VARCHAR(100) NOT NULL,
                        recipient VARCHAR(150) NOT NULL,
                        status VARCHAR(30) NOT NULL DEFAULT 'sent',
                        created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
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
                        debtor_id INTEGER,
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
            "mech_shops",
            "protrade_boq_quotes",
            "mech_job_cards",
            "protrade_output_email",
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

        self._alembic_upgrade("franchise_client_001")

        pw = generate_password_hash("StrongPass!123")
        db.session.execute(
            text("""
                INSERT INTO auth_subject (id, slug, name, is_active, is_hidden_on_bridge)
                VALUES
                  (1, 'billing', 'Property Management', 1, FALSE),
                  (2, 'mechanic', 'ProTrade', 1, FALSE)
            """)
        )
        db.session.execute(text("INSERT INTO ref_country_currency (alpha2, currency) VALUES ('ZA', 'ZAR')"))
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
        db.session.execute(text("INSERT INTO auth_approved_admin (email) VALUES ('admin@ait.test')"))
        for uid, bal in ((10, 500.00), (11, 20.00), (12, 120.00)):
            db.session.execute(
                text("""
                    INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency)
                    VALUES (:uid, 2, 'active', 'ZA', 'ZAR')
                """),
                {"uid": uid},
            )
            db.session.execute(
                text("INSERT INTO ait_token_wallet (user_id, balance, created_at) VALUES (:uid, :bal, CURRENT_TIMESTAMP)"),
                {"uid": uid, "bal": bal},
            )

        db.session.execute(
            text("""
                INSERT INTO franchise_registration (id, email, user_id, status, full_name, cellphone, created_by, franchisee_number, history)
                VALUES
                  (100, 'happiness@ait.test', 10, 'Approved', 'Happiness Consultant', '0821112222', 10, 'FR-0010', '[]'::json),
                  (101, 'otherfr@ait.test', 11, 'Approved', 'Other Franchisee', '0823334444', 11, 'FR-0011', '[]'::json)
            """)
        )
        db.session.commit()

        from app.program_mechanic.pt_pricing import ensure_pt_pricing_tariffs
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
        cfg.attributes["connection"] = db.session.connection()
        alembic_command.upgrade(cfg, rev)
        db.session.commit()

    def _login(self, client, uid: int, *, is_admin: bool = False):
        from app.extensions import db
        row = db.session.execute(text('SELECT email, name FROM "user" WHERE id = :u'), {"u": uid}).mappings().one()
        with client.session_transaction() as sess:
            sess["_user_id"] = str(uid)
            sess["_fresh"] = True
            sess["is_authenticated"] = True
            sess["user_id"] = uid
            sess["email"] = row["email"]
            sess["user_name"] = row["name"]
            sess["is_admin"] = is_admin
            sess["role"] = "admin" if is_admin else "user"

    def _add_pt_business(self, user_id: int, business_name: str, shops: list[tuple[str, str]]) -> tuple[int, list[int]]:
        from app.extensions import db
        bid = int(
            db.session.execute(
                text("INSERT INTO protrade_business (user_id, business_name, is_archived) VALUES (:uid, :bn, FALSE) RETURNING id"),
                {"uid": user_id, "bn": business_name},
            ).scalar_one()
        )
        sids = []
        for sname, trade in shops:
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

    # ------------------------------------------------------------------
    # Test 1: Monthly Boundaries (SAST), Independent Business Grouping,
    #         Draft vs Completed Separation, Multi-Trade BOQ vs Single-Trade
    #         Quotes vs BOQ Sections, Duplicate Output Exclusion & Historical Tokens
    # ------------------------------------------------------------------
    def test_01_monthly_activity_measurement_boundaries_drafts_boqs_and_deduplication(self):
        from app.extensions import db
        from app.program_mechanic.pt_activity import measure_pt_monthly_activity

        # Happiness (uid=10, eligible Franchisee) with 3 independent businesses (2 Basic + 1 Comprehensive -> 175 std, 87.50 AIT)
        b1, b1_sids = self._add_pt_business(
            10, "Apex Construction", [("Apex Carpentry", "carpentry"), ("Apex BOQ", "boq")]
        )
        b2, b2_sids = self._add_pt_business(10, "Bright Painters", [("Bright Paint", "painting")])
        b3, b3_sids = self._add_pt_business(10, "City Auto", [("City Mechanic", "mechanic")])
        carp_sid, boq_sid = b1_sids
        paint_sid = b2_sids[0]
        mech_sid = b3_sids[0]

        wallet_before = Decimal(str(db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar_one()))

        # --- JULY 2026 DOCUMENTS ---
        # 1) Single-trade construction quote in protrade_boq_quotes (trade='carpentry', is_draft=FALSE):
        #    MUST count as 1 completed Quotation and 0 Multi-Trade BOQs!
        q_carp_id = int(
            db.session.execute(
                text("""
                    INSERT INTO protrade_boq_quotes (user_id, shop_id, is_draft, trade, quote_number, client_name, items, grand_total, created_at)
                    VALUES (10, :sid, FALSE, 'carpentry', 'Q-CARP-1', 'Client A', '[{"source_item_id": 1}]'::json, 1000.00, '2026-07-05 10:00:00+00')
                    RETURNING id
                """),
                {"sid": carp_sid},
            ).scalar_one()
        )
        db.session.execute(
            text("""
                INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, created_at)
                VALUES (10, :sid, 'quote', :dk, 10, '2026-07-05 10:00:00+00')
            """),
            {"sid": carp_sid, "dk": f"boq-quote:{q_carp_id}"},
        )

        # 2) Open DRAFT single-trade quote (is_draft=TRUE, even with protrade_document row):
        #    MUST NOT count as completed quotation (counts ONLY as draft_quotations = 1)!
        q_draft_id = int(
            db.session.execute(
                text("""
                    INSERT INTO protrade_boq_quotes (user_id, shop_id, is_draft, trade, quote_number, client_name, items, grand_total, created_at)
                    VALUES (10, :sid, TRUE, 'painting', 'Q-PAINT-DRAFT', 'Client B', '[{"source_item_id": 2}]'::json, 500.00, '2026-07-06 10:00:00+00')
                    RETURNING id
                """),
                {"sid": paint_sid},
            ).scalar_one()
        )
        db.session.execute(
            text("""
                INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, created_at)
                VALUES (10, :sid, 'quote', :dk, 10, '2026-07-06 10:00:00+00')
            """),
            {"sid": paint_sid, "dk": f"boq-quote:{q_draft_id}"},
        )

        # 3) Completed mechanic quotation (is_draft=FALSE) & Open draft mechanic quote (is_draft=TRUE, status='Quote')
        #    Note SAST boundary: 2026-06-30 22:30:00+00 == 2026-07-01 00:30:00 SAST -> MUST count in JULY, NOT JUNE!
        jc_done = int(
            db.session.execute(
                text("""
                    INSERT INTO mech_job_cards (shop_id, vehicle_id, is_draft, job_number, status, created_at)
                    VALUES (:sid, 1, FALSE, 'JOB-DONE-1', 'Quote', '2026-06-30 22:30:00+00')
                    RETURNING id
                """),
                {"sid": mech_sid},
            ).scalar_one()
        )
        db.session.execute(
            text("""
                INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, created_at)
                VALUES (10, :sid, 'quote', :dk, 10, '2026-06-30 22:30:00+00')
            """),
            {"sid": mech_sid, "dk": f"mechanic-quote:{jc_done}"},
        )
        jc_draft = int(
            db.session.execute(
                text("""
                    INSERT INTO mech_job_cards (shop_id, vehicle_id, is_draft, job_number, status, created_at)
                    VALUES (:sid, 1, TRUE, 'JOB-DRAFT-1', 'Quote', '2026-07-10 10:00:00+00')
                    RETURNING id
                """),
                {"sid": mech_sid},
            ).scalar_one()
        )
        db.session.execute(
            text("""
                INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, created_at)
                VALUES (10, :sid, 'quote', :dk, 10, '2026-07-10 10:00:00+00')
            """),
            {"sid": mech_sid, "dk": f"mechanic-quote:{jc_draft}"},
        )

        # 4) Completed Multi-Trade BOQ with 3 sections (all items assigned & all 3 sections generated):
        #    MUST count as 1 completed Multi-Trade BOQ (and 3 boq_sections, 75 historical tokens), NOT 3 BOQs!
        boq_done_id = int(
            db.session.execute(
                text("""
                    INSERT INTO protrade_boq_quotes (
                        user_id, shop_id, is_draft, trade, quote_number, client_name, boq_sections, items, grand_total, created_at
                    )
                    VALUES (
                        10, :sid, FALSE, 'boq', 'BOQ-DONE-1', 'BOQ Client 1',
                        CAST(:secs AS json), CAST(:items AS json), 9000.00, '2026-07-12 08:00:00+00'
                    )
                    RETURNING id
                """),
                {
                    "sid": boq_sid,
                    "secs": json.dumps([
                        {"id": "s1", "name": "Foundations", "items": ["101"]},
                        {"id": "s2", "name": "Walls", "items": ["102"]},
                        {"id": "s3", "name": "Roof", "items": ["103"]},
                    ]),
                    "items": json.dumps([{"source_item_id": 101}, {"source_item_id": 102}, {"source_item_id": 103}]),
                },
            ).scalar_one()
        )
        for sec_id in ("s1", "s2", "s3"):
            db.session.execute(
                text("""
                    INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, created_at)
                    VALUES (10, :sid, 'boq_section', :dk, 25, '2026-07-12 09:00:00+00')
                """),
                {"sid": boq_sid, "dk": f"boq-section:{boq_done_id}:{sec_id}"},
            )

        # 5) Incomplete / DRAFT Multi-Trade BOQ (2 sections defined, ONLY 1 generated):
        #    MUST count as 0 completed BOQs (draft_boqs = 1, boq_sections += 1)!
        boq_inc_id = int(
            db.session.execute(
                text("""
                    INSERT INTO protrade_boq_quotes (
                        user_id, shop_id, is_draft, trade, quote_number, client_name, boq_sections, items, grand_total, created_at
                    )
                    VALUES (
                        10, :sid, TRUE, 'boq', 'BOQ-DRAFT-1', 'BOQ Client 2',
                        CAST(:secs AS json), CAST(:items AS json), 4000.00, '2026-07-14 08:00:00+00'
                    )
                    RETURNING id
                """),
                {
                    "sid": boq_sid,
                    "secs": json.dumps([
                        {"id": "p1", "name": "Phase 1", "items": ["201"]},
                        {"id": "p2", "name": "Phase 2", "items": ["202"]},
                    ]),
                    "items": json.dumps([{"source_item_id": 201}, {"source_item_id": 202}]),
                },
            ).scalar_one()
        )
        db.session.execute(
            text("""
                INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, created_at)
                VALUES (10, :sid, 'boq_section', :dk, 25, '2026-07-14 09:00:00+00')
            """),
            {"sid": boq_sid, "dk": f"boq-section:{boq_inc_id}:p1"},
        )

        # 6) 1 Invoice + 1 Debtor SOA in July, PLUS 5 repeated email outputs (MUST NOT inflate counts!)
        db.session.execute(
            text("""
                INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, created_at)
                VALUES
                  (10, :csid, 'invoice', 'invoice:boq-1', 10, '2026-07-15 10:00:00+00'),
                  (10, :psid, 'soa', 'soa:debtor-1:2026-07', 0, '2026-07-20 10:00:00+00')
            """),
            {"csid": carp_sid, "psid": paint_sid},
        )
        for i in range(1, 6):
            db.session.execute(
                text("""
                    INSERT INTO protrade_output_email (request_key, user_id, shop_id, debtor_id, selection, recipient, status, created_at)
                    VALUES (:rk, 10, :sid, 1, 'history:invoice:boq-1', 'client@example.com', 'sent', '2026-07-16 10:00:00+00')
                """),
                {"rk": f"repeat-email-{i}", "sid": carp_sid},
            )

        # 7) Historical JUNE 2026 invoice (MUST appear ONLY in 2026-06, NOT in 2026-07!)
        db.session.execute(
            text("""
                INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, created_at)
                VALUES (10, :psid, 'invoice', 'invoice:june-1', 10, '2026-06-15 10:00:00+00')
            """),
            {"psid": paint_sid},
        )
        db.session.commit()

        # Measure JULY 2026
        july = measure_pt_monthly_activity(10, "2026-07", session=db.session)
        self.assertEqual(july["reporting_month"], "2026-07")
        self.assertEqual(len(july["rows"]), 3)
        by_key = {r["client_key"]: r for r in july["rows"]}

        # Apex Construction (Carpentry + BOQ -> Comprehensive, 1 quote, 1 invoice, 0 soa, 1 completed BOQ, 1 draft BOQ, 4 BOQ sections)
        apex = by_key[f"pt-biz:{b1}"]
        self.assertEqual(apex["classification"], "comprehensive")
        self.assertEqual(apex["shop_count"], 2)
        self.assertEqual(apex["quotations"], 1)
        self.assertEqual(apex["invoices"], 1)
        self.assertEqual(apex["soas"], 0)
        self.assertEqual(apex["boqs"], 1)
        self.assertEqual(apex["draft_boqs"], 1)
        self.assertEqual(apex["boq_sections"], 4)
        self.assertEqual(apex["historical_tokens_used"], 120)  # 10 quote + 10 inv + 4*25 boq_sections
        self.assertEqual(apex["standard_client_tariff"], Decimal("75.00"))
        self.assertEqual(apex["ait_charge"], Decimal("37.50"))  # 50% Franchisee discount on 3 businesses!

        # Bright Painters (Basic, 0 completed quotes, 1 draft quote, 0 July invoices, 1 SOA, 0 BOQs)
        bright = by_key[f"pt-biz:{b2}"]
        self.assertEqual(bright["classification"], "basic")
        self.assertEqual(bright["quotations"], 0)
        self.assertEqual(bright["draft_quotations"], 1)
        self.assertEqual(bright["invoices"], 0)
        self.assertEqual(bright["soas"], 1)
        self.assertEqual(bright["boqs"], 0)

        # City Auto (Basic, 1 completed mechanic quote via SAST boundary, 1 draft mechanic quote)
        city = by_key[f"pt-biz:{b3}"]
        self.assertEqual(city["quotations"], 1)
        self.assertEqual(city["draft_quotations"], 1)

        # Totals for July
        t = july["totals"]
        self.assertEqual(t["quotations"], 2)
        self.assertEqual(t["draft_quotations"], 2)
        self.assertEqual(t["invoices"], 1)
        self.assertEqual(t["soas"], 1)
        self.assertEqual(t["boqs"], 1)
        self.assertEqual(t["boq_sections"], 4)
        self.assertEqual(t["standard_client_tariff"], Decimal("175.00"))
        self.assertEqual(t["ait_charge"], Decimal("87.50"))

        # Measure HISTORICAL JUNE 2026 -> ONLY the June invoice appears (SAST midnight mechanic quote is in July!)
        june = measure_pt_monthly_activity(10, "2026-06", session=db.session)
        self.assertEqual(june["totals"]["quotations"], 0)
        self.assertEqual(june["totals"]["invoices"], 1)
        self.assertEqual(june["totals"]["soas"], 0)
        self.assertEqual(june["totals"]["boqs"], 0)

        # Wallet strictly untouched (zero token deductions!)
        wallet_after = Decimal(str(db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar_one()))
        self.assertEqual(wallet_before, wallet_after)

    # ------------------------------------------------------------------
    # Test 2: Franchisee Monthly Activity Register UI, Business Drill-Down,
    #         Strict User Isolation, and Landscape Output (Preview/PDF/Email)
    # ------------------------------------------------------------------
    def test_02_franchisee_activity_register_ui_drilldown_isolation_and_landscape_output(self):
        from app.extensions import db

        b1, b1_sids = self._add_pt_business(10, "Happiness Builders", [("HB Carpentry", "carpentry"), ("HB BOQ", "boq")])
        b_other, _ = self._add_pt_business(11, "Secret Other Biz", [("Secret Shop", "painting")])
        db.session.execute(
            text("""
                INSERT INTO protrade_document (user_id, shop_id, kind, document_key, tokens, created_at)
                VALUES (10, :sid, 'invoice', 'inv-fr-1', 0, '2026-07-11 10:00:00+00')
            """),
            {"sid": b1_sids[0]},
        )
        db.session.commit()

        client = self.app.test_client()
        self._login(client, 10)

        # Monthly Activity Register view
        r = client.get("/franchisees/opportunities?area=activity&programme=mechanic&month=2026-07")
        self.assertEqual(r.status_code, 200)
        html = r.get_data(as_text=True)
        self.assertIn("franchise-pt-activity-table", html)
        self.assertIn("Happiness Builders", html)
        self.assertNotIn("Secret Other Biz", html)

        # Click business name -> single-workspace shop/trade breakdown with Close button
        drill = client.get(f"/franchisees/opportunities?area=activity&programme=mechanic&month=2026-07&business_key=pt-biz:{b1}")
        self.assertEqual(drill.status_code, 200)
        dhtml = drill.get_data(as_text=True)
        self.assertIn("franchise-pt-business-breakdown", dhtml)
        self.assertIn("HB Carpentry", dhtml)
        self.assertIn("HB BOQ", dhtml)
        self.assertIn("franchise-pt-breakdown-close", dhtml)

        # Attempting to open another Franchisee's business_key leaks NOTHING!
        leak = client.get(f"/franchisees/opportunities?area=activity&programme=mechanic&month=2026-07&business_key=pt-biz:{b_other}")
        self.assertEqual(leak.status_code, 200)
        lhtml = leak.get_data(as_text=True)
        self.assertNotIn("Secret Other Biz", lhtml)
        self.assertNotIn("franchise-pt-business-breakdown", lhtml)

        # Landscape Shared Output: Preview, Download PDF (landscape A4: 841.89 pt width), Email (duplicate-protected)
        prev = client.get("/franchisees/client-output?programme=mechanic&doc_type=activity_register&month=2026-07&preview=1")
        self.assertEqual(prev.status_code, 200)
        phtml = prev.get_data(as_text=True)
        self.assertIn("franchise-pt-activity-output-table", phtml)
        self.assertIn("Happiness Builders", phtml)
        self.assertIn("A4 landscape", phtml)

        m = re.search(r'name="preview_token"\s+value="([^"]+)"', phtml)
        self.assertIsNotNone(m)
        ptoken = m.group(1)
        pdf_r = client.get(f"/franchisees/client-output?programme=mechanic&doc_type=activity_register&month=2026-07&format=pdf&preview_token={ptoken}")
        self.assertEqual(pdf_r.status_code, 200)
        self.assertTrue(pdf_r.data.startswith(b"%PDF-"))
        self.assertIn(b"841.", pdf_r.data)  # A4 landscape width (~841.89 pt)

        sent = []
        with patch("app.utils.report_output.send_standard_report_email", side_effect=lambda **kw: sent.append(kw) or True):
            em1 = client.post(
                "/franchisees/client-output",
                data={
                    "programme": "mechanic",
                    "doc_type": "activity_register",
                    "month": "2026-07",
                    "preview_token": ptoken,
                    "action": "email",
                    "to_email": "happiness@example.com",
                    "subject": "July PT Activity Register",
                    "body_text": "Attached.",
                },
                follow_redirects=False,
            )
            self.assertEqual(em1.status_code, 302)
            self.assertEqual(len(sent), 1)
            # Duplicate submit blocked (409)
            em2 = client.post(
                "/franchisees/client-output",
                data={
                    "programme": "mechanic",
                    "doc_type": "activity_register",
                    "month": "2026-07",
                    "preview_token": ptoken,
                    "action": "email",
                    "to_email": "happiness@example.com",
                    "subject": "July PT Activity Register",
                    "body_text": "Attached.",
                },
                follow_redirects=False,
            )
            self.assertEqual(em2.status_code, 409)

    # ------------------------------------------------------------------
    # Test 3: Admin PT Activity Register, Admin PT Monthly Subscriptions,
    #         Franchisee vs Ordinary Distinction, Paid Snapshots vs Projections,
    #         Dry-Run Safety, Scheduler Status, Independent Controls & Prerequisites
    # ------------------------------------------------------------------
    def test_03_admin_pt_activity_subscriptions_prerequisites_dry_run_and_isolation(self):
        from app.extensions import db
        from app.franchise_client_billing import (
            get_franchise_client_billing_control,
            get_pt_franchise_client_billing_control,
            set_pt_franchise_client_billing_enabled,
        )
        from app.program_subscriptions import (
            commence_pt_subscription_on_first_business,
            get_pm_subscription_control,
            get_pt_scheduling_status,
            get_pt_subscription_control,
            set_pt_monthly_billing_enabled,
        )

        # Happiness (uid=10, eligible Franchisee, 3 businesses: 2 Basic + 1 Comp -> 175 std, 50% discount = 87.50 AIT)
        self._add_pt_business(10, "H Biz 1", [("H Shop 1", "painting")])
        self._add_pt_business(10, "H Biz 2", [("H Shop 2", "plumbing")])
        self._add_pt_business(10, "H Biz 3 BOQ", [("H Shop 3 BOQ", "boq")])
        # Ordinary user (uid=12, NOT a Franchisee, 3 Basic -> 150 std, 0% discount = 150.00 AIT, balance 120 -> 30 shortfall!)
        self._add_pt_business(12, "Ord Biz 1", [("Ord Shop 1", "carpentry")])
        self._add_pt_business(12, "Ord Biz 2", [("Ord Shop 2", "painting")])
        self._add_pt_business(12, "Ord Biz 3", [("Ord Shop 3", "plumbing")])

        # 1. Both PT switches default OFF and PM switches remain OFF
        self.assertFalse(get_pt_subscription_control(session=db.session)["enabled"])
        self.assertFalse(get_pt_franchise_client_billing_control(session=db.session)["enabled"])
        self.assertFalse(get_pm_subscription_control(session=db.session)["enabled"])
        self.assertFalse(get_franchise_client_billing_control(session=db.session)["enabled"])

        # 2. Prerequisite guard: an active unlinked shop (business_id IS NULL) BLOCKS both PT activation switches!
        unlinked_id = int(
            db.session.execute(
                text("""
                    INSERT INTO mech_shops (user_id, business_name, trade, onboarding_status, business_id)
                    VALUES (12, 'Unlinked Legacy Shop', 'mechanic', 'active', NULL)
                    RETURNING id
                """)
            ).scalar_one()
        )
        db.session.commit()
        with self.assertRaises(RuntimeError):
            set_pt_monthly_billing_enabled(True, actor_email="admin@ait.test", session=db.session)
        with self.assertRaises(RuntimeError):
            set_pt_franchise_client_billing_enabled(True, actor_email="admin@ait.test", session=db.session)
        sched_blocked = get_pt_scheduling_status(session=db.session)
        self.assertFalse(sched_blocked["prerequisites"]["ready"])
        self.assertEqual(sched_blocked["prerequisites"]["unlinked_active_shops"], 1)
        self.assertTrue(sched_blocked["automatic_scheduler_implemented"])
        self.assertTrue(sched_blocked["render_configuration_pending"])
        self.assertFalse(sched_blocked["automatic_scheduler_verified"])
        self.assertIn("Implementation Ready — Render Update Pending", sched_blocked["automatic_scheduler_status_label"])
        self.assertEqual(sched_blocked["scheduler_command"], "flask run-programme-subscriptions")

        # Remove the unlinked shop so prerequisites pass cleanly
        db.session.execute(text("DELETE FROM mech_shops WHERE id = :sid"), {"sid": unlinked_id})
        db.session.commit()
        self.assertTrue(get_pt_scheduling_status(session=db.session)["prerequisites"]["ready"])

        client = self.app.test_client()

        # 3. Non-admin users (Franchisee 10 & Ordinary 12) blocked from ALL Admin PT monitoring & control routes!
        for non_admin in (10, 12):
            self._login(client, non_admin, is_admin=False)
            for path in (
                "/admin/pt-activity-register",
                "/admin/pt-activity-register/preview",
                "/admin/pt-activity-register/pdf",
                "/admin/pt-subscriptions",
            ):
                resp = client.get(path, follow_redirects=False)
                self.assertEqual(resp.status_code, 302, msg=f"non-admin {non_admin} not blocked on {path}")
            post_resp = client.post("/admin/pt-subscriptions", data={"action": "enable_sub"}, follow_redirects=False)
            self.assertIn(post_resp.status_code, (302, 403))
            self.assertFalse(get_pt_subscription_control(session=db.session)["enabled"])

        # 4. Authorised Admin views Admin Hub tiles, PT Activity Register, Drill-Down, Preview, Landscape PDF, Email
        self._login(client, 1, is_admin=True)
        hub = client.get("/admin/").get_data(as_text=True)
        self.assertIn("PT Activity Register", hub)
        self.assertIn("PT Monthly Subscriptions", hub)

        reg = client.get("/admin/pt-activity-register?month=2026-07")
        self.assertEqual(reg.status_code, 200)
        rhtml = reg.get_data(as_text=True)
        self.assertIn("pt-activity-register-table", rhtml)
        self.assertIn("Active PT Franchisee (FR-0010)", rhtml)
        self.assertIn("Ordinary User", rhtml)
        self.assertIn("87.50 tokens", rhtml)   # Happiness with 50% discount
        self.assertIn("150.00 tokens", rhtml)  # Ordinary user without discount
        self.assertIn("237.50 tokens", rhtml)  # Combined AIT deduction total

        # User drill-down with Close button
        drill = client.get("/admin/pt-activity-register?month=2026-07&user_id=10")
        self.assertEqual(drill.status_code, 200)
        self.assertIn("pt-tariff-breakdown-panel", drill.get_data(as_text=True))
        self.assertIn("pt-breakdown-close", drill.get_data(as_text=True))

        # Admin Preview, Landscape PDF & Email
        self.assertEqual(client.get("/admin/pt-activity-register/preview?month=2026-07").status_code, 200)
        pdf_r = client.get("/admin/pt-activity-register/pdf?month=2026-07")
        self.assertEqual(pdf_r.status_code, 200)
        self.assertTrue(pdf_r.data.startswith(b"%PDF-"))
        self.assertIn(b"841.", pdf_r.data)

        sent = []
        with patch("app.utils.mailer.send_standard_report_email", side_effect=lambda **kw: sent.append(kw) or True):
            em = client.post(
                "/admin/pt-activity-register/email",
                data={"month": "2026-07", "recipient_email": "director@example.com"},
                follow_redirects=False,
            )
            self.assertEqual(em.status_code, 302)
            self.assertEqual(len(sent), 1)

        # 5. Admin PT Monthly Subscriptions + Dry Run Preview (ZERO financial mutations!)
        sub_page = client.get("/admin/pt-subscriptions")
        self.assertEqual(sub_page.status_code, 200)
        shtml = sub_page.get_data(as_text=True)
        self.assertIn("pt-subscriptions-preview-table", shtml)
        self.assertIn("Implementation Ready — Render Update Pending", shtml)
        self.assertIn("flask run-programme-subscriptions", shtml)
        self.assertIn("OFF (Default)", shtml)

        wallets_before = db.session.execute(text("SELECT user_id, balance FROM ait_token_wallet ORDER BY user_id")).all()
        periods_before = db.session.execute(text("SELECT COUNT(*) FROM ait_program_subscription_period")).scalar_one()
        fc_tx_before = db.session.execute(text("SELECT COUNT(*) FROM franchise_client_transaction")).scalar_one()

        dry = client.post("/admin/pt-subscriptions", data={"action": "dry_run"}, follow_redirects=False)
        self.assertEqual(dry.status_code, 302)
        self.assertEqual(wallets_before, db.session.execute(text("SELECT user_id, balance FROM ait_token_wallet ORDER BY user_id")).all())
        self.assertEqual(periods_before, db.session.execute(text("SELECT COUNT(*) FROM ait_program_subscription_period")).scalar_one())
        self.assertEqual(fc_tx_before, db.session.execute(text("SELECT COUNT(*) FROM franchise_client_transaction")).scalar_one())
        lr = get_pt_scheduling_status(session=db.session)["last_run"]
        self.assertIsNotNone(lr)
        self.assertEqual(lr["outcome"], "dry_run_disabled")

        # 6. Independent activation via Admin POST & Paid Snapshot vs Projection verification
        client.post("/admin/pt-subscriptions", data={"action": "enable_sub"})
        self.assertTrue(get_pt_subscription_control(session=db.session)["enabled"])
        self.assertFalse(get_pt_franchise_client_billing_control(session=db.session)["enabled"])  # Still independent OFF!
        self.assertFalse(get_pm_subscription_control(session=db.session)["enabled"])              # PM untouched OFF!

        # Commence Happiness on 1 July -> creates immutable paid snapshot (87.50)
        commence_pt_subscription_on_first_business(
            10, as_of_date=date(2026, 7, 1), now_utc=datetime(2026, 7, 1, 9, 0, tzinfo=timezone.utc), session=db.session
        )

        # Dry run while ON -> still ZERO extra wallet deductions or period mutations!
        w_after_comm = db.session.execute(text("SELECT user_id, balance FROM ait_token_wallet ORDER BY user_id")).all()
        p_after_comm = db.session.execute(text("SELECT COUNT(*) FROM ait_program_subscription_period")).scalar_one()
        client.post("/admin/pt-subscriptions", data={"action": "dry_run"})
        self.assertEqual(w_after_comm, db.session.execute(text("SELECT user_id, balance FROM ait_token_wallet ORDER BY user_id")).all())
        self.assertEqual(p_after_comm, db.session.execute(text("SELECT COUNT(*) FROM ait_program_subscription_period")).scalar_one())

        # Drill-down on Happiness in PT Subscriptions shows Historical Paid Period Snapshot table!
        sub_drill = client.get("/admin/pt-subscriptions?user_id=10").get_data(as_text=True)
        self.assertIn("pt-paid-history-table", sub_drill)
        self.assertIn("87.50", sub_drill)

        # Toggle PT Franchisee Client Billing ON/OFF independently without touching PM
        client.post("/admin/pt-subscriptions", data={"action": "enable_franchise_billing"})
        self.assertTrue(get_pt_franchise_client_billing_control(session=db.session)["enabled"])
        self.assertFalse(get_franchise_client_billing_control(session=db.session)["enabled"])
        client.post("/admin/pt-subscriptions", data={"action": "disable_franchise_billing"})
        client.post("/admin/pt-subscriptions", data={"action": "disable_sub"})
        self.assertFalse(get_pt_subscription_control(session=db.session)["enabled"])
        self.assertFalse(get_pt_franchise_client_billing_control(session=db.session)["enabled"])


if __name__ == "__main__":
    unittest.main()
