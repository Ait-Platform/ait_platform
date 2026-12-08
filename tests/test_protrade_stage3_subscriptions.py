"""Stage 3 focused verification for ProTrade Monthly Subscriptions, Document Migration 024,
Retirement of Transaction Charging Upon Activation, Server-Side Read-Only Suspension,
Wallet/Dashboard Status, Concurrency Safeguards, and PM Compatibility.

Runs exclusively against guarded local PostgreSQL (localhost/ait_local_db) using
session-temporary pg_temp tables (zero mutations to permanent tables, except one
isolated multi-thread concurrency test that creates and drops its own uniquely prefixed
tables).
"""
from __future__ import annotations

import importlib.util
import json
import os
import re
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from dotenv import dotenv_values
from flask import Flask
from flask_login import LoginManager
from lxml import html as lxml_html
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, scoped_session, sessionmaker
from sqlalchemy.pool import StaticPool
from werkzeug.exceptions import HTTPException

ROOT = Path(__file__).resolve().parents[1]


def _local_pg_url() -> str:
    raw = (
        os.environ.get("PM_LEASE_TEST_DATABASE_URL")
        or dotenv_values(ROOT / ".env").get("DATABASE_URL")
        or ""
    ).strip()
    if not raw:
        return ""
    norm = raw.replace("postgres://", "postgresql://", 1)
    parsed = make_url(norm)
    if (parsed.host or "").lower() not in ("localhost", "127.0.0.1", "::1") or parsed.database != "ait_local_db":
        raise RuntimeError(f"Refusing non-local database: {parsed.host}/{parsed.database}")
    return norm


def _load_migration(filename: str, mod_name: str):
    spec = importlib.util.spec_from_file_location(mod_name, ROOT / "migrations/versions" / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class ProTradeStage3SubscriptionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db_url = _local_pg_url()
        if not cls.db_url:
            raise unittest.SkipTest("Verified local PostgreSQL configuration required")

    def setUp(self):
        from app.auth.routes import auth_bp
        from app.bridge.routes import bridge_bp
        from app.extensions import csrf, db
        from app.models.auth import User
        from app.payments.routes import payment_bp
        from app.program_mechanic import mechanic_bp

        self.app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "static"),
        )
        self.app.config.update(
            SECRET_KEY="pt-stage3-sub-test-secret",
            TESTING=True,
            WTF_CSRF_ENABLED=False,
            SQLALCHEMY_DATABASE_URI=self.db_url,
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
            SQLALCHEMY_ENGINE_OPTIONS={
                "poolclass": StaticPool,
                "connect_args": {"connect_timeout": 5},
            },
        )

        @self.app.route("/", endpoint="public_bp.welcome")
        def _welcome():
            return "welcome"

        @self.app.route("/paystack/start", endpoint="paystack_bp.paystack_start")
        def _paystack_start():
            return "paystack-start"

        @self.app.route("/cultural/wallet/transfer", endpoint="cultural_bp.wallet_transfer_page")
        def _transfer():
            return "transfer"

        self.app.url_build_error_handlers.append(lambda err, ep, vals: f"/stub/{ep}")

        @self.app.context_processor
        def _inject_template_helpers():
            return {
                "csrf_token": lambda: "test-csrf-token",
                "has_endpoint": lambda ep: ep in self.app.view_functions,
                "active_mode": None,
                "now": lambda: datetime.now(timezone.utc),
            }

        db.init_app(self.app)
        csrf.init_app(self.app)
        login_manager = LoginManager()
        login_manager.init_app(self.app)
        login_manager.login_view = "auth_bp.login"

        @login_manager.user_loader
        def _load_user(uid):
            return db.session.get(User, int(uid))

        self.app.register_blueprint(auth_bp)
        self.app.register_blueprint(mechanic_bp)
        self.app.register_blueprint(payment_bp)
        self.app.register_blueprint(bridge_bp)

        self.ctx = self.app.app_context()
        self.ctx.push()
        self.addCleanup(db.engine.dispose)
        self.addCleanup(self.ctx.pop)

        # Build clean isolated pg_temp schema including fractional wallet, subscription tables,
        # protrade_business (via migration 023), and protrade_document (pre-024 initially).
        db.session.execute(text("SET search_path TO pg_temp, public"))
        # Clone ORM-heavy core tables from public schema so every ORM column matches exactly
        for clone_tbl in ("auth_subject", "user_enrollment", "debtor", "debtor_ledger", "ref_country_currency", "subject_country_price"):
            db.session.execute(text(f'CREATE TEMP TABLE "{clone_tbl}" (LIKE public."{clone_tbl}" INCLUDING DEFAULTS)'))
            if clone_tbl != "ref_country_currency":
                seq = f"tmp_pt3_{clone_tbl}_id_seq"
                db.session.execute(text(f'CREATE TEMP SEQUENCE "{seq}"'))
                db.session.execute(text(f'''ALTER TABLE pg_temp."{clone_tbl}" ALTER COLUMN id SET DEFAULT nextval('pg_temp."{seq}"')'''))
                db.session.execute(text(f'ALTER TABLE pg_temp."{clone_tbl}" ADD PRIMARY KEY (id)'))
            if clone_tbl == "user_enrollment":
                db.session.execute(text('ALTER TABLE pg_temp."user_enrollment" ADD UNIQUE (user_id, subject_id)'))
            if clone_tbl == "debtor":
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS shop_id integer'))
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS bank_account_id integer'))
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS sender_profile_id integer'))
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS slug_reference varchar(50)'))
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS reference_id integer'))
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS identity_debtor_id integer'))
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS opening_balance integer DEFAULT 0'))
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS apply_interest boolean DEFAULT false'))
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS interest_rate double precision DEFAULT 0.0'))
                db.session.execute(text('ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS is_active boolean DEFAULT true'))
            if clone_tbl == "debtor_ledger":
                db.session.execute(text('ALTER TABLE pg_temp."debtor_ledger" ADD COLUMN IF NOT EXISTS payment_method varchar(50)'))

        for ddl in (
            """CREATE TEMP TABLE "user" (
                id serial PRIMARY KEY,
                email varchar(255) UNIQUE NOT NULL,
                name varchar(255),
                password_hash varchar(255),
                is_active integer DEFAULT 1
            )""",
            """CREATE TEMP TABLE ait_token_wallet (
                id serial PRIMARY KEY,
                user_id integer NOT NULL UNIQUE REFERENCES "user"(id),
                balance numeric(12,2) NOT NULL DEFAULT 0.00,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE ait_token_transaction (
                id serial PRIMARY KEY,
                wallet_id integer NOT NULL REFERENCES ait_token_wallet(id),
                amount numeric(12,2) NOT NULL,
                description varchar(255),
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE system_settings (
                key varchar(128) PRIMARY KEY,
                value varchar(255),
                updated_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE universal_token_tariff (
                id serial PRIMARY KEY,
                program_slug varchar(64) NOT NULL,
                action_name varchar(64) NOT NULL,
                base_token_cost integer NOT NULL,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP,
                updated_at timestamp DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (program_slug, action_name)
            )""",
            """CREATE TEMP TABLE universal_signup_bonus (
                id serial PRIMARY KEY,
                program_slug varchar(64) NOT NULL UNIQUE,
                bonus_tokens integer NOT NULL
            )""",
            """CREATE TEMP TABLE franchise_registration (
                id serial PRIMARY KEY,
                email varchar(254) NOT NULL UNIQUE,
                user_id integer UNIQUE,
                status varchar(16) NOT NULL,
                franchisee_number varchar(32) UNIQUE,
                history jsonb NOT NULL DEFAULT '[]'::jsonb
            )""",
            """CREATE TEMP TABLE ait_program_subscription (
                id serial PRIMARY KEY,
                user_id integer NOT NULL REFERENCES "user"(id),
                program_slug varchar(50) NOT NULL,
                status varchar(32) NOT NULL DEFAULT 'not_commenced',
                commenced_at timestamptz,
                commencement_date date,
                anniversary_day integer,
                current_period_start date,
                current_period_end date,
                next_renewal_date date,
                grace_until date,
                suspended_at timestamptz,
                last_paid_classification varchar(32),
                last_paid_tariff numeric(12,2),
                last_deduction_at timestamptz,
                last_wallet_transaction_id integer REFERENCES ait_token_transaction(id),
                outstanding_tariff numeric(12,2),
                outstanding_period_key varchar(32),
                anchor_history_json text,
                created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (user_id, program_slug)
            )""",
            """CREATE TEMP TABLE ait_program_subscription_period (
                id serial PRIMARY KEY,
                subscription_id integer NOT NULL REFERENCES ait_program_subscription(id),
                user_id integer NOT NULL REFERENCES "user"(id),
                program_slug varchar(50) NOT NULL,
                period_key varchar(32) NOT NULL,
                period_reference varchar(120) NOT NULL UNIQUE,
                period_start date NOT NULL,
                period_end date NOT NULL,
                billing_trigger varchar(32) NOT NULL,
                is_paid boolean NOT NULL DEFAULT false,
                status varchar(32) NOT NULL,
                classification varchar(32) NOT NULL,
                independent_client_count integer NOT NULL DEFAULT 0,
                tariff_tokens numeric(12,2) NOT NULL,
                standard_total_tokens numeric(12,2) NOT NULL DEFAULT 0.00,
                retained_margin_tokens numeric(12,2) NOT NULL DEFAULT 0.00,
                config_snapshot_json text NOT NULL,
                portfolio_snapshot_json text NOT NULL,
                wallet_transaction_id integer UNIQUE REFERENCES ait_token_transaction(id),
                deducted_at timestamptz,
                grace_until date,
                created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (subscription_id, period_key)
            )""",
            """CREATE TEMP TABLE mech_shops (
                id serial PRIMARY KEY,
                user_id integer NOT NULL REFERENCES "user"(id),
                business_name varchar(150),
                address text,
                phone varchar(50),
                email varchar(150),
                registration_number varchar(100),
                tax_number varchar(100),
                vat_rate double precision DEFAULT 0.0,
                vat_registered boolean,
                logo_url varchar(255),
                letterhead_url varchar(255),
                use_custom_letterhead boolean DEFAULT false,
                terms_and_conditions text,
                bank_details text,
                trade varchar(50) DEFAULT 'mechanic',
                onboarding_status varchar(50) DEFAULT 'active',
                shadow_spent_cents integer DEFAULT 0,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE mech_catalog_parts (
                id serial PRIMARY KEY,
                user_id integer,
                shop_id integer REFERENCES mech_shops(id),
                trade varchar(50),
                part_name varchar(150) NOT NULL,
                item_code varchar(50),
                category varchar(50),
                default_price double precision DEFAULT 0.0,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE mech_clients (
                id serial PRIMARY KEY,
                user_id integer NOT NULL REFERENCES "user"(id),
                shop_id integer REFERENCES mech_shops(id),
                name varchar(150) NOT NULL,
                phone varchar(50),
                email varchar(150),
                address text,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE mech_vehicles (
                id serial PRIMARY KEY,
                client_id integer NOT NULL REFERENCES mech_clients(id),
                make varchar(50),
                model varchar(50),
                year integer,
                registration_number varchar(50),
                vin varchar(100),
                odometer varchar(50),
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE mech_job_cards (
                id serial PRIMARY KEY,
                job_number varchar(50),
                quotation_seq integer,
                vehicle_id integer REFERENCES mech_vehicles(id),
                shop_id integer REFERENCES mech_shops(id),
                debtor_id integer,
                is_draft boolean DEFAULT false,
                status varchar(50) DEFAULT 'Active',
                description text,
                vat_rate double precision DEFAULT 0.0,
                tax_snapshot json,
                deposit_amount double precision DEFAULT 0.0,
                payment_method varchar(50),
                next_service_due date,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP,
                completed_at timestamp
            )""",
            """CREATE TEMP TABLE mech_invoices (
                id serial PRIMARY KEY,
                job_card_id integer REFERENCES mech_job_cards(id),
                boq_quote_id integer,
                invoice_number varchar(50),
                source_data json,
                subtotal double precision DEFAULT 0.0,
                tax double precision DEFAULT 0.0,
                total double precision DEFAULT 0.0,
                status varchar(50) DEFAULT 'Unpaid',
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE protrade_boq_items (
                id serial PRIMARY KEY,
                user_id integer NOT NULL REFERENCES "user"(id),
                shop_id integer NOT NULL REFERENCES mech_shops(id),
                trade varchar(50) NOT NULL,
                code varchar(50) NOT NULL,
                description text NOT NULL,
                unit varchar(8) NOT NULL,
                material_rate numeric(14,2),
                labour_rate numeric(14,2),
                combined_rate numeric,
                legacy_part_id integer,
                total_rate numeric,
                quantity numeric(14,3) DEFAULT 1,
                total_amount numeric(28,2) DEFAULT 0,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE sender_profile (
                id serial PRIMARY KEY,
                user_id integer NOT NULL REFERENCES "user"(id),
                business_name varchar(150),
                address text,
                phone varchar(50),
                email varchar(150),
                logo_url varchar(255),
                letterhead_url varchar(255),
                use_custom_letterhead boolean DEFAULT false,
                is_default boolean DEFAULT false
            )""",
            """CREATE TEMP TABLE protrade_boq_quotes (
                id serial PRIMARY KEY,
                user_id integer NOT NULL REFERENCES "user"(id),
                shop_id integer NOT NULL REFERENCES mech_shops(id),
                debtor_id integer REFERENCES debtor(id),
                client_id integer REFERENCES mech_clients(id),
                is_draft boolean DEFAULT false,
                trade varchar(50) NOT NULL,
                quote_number varchar(50) NOT NULL UNIQUE,
                boq_sections json NOT NULL DEFAULT '[]'::json,
                quotation_seq integer,
                client_name varchar(150) NOT NULL,
                client_phone varchar(50),
                client_email varchar(150),
                client_address text,
                items json NOT NULL DEFAULT '[]'::json,
                tax_snapshot json,
                subtotal numeric(28,2) NOT NULL DEFAULT 0,
                grand_total numeric(28,2) NOT NULL DEFAULT 0,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE protrade_pricing_revision (
                id serial PRIMARY KEY,
                user_id integer,
                "values" json NOT NULL,
                reason varchar(400) NOT NULL,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP,
                transaction_id bigint DEFAULT txid_current()
            )""",
            """CREATE TEMP TABLE protrade_vat_rate (
                id serial PRIMARY KEY,
                effective_date date NOT NULL DEFAULT CURRENT_DATE,
                rate numeric(5,2) NOT NULL DEFAULT 15.00,
                user_id integer,
                reason varchar(400) NOT NULL DEFAULT 'Standard',
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE protrade_document (
                id serial PRIMARY KEY,
                user_id integer NOT NULL REFERENCES "user"(id),
                shop_id integer REFERENCES mech_shops(id),
                debtor_id integer REFERENCES debtor(id),
                document_key varchar(120) NOT NULL,
                kind varchar(12) NOT NULL,
                token_transaction_id integer NOT NULL UNIQUE REFERENCES ait_token_transaction(id),
                tokens integer NOT NULL DEFAULT 10,
                snapshot json,
                pdf bytea,
                created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT uq_protrade_document_key UNIQUE (user_id, document_key),
                CONSTRAINT ck_protrade_document_charge CHECK (tokens > 0 AND kind IN ('quote','invoice','soa','boq_section')),
                CONSTRAINT ck_protrade_soa_snapshot CHECK (kind <> 'soa' OR (shop_id IS NOT NULL AND debtor_id IS NOT NULL AND snapshot IS NOT NULL AND pdf IS NOT NULL))
            )""",
        ):
            db.session.execute(text(ddl))

        # Install the production protrade_document_immutable trigger on pg_temp.protrade_document
        db.session.execute(
            text(
                """
                CREATE OR REPLACE FUNCTION pg_temp.protrade_keep_document_receipt()
                RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'Document receipt is immutable';
                END $$;
                CREATE TRIGGER protrade_document_immutable
                    BEFORE UPDATE OR DELETE ON pg_temp.protrade_document
                    FOR EACH ROW EXECUTE FUNCTION pg_temp.protrade_keep_document_receipt();
                """
            )
        )

        # Seed subjects, countries, tariffs, and test users
        db.session.execute(
            text(
                """
                INSERT INTO auth_subject (slug, name, is_active) VALUES
                    ('billing', 'Property Management', 1),
                    ('mechanic', 'ProTrade', 1);
                INSERT INTO pg_temp.ref_country_currency
                    SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA', 'GB');
                INSERT INTO "user" (id, email, name, password_hash, is_active) VALUES
                    (10, 'pt.ordinary@example.com', 'Ordinary PT User', 'h', 1),
                    (20, 'pt.franchisee@example.com', 'Franchisee PT User', 'h', 1),
                    (30, 'pt.other@example.com', 'Other PT User', 'h', 1);
                SELECT setval(pg_get_serial_sequence('pg_temp."user"', 'id'), 100);
                INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency)
                    SELECT u.id, s.id, 'active', 'ZA', 'ZAR'
                      FROM "user" u CROSS JOIN auth_subject s WHERE s.slug = 'mechanic';
                INSERT INTO universal_token_tariff (program_slug, action_name, base_token_cost) VALUES
                    ('protrade', 'quote', 10),
                    ('protrade', 'invoice', 10),
                    ('protrade', 'soa', 10),
                    ('protrade', 'boq_section', 25),
                    ('mechanic', 'generate_schedule', 10);
                """
            )
        )
        from app.program_pricing import ensure_programme_tier_tariffs
        ensure_programme_tier_tariffs("billing", session=db.session)
        ensure_programme_tier_tariffs("mechanic", session=db.session)
        db.session.commit()

        # Run migration 023 so protrade_business exists cleanly
        self._apply_migration("protrade_business_identity_023.py", "mig_023", direction="upgrade")

    def _apply_migration(self, filename: str, mod_name: str, direction: str = "upgrade"):
        from app.extensions import db
        mod = _load_migration(filename, mod_name)
        conn = db.session.connection()
        ctx = MigrationContext.configure(conn)
        with patch.object(mod, "op", Operations(ctx)):
            if direction == "upgrade":
                mod.upgrade()
            else:
                mod.downgrade()
        db.session.commit()
        return mod

    def _set_wallet(self, user_id: int, balance: Decimal | int | str):
        from app.extensions import db
        bal = Decimal(str(balance)).quantize(Decimal("0.01"))
        db.session.execute(
            text(
                """
                INSERT INTO ait_token_wallet (user_id, balance) VALUES (:u, :b)
                ON CONFLICT (user_id) DO UPDATE SET balance = EXCLUDED.balance
                """
            ),
            {"u": user_id, "b": bal},
        )
        db.session.commit()

    def _wallet_balance(self, user_id: int) -> Decimal:
        from app.extensions import db
        val = db.session.execute(
            text("SELECT balance FROM ait_token_wallet WHERE user_id = :u"),
            {"u": user_id},
        ).scalar()
        return Decimal(str(val or "0.00")).quantize(Decimal("0.01"))

    def _make_franchisee(self, user_id: int, *, enabled: bool = True, suspended: bool = False):
        from app.extensions import db
        hist = [{"action": "approved"}]
        if suspended:
            hist.append({"action": "suspended"})
        db.session.execute(
            text(
                """
                INSERT INTO franchise_registration (email, user_id, status, franchisee_number, history)
                VALUES (:em, :u, 'Approved', :num, CAST(:h AS jsonb))
                ON CONFLICT (user_id) DO UPDATE SET history = EXCLUDED.history, status = 'Approved'
                """
            ),
            {"em": f"fr{user_id}@example.com", "u": user_id, "num": f"FR-{user_id:04d}", "h": json.dumps(hist)},
        )
        db.session.execute(
            text(
                """
                INSERT INTO system_settings (key, value) VALUES ('franchise_enabled_mechanic', :v)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
                """
            ),
            {"v": "1" if enabled else "0"},
        )
        db.session.commit()

    def _add_business_with_shop(self, user_id: int, name: str, *, trade: str = "carpentry", business_id: int | None = None):
        from app.extensions import db
        if business_id is None:
            business_id = db.session.execute(
                text(
                    "INSERT INTO protrade_business (user_id, business_name, is_archived) "
                    "VALUES (:u, :n, false) RETURNING id"
                ),
                {"u": user_id, "n": name},
            ).scalar_one()
        shop_id = db.session.execute(
            text(
                "INSERT INTO mech_shops (user_id, business_name, trade, onboarding_status, business_id) "
                "VALUES (:u, :n, :t, 'active', :b) RETURNING id"
            ),
            {"u": user_id, "n": name, "t": trade, "b": int(business_id)},
        ).scalar_one()
        db.session.commit()
        return int(business_id), int(shop_id)

    def _add_debtor(self, user_id: int, shop_id: int, name: str = "Debtor A") -> int:
        from app.extensions import db
        did = db.session.execute(
            text(
                "INSERT INTO debtor (user_id, shop_id, name, slug_reference) "
                "VALUES (:u, :s, :n, 'mechanic') RETURNING id"
            ),
            {"u": user_id, "s": shop_id, "n": name},
        ).scalar_one()
        db.session.commit()
        return int(did)

    # -----------------------------------------------------------------------
    # 1. Migration 024 safety, guarded downgrade, re-upgrade & historical preservation
    # -----------------------------------------------------------------------
    def test_1_migration_024_upgrade_guarded_downgrade_reupgrade_and_historical_preservation(self):
        from app.extensions import db
        from app.program_subscriptions import (
            protrade_document_supports_subscription,
            set_pt_monthly_billing_enabled,
        )

        # Pre-024: PT activation MUST refuse to turn ON until 024 is applied
        self.assertFalse(protrade_document_supports_subscription(db.session))
        with self.assertRaisesRegex(RuntimeError, "required subscription migrations"):
            set_pt_monthly_billing_enabled(True, session=db.session)
        db.session.rollback()

        # Seed historical paid documents + wallet transaction before migration 024
        self._set_wallet(10, 100)
        wid = db.session.execute(text("SELECT id FROM ait_token_wallet WHERE user_id = 10")).scalar_one()
        _, shop_id = self._add_business_with_shop(10, "Legacy Shop", trade="carpentry")
        debtor_id = self._add_debtor(10, shop_id, "Legacy Debtor")
        tx_id = db.session.execute(
            text("INSERT INTO ait_token_transaction (wallet_id, amount, description) VALUES (:w, -10, 'Legacy SOA') RETURNING id"),
            {"w": wid},
        ).scalar_one()
        db.session.execute(
            text(
                "INSERT INTO protrade_document (user_id, shop_id, debtor_id, document_key, kind, token_transaction_id, tokens, snapshot, pdf) "
                "VALUES (10, :s, :d, 'soa:legacy-1', 'soa', :tx, 10, CAST(:snap AS json), :pdf)"
            ),
            {"s": shop_id, "d": debtor_id, "tx": tx_id, "snap": json.dumps({"closing": 1000}), "pdf": b"%PDF-1.4 legacy"},
        )
        db.session.commit()

        # 1) Upgrade 024
        self._apply_migration("protrade_subscription_documents_024.py", "mig_024", direction="upgrade")
        self.assertTrue(protrade_document_supports_subscription(db.session))

        # Historical paid document & immutability trigger preserved untouched
        hist = db.session.execute(
            text("SELECT tokens, token_transaction_id, pdf FROM protrade_document WHERE document_key = 'soa:legacy-1'")
        ).mappings().first()
        self.assertEqual(hist["tokens"], 10)
        self.assertEqual(hist["token_transaction_id"], tx_id)
        self.assertEqual(bytes(hist["pdf"]), b"%PDF-1.4 legacy")
        with self.assertRaises(Exception):
            db.session.execute(text("UPDATE protrade_document SET tokens = 0 WHERE document_key = 'soa:legacy-1'"))
            db.session.commit()
        db.session.rollback()

        # Invalid hybrid rows rejected by ck_protrade_document_charge
        tx_id2 = db.session.execute(
            text("INSERT INTO ait_token_transaction (wallet_id, amount, description) VALUES (:w, -10, 'Other') RETURNING id"),
            {"w": wid},
        ).scalar_one()
        db.session.commit()
        with self.assertRaises(IntegrityError):
            db.session.execute(
                text(
                    "INSERT INTO protrade_document (user_id, shop_id, debtor_id, document_key, kind, token_transaction_id, tokens) "
                    "VALUES (10, :s, :d, 'quote:bad-1', 'quote', :tx, 0)"
                ),
                {"s": shop_id, "d": debtor_id, "tx": tx_id2},
            )
            db.session.commit()
        db.session.rollback()

        with self.assertRaises(IntegrityError):
            db.session.execute(
                text(
                    "INSERT INTO protrade_document (user_id, shop_id, debtor_id, document_key, kind, token_transaction_id, tokens) "
                    "VALUES (10, :s, :d, 'quote:bad-2', 'quote', NULL, 10)"
                ),
                {"s": shop_id, "d": debtor_id},
            )
            db.session.commit()
        db.session.rollback()

        # 2) Clean downgrade when NO subscription-covered (tokens=0) rows exist -> re-upgrade
        self._apply_migration("protrade_subscription_documents_024.py", "mig_024", direction="downgrade")
        self.assertFalse(protrade_document_supports_subscription(db.session))
        self._apply_migration("protrade_subscription_documents_024.py", "mig_024", direction="upgrade")
        self.assertTrue(protrade_document_supports_subscription(db.session))

        # 3) Insert subscription-covered document (tokens=0, token_transaction_id=NULL) -> guarded downgrade refuses
        db.session.execute(
            text(
                "INSERT INTO protrade_document (user_id, shop_id, debtor_id, document_key, kind, token_transaction_id, tokens, snapshot, pdf) "
                "VALUES (10, :s, :d, 'soa:sub-1', 'soa', NULL, 0, CAST(:snap AS json), :pdf)"
            ),
            {"s": shop_id, "d": debtor_id, "snap": json.dumps({"closing": 500}), "pdf": b"%PDF-1.4 sub"},
        )
        db.session.commit()
        with self.assertRaisesRegex(RuntimeError, "Refusing downgrade"):
            self._apply_migration("protrade_subscription_documents_024.py", "mig_024", direction="downgrade")
        db.session.rollback()

    # -----------------------------------------------------------------------
    # 2. Full PT Lifecycle, Franchisee Calculations, Mid-Cycle, Grace, Suspension & Restoration
    # -----------------------------------------------------------------------
    def test_2_pt_lifecycle_commencement_franchisee_renewals_grace_suspension_restoration(self):
        from app.extensions import db
        from app.program_subscriptions import (
            commence_pt_subscription_on_first_business,
            get_pm_subscription_control,
            get_pt_subscription_control,
            get_pt_subscription_state,
            is_pt_monthly_billing_enabled,
            process_user_subscription,
            set_pt_monthly_billing_enabled,
            try_restore_subscription_after_topup,
        )

        self._apply_migration("protrade_subscription_documents_024.py", "mig_024", direction="upgrade")

        # Default state: both PT and PM activation OFF
        self.assertFalse(is_pt_monthly_billing_enabled(session=db.session))
        self.assertFalse(get_pt_subscription_control(session=db.session)["enabled"])
        self.assertFalse(get_pm_subscription_control(session=db.session)["enabled"])

        # Existing user 10 has a shop BEFORE activation -> toggling PT ON gives prospective commencement = today
        b1, _ = self._add_business_with_shop(10, "Alpha Carpentry", trade="carpentry")
        self._set_wallet(10, 200)
        ctrl = set_pt_monthly_billing_enabled(True, actor_email="owner@example.com", as_of_date=date(2027, 1, 31), session=db.session)
        self.assertTrue(ctrl["enabled"])
        self.assertEqual(ctrl["prospective_initialized"], 1)
        # PM activation switch MUST remain OFF (completely independent!)
        self.assertFalse(get_pm_subscription_control(session=db.session)["enabled"])
        # Zero deductions merely from toggling activation ON
        self.assertEqual(self._wallet_balance(10), Decimal("200.00"))

        # Process prospective commencement on 31 Jan 2027 -> Basic 50 deducted, next renewal clamped to 28 Feb 2027
        c1 = process_user_subscription(10, program_slug="mechanic", as_of_date=date(2027, 1, 31), session=db.session)
        self.assertEqual(c1["outcome"], "paid")
        self.assertEqual(c1["tariff_tokens"], Decimal("50.00"))
        self.assertEqual(c1["period_start"], date(2027, 1, 31))
        self.assertEqual(c1["period_end"], date(2027, 2, 28))
        self.assertEqual(c1["anniversary_day"], 31)
        self.assertEqual(self._wallet_balance(10), Decimal("150.00"))

        # 7-day advance renewal reminder check on 22 Feb (6 days before 28 Feb)
        st_rem = get_pt_subscription_state(10, as_of_date=date(2027, 2, 22), evaluate_due=False, session=db.session)
        self.assertTrue(st_rem["show_renewal_reminder"])
        self.assertEqual(st_rem["reminder_days_left"], 6)

        # Mid-cycle upgrade: adding active BOQ shop to b1 changes classification to Comprehensive (75)
        # ONLY effective at next renewal (zero mid-cycle / pro-rata deduction!)
        self._add_business_with_shop(10, "Alpha BOQ", trade="boq", business_id=b1)
        mid = commence_pt_subscription_on_first_business(10, as_of_date=date(2027, 2, 10), session=db.session)
        self.assertEqual(mid["outcome"], "already_commenced")
        self.assertTrue(mid["tariff_changed"])
        self.assertEqual(mid["paid_tariff"], Decimal("50.00"))
        self.assertEqual(mid["upcoming_tariff"], Decimal("75.00"))
        self.assertEqual(self._wallet_balance(10), Decimal("150.00"))

        # Renewal on 28 Feb 2027 charges 75 (Comprehensive) and preserves anchor day 31 -> 31 Mar 2027!
        r2 = process_user_subscription(10, program_slug="mechanic", as_of_date=date(2027, 2, 28), session=db.session)
        self.assertEqual(r2["outcome"], "paid")
        self.assertEqual(r2["tariff_tokens"], Decimal("75.00"))
        self.assertEqual(r2["period_end"], date(2027, 3, 31))
        self.assertEqual(self._wallet_balance(10), Decimal("75.00"))

        # Renewal on 31 Mar 2027: drain wallet to 20 -> insufficient -> 7-day grace period (zero partial debit!)
        self._set_wallet(10, 20)
        g1 = process_user_subscription(10, program_slug="mechanic", as_of_date=date(2027, 3, 31), session=db.session)
        self.assertEqual(g1["outcome"], "grace_period")
        self.assertEqual(g1["required_tokens"], Decimal("75.00"))
        self.assertEqual(g1["shortfall_tokens"], Decimal("55.00"))
        self.assertEqual(g1["grace_until"], date(2027, 4, 7))
        self.assertEqual(self._wallet_balance(10), Decimal("20.00"))

        # During grace period (5 Apr): NOT read-only yet
        st_grace = get_pt_subscription_state(10, as_of_date=date(2027, 4, 5), evaluate_due=False, session=db.session)
        self.assertEqual(st_grace["status"], "grace_period")
        self.assertFalse(st_grace["is_read_only"])

        # After grace expiry (8 Apr): transitions to suspended (read-only) with zero negative balance
        s1 = process_user_subscription(10, program_slug="mechanic", as_of_date=date(2027, 4, 8), session=db.session)
        self.assertEqual(s1["outcome"], "suspended")
        self.assertEqual(self._wallet_balance(10), Decimal("20.00"))
        st_susp = get_pt_subscription_state(10, as_of_date=date(2027, 4, 8), evaluate_due=False, session=db.session)
        self.assertTrue(st_susp["is_read_only"])

        # Post-suspension top-up (20 -> 100) on 15 Apr -> restores ONE prospective month (15 Apr -> 15 May), re-anchored day 15!
        self._set_wallet(10, 100)
        rest = try_restore_subscription_after_topup(10, preferred_program_slug="mechanic", as_of_date=date(2027, 4, 15), session=db.session)
        self.assertEqual(rest["outcome"], "paid")
        self.assertEqual(rest["tariff_tokens"], Decimal("75.00"))
        self.assertEqual(rest["period_start"], date(2027, 4, 15))
        self.assertEqual(rest["period_end"], date(2027, 5, 15))
        self.assertEqual(rest["anniversary_day"], 15)
        self.assertEqual(self._wallet_balance(10), Decimal("25.00"))

        # Verify Franchisee (user 20) exact Decimal subscription deduction across 2 Basic + 1 Comprehensive -> 87.50 tokens
        self._make_franchisee(20, enabled=True, suspended=False)
        self._add_business_with_shop(20, "Client B1", trade="carpentry")
        self._add_business_with_shop(20, "Client B2", trade="plumbing")
        self._add_business_with_shop(20, "Client C1", trade="boq")
        self._set_wallet(20, 200)
        fr_res = commence_pt_subscription_on_first_business(20, as_of_date=date(2027, 5, 1), session=db.session)
        self.assertEqual(fr_res["outcome"], "paid")
        self.assertEqual(fr_res["tariff_tokens"], Decimal("87.50"))
        self.assertEqual(self._wallet_balance(20), Decimal("112.50"))

        # Verify ordinary user (user 30) with 3 Basic businesses pays 100% (150.00 tokens, no discount)
        for idx in range(3):
            self._add_business_with_shop(30, f"Ord Biz {idx}", trade="painting")
        self._set_wallet(30, 200)
        ord_res = commence_pt_subscription_on_first_business(30, as_of_date=date(2027, 5, 1), session=db.session)
        self.assertEqual(ord_res["outcome"], "paid")
        self.assertEqual(ord_res["tariff_tokens"], Decimal("150.00"))
        self.assertEqual(self._wallet_balance(30), Decimal("50.00"))

        # Immutable period snapshot persisted for user 20 with exact Decimal commercial breakdown
        snap_raw = db.session.execute(
            text(
                "SELECT portfolio_snapshot_json FROM ait_program_subscription_period "
                "WHERE user_id = 20 AND program_slug = 'mechanic' LIMIT 1"
            )
        ).scalar_one()
        snap = json.loads(snap_raw)
        self.assertEqual(snap["program_slug"], "mechanic")
        self.assertEqual(snap["combined_standard_tariff"], "175.00")
        self.assertEqual(snap["commercial_discount_amount"], "87.50")
        self.assertEqual(snap["actual_ait_deduction"], "87.50")

    # -----------------------------------------------------------------------
    # 3. Concurrency & Duplicate Deduction Protection
    # -----------------------------------------------------------------------
    def test_3_concurrent_pt_subscription_deductions_charge_strictly_once(self):
        from app.program_subscriptions import process_user_subscription

        prefix = "pt_sub_conc_" + uuid4().hex[:8] + "_"
        tables = (
            "user",
            "ait_token_wallet",
            "ait_token_transaction",
            "system_settings",
            "universal_token_tariff",
            "universal_signup_bonus",
            "franchise_registration",
            "ait_program_subscription",
            "ait_program_subscription_period",
            "protrade_business",
            "mech_shops",
            "protrade_document",
        )
        engine = sa.create_engine(self.db_url)

        @sa.event.listens_for(engine, "before_cursor_execute", retval=True)
        def _rewrite(connection, cursor, statement, parameters, context, executemany):
            # Rewrite isolated table names (and to_regclass/pg_attribute string literals)
            for t in tables:
                statement = re.sub(r'(?<![\w])' + re.escape(t) + r'(?![\w])', prefix + t, statement)
            return statement, parameters

        setup_conn = engine.connect()
        try:
            for ddl in (
                f'CREATE TABLE "{prefix}user" (id integer PRIMARY KEY, email varchar(255) UNIQUE, name varchar(255))',
                f'CREATE TABLE "{prefix}ait_token_wallet" (id serial PRIMARY KEY, user_id integer UNIQUE NOT NULL, balance numeric(12,2) NOT NULL DEFAULT 0.00, created_at timestamp DEFAULT CURRENT_TIMESTAMP)',
                f'CREATE TABLE "{prefix}ait_token_transaction" (id serial PRIMARY KEY, wallet_id integer NOT NULL, amount numeric(12,2) NOT NULL, description varchar(255), created_at timestamp DEFAULT CURRENT_TIMESTAMP)',
                f'CREATE TABLE "{prefix}system_settings" (key varchar(128) PRIMARY KEY, value varchar(255), updated_at timestamp DEFAULT CURRENT_TIMESTAMP)',
                f'CREATE TABLE "{prefix}universal_token_tariff" (id serial PRIMARY KEY, program_slug varchar(64), action_name varchar(64), base_token_cost integer, UNIQUE(program_slug, action_name))',
                f'CREATE TABLE "{prefix}universal_signup_bonus" (id serial PRIMARY KEY, program_slug varchar(64) UNIQUE, bonus_tokens integer)',
                f'CREATE TABLE "{prefix}franchise_registration" (id serial PRIMARY KEY, email varchar(254) UNIQUE, user_id integer UNIQUE, status varchar(16), franchisee_number varchar(32), history jsonb DEFAULT \'[]\'::jsonb)',
                f'CREATE TABLE "{prefix}protrade_business" (id serial PRIMARY KEY, user_id integer NOT NULL, business_name varchar(150) NOT NULL, registration_number varchar(100), tax_number varchar(100), contact_email varchar(150), contact_phone varchar(50), is_archived boolean DEFAULT false, created_at timestamptz DEFAULT CURRENT_TIMESTAMP)',
                f'CREATE TABLE "{prefix}mech_shops" (id serial PRIMARY KEY, user_id integer NOT NULL, business_name varchar(150), trade varchar(50), onboarding_status varchar(50) DEFAULT \'active\', registration_number varchar(100), tax_number varchar(100), email varchar(150), phone varchar(50), business_id integer)',
                f'CREATE TABLE "{prefix}protrade_document" (id serial PRIMARY KEY, token_transaction_id integer NULL)',
                f"""CREATE TABLE "{prefix}ait_program_subscription" (
                    id serial PRIMARY KEY, user_id integer NOT NULL, program_slug varchar(50) NOT NULL,
                    status varchar(32) NOT NULL DEFAULT 'not_commenced', commenced_at timestamptz, commencement_date date,
                    anniversary_day integer, current_period_start date, current_period_end date, next_renewal_date date,
                    grace_until date, suspended_at timestamptz, last_paid_classification varchar(32),
                    last_paid_tariff numeric(12,2), last_deduction_at timestamptz, last_wallet_transaction_id integer,
                    outstanding_tariff numeric(12,2), outstanding_period_key varchar(32), anchor_history_json text,
                    created_at timestamptz DEFAULT CURRENT_TIMESTAMP, updated_at timestamptz DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE (user_id, program_slug)
                )""",
                f"""CREATE TABLE "{prefix}ait_program_subscription_period" (
                    id serial PRIMARY KEY, subscription_id integer NOT NULL, user_id integer NOT NULL,
                    program_slug varchar(50) NOT NULL, period_key varchar(32) NOT NULL, period_reference varchar(120) UNIQUE NOT NULL,
                    period_start date NOT NULL, period_end date NOT NULL, billing_trigger varchar(32) NOT NULL,
                    is_paid boolean NOT NULL DEFAULT false, status varchar(32) NOT NULL, classification varchar(32) NOT NULL,
                    independent_client_count integer NOT NULL DEFAULT 0, tariff_tokens numeric(12,2) NOT NULL,
                    standard_total_tokens numeric(12,2) NOT NULL DEFAULT 0.00, retained_margin_tokens numeric(12,2) NOT NULL DEFAULT 0.00,
                    config_snapshot_json text NOT NULL, portfolio_snapshot_json text NOT NULL,
                    wallet_transaction_id integer UNIQUE, deducted_at timestamptz, grace_until date,
                    created_at timestamptz DEFAULT CURRENT_TIMESTAMP, updated_at timestamptz DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE (subscription_id, period_key)
                )""",
            ):
                setup_conn.exec_driver_sql(ddl)
            setup_conn.exec_driver_sql(f'INSERT INTO "{prefix}user" VALUES (77, \'conc@example.com\', \'Conc\')')
            setup_conn.exec_driver_sql(f'INSERT INTO "{prefix}ait_token_wallet" (user_id, balance) VALUES (77, 200.00)')
            setup_conn.exec_driver_sql(
                f'INSERT INTO "{prefix}system_settings" (key, value) VALUES (\'pt_monthly_subscription_control\', \'{{"enabled":true}}\')'
            )
            setup_conn.exec_driver_sql(f'INSERT INTO "{prefix}protrade_business" (id, user_id, business_name) VALUES (1, 77, \'Conc Biz\')')
            setup_conn.exec_driver_sql(f'INSERT INTO "{prefix}mech_shops" (user_id, business_name, trade, onboarding_status, business_id) VALUES (77, \'Conc Biz\', \'carpentry\', \'active\', 1)')
            setup_conn.exec_driver_sql(
                f'INSERT INTO "{prefix}ait_program_subscription" (user_id, program_slug, status, commencement_date, anniversary_day, next_renewal_date) '
                f"VALUES (77, 'mechanic', 'not_commenced', DATE '2027-06-01', 1, DATE '2027-06-01')"
            )
            setup_conn.commit()

            SessionFactory = scoped_session(sessionmaker(bind=engine))
            barrier = threading.Barrier(4)

            def _worker(_idx):
                s = SessionFactory()
                try:
                    barrier.wait(timeout=5)
                    return process_user_subscription(77, program_slug="mechanic", as_of_date=date(2027, 6, 1), session=s)
                finally:
                    SessionFactory.remove()

            with ThreadPoolExecutor(max_workers=4) as pool:
                outcomes = list(pool.map(_worker, range(4)))

            paid_outcomes = [o for o in outcomes if o.get("outcome") == "paid"]
            self.assertEqual(len(paid_outcomes), 1, f"Expected exactly 1 paid outcome, got {outcomes}")

            final_bal = setup_conn.exec_driver_sql(
                f'SELECT balance FROM "{prefix}ait_token_wallet" WHERE user_id = 77'
            ).scalar_one()
            tx_count = setup_conn.exec_driver_sql(
                f'SELECT COUNT(*) FROM "{prefix}ait_token_transaction"'
            ).scalar_one()
            period_count = setup_conn.exec_driver_sql(
                f'SELECT COUNT(*) FROM "{prefix}ait_program_subscription_period"'
            ).scalar_one()
            self.assertEqual(Decimal(str(final_bal)), Decimal("150.00"))
            self.assertEqual(int(tx_count), 1)
            self.assertEqual(int(period_count), 1)
        finally:
            for t in reversed(tables):
                setup_conn.exec_driver_sql(f'DROP TABLE IF EXISTS "{prefix}{t}" CASCADE')
            setup_conn.commit()
            setup_conn.close()
            engine.dispose()

    # -----------------------------------------------------------------------
    # 4. All 6 Legacy Charging Locations: OFF vs ON + Transition Safety (No Double Charging)
    # -----------------------------------------------------------------------
    def test_4_all_six_charging_locations_off_vs_on_and_transition_no_double_charging(self):
        from app.extensions import db
        from app.models.mechanic import ProTradeBoqQuote
        from app.program_subscriptions import (
            commence_pt_subscription_on_first_business,
            set_pt_monthly_billing_enabled,
        )
        from app.protrade_documents import charge_document
        from app.protrade_sections import require_paid_sections

        self._apply_migration("protrade_subscription_documents_024.py", "mig_024", direction="upgrade")
        _, shop_id = self._add_business_with_shop(10, "Trade Co", trade="boq")
        debtor_id = self._add_debtor(10, shop_id, "Client One")
        self._set_wallet(10, 300)

        client = self.app.test_client()
        with client.session_transaction() as sess:
            sess["_user_id"] = "10"
            sess["user_id"] = 10
            sess["email"] = "pt.ordinary@example.com"

        # A) Activation OFF -> ALL 6 locations deduct legacy transaction tokens
        # 1. Non-mechanic quotation (10)
        d1 = charge_document(10, shop_id, debtor_id, "boq-quote:1", "quote")
        # 2. Mechanic quotation (10)
        d2 = charge_document(10, shop_id, debtor_id, "mechanic-quote:1", "quote")
        # 3. Invoice conversion (10)
        d3 = charge_document(10, shop_id, debtor_id, "invoice:1", "invoice", snapshot={"invoice": "INV-1"})
        # 4. Debtor SOA (10)
        d4 = charge_document(10, shop_id, debtor_id, "soa:off:1", "soa", snapshot={"closing": 0}, pdf=b"%PDF-1.4 off")
        # 5. BOQ section (25)
        d5 = charge_document(10, shop_id, debtor_id, "boq-section:1:s1", "boq_section", snapshot={"section": "S1"}, pdf=b"%PDF-1.4 b1")
        db.session.commit()
        for doc, exp_tokens in ((d1, 10), (d2, 10), (d3, 10), (d4, 10), (d5, 25)):
            self.assertEqual(doc.tokens, exp_tokens)
            self.assertIsNotNone(doc.token_transaction_id)
        # 6. Legacy Debtors Schedule (10)
        sched_off = client.post("/mechanic/generate_debtors_schedule", data={})
        self.assertEqual(sched_off.status_code, 200)
        # Total deducted while OFF: 10+10+10+10+25+10 = 75 -> balance 225
        self.assertEqual(self._wallet_balance(10), Decimal("225.00"))

        # B) Activation ON -> commence subscription (Comprehensive = 75, balance 150)
        set_pt_monthly_billing_enabled(True, actor_email="owner@example.com", as_of_date=date(2027, 1, 10), session=db.session)
        sub_c = commence_pt_subscription_on_first_business(10, as_of_date=date(2027, 1, 10), session=db.session)
        self.assertEqual(sub_c["outcome"], "paid")
        self.assertEqual(self._wallet_balance(10), Decimal("150.00"))

        # All 6 locations now deduct ZERO separate tokens while preserving receipts, duplicate guard & BOQ section integrity!
        with patch("app.program_subscriptions.billing_today", return_value=date(2027, 1, 15)):
            s1 = charge_document(10, shop_id, debtor_id, "boq-quote:2", "quote")
            s2 = charge_document(10, shop_id, debtor_id, "mechanic-quote:2", "quote")
            s3 = charge_document(10, shop_id, debtor_id, "invoice:2", "invoice", snapshot={"invoice": "INV-2"})
            s4 = charge_document(10, shop_id, debtor_id, "soa:on:2", "soa", snapshot={"closing": 100}, pdf=b"%PDF-1.4 on")
            s5 = charge_document(10, shop_id, debtor_id, "boq-section:2:secA", "boq_section", snapshot={"section": "A"}, pdf=b"%PDF-1.4 secA")
            # Duplicate retry returns existing subscription-covered receipt without creating duplicate row
            s5_dup = charge_document(10, shop_id, debtor_id, "boq-section:2:secA", "boq_section")
            db.session.commit()
            self.assertEqual(s5.id, s5_dup.id)
            for doc in (s1, s2, s3, s4, s5):
                self.assertEqual(doc.tokens, 0)
                self.assertIsNone(doc.token_transaction_id)

            # Complete BOQ section check accepts subscription-covered receipt seamlessly!
            q_obj = ProTradeBoqQuote(
                id=2,
                user_id=10,
                shop_id=shop_id,
                debtor_id=debtor_id,
                trade="boq",
                quote_number="BOQ-0002",
                client_name="Client One",
                items=[{"source_item_id": "item-1", "total": "100.00"}],
                boq_sections=[{"id": "secA", "name": "Roofing", "items": ["item-1"]}],
            )
            require_paid_sections(q_obj)  # Must NOT abort 402!

            # 6. Legacy Debtors Schedule deducts 0 tokens while subscription active
            sched_on = client.post("/mechanic/generate_debtors_schedule", data={})
            self.assertEqual(sched_on.status_code, 200)
            self.assertEqual(self._wallet_balance(10), Decimal("150.00"))

        # C) Transition Safety: Admin turns PT activation OFF on 20 Jan while user's paid period [10 Jan, 10 Feb) is STILL active!
        set_pt_monthly_billing_enabled(False, actor_email="owner@example.com", as_of_date=date(2027, 1, 20), session=db.session)
        with patch("app.program_subscriptions.billing_today", return_value=date(2027, 1, 22)):
            trans_doc = charge_document(10, shop_id, debtor_id, "boq-quote:3", "quote")
            db.session.commit()
            # STILL 0 tokens — NO double charging during paid period after deactivation!
            self.assertEqual(trans_doc.tokens, 0)
            self.assertIsNone(trans_doc.token_transaction_id)
            self.assertEqual(self._wallet_balance(10), Decimal("150.00"))

        # D) After paid period expires (12 Feb, while activation remains OFF) -> transaction model cleanly resumes
        with patch("app.program_subscriptions.billing_today", return_value=date(2027, 2, 12)):
            post_doc = charge_document(10, shop_id, debtor_id, "boq-quote:4", "quote")
            db.session.commit()
            self.assertEqual(post_doc.tokens, 10)
            self.assertIsNotNone(post_doc.token_transaction_id)
            self.assertEqual(self._wallet_balance(10), Decimal("140.00"))

    # -----------------------------------------------------------------------
    # 5. Server-Side Suspension Read-Only Guard, Wallet & Dashboard Status, Restoration
    # -----------------------------------------------------------------------
    def test_5_suspension_readonly_guard_wallet_dashboard_and_automatic_restoration(self):
        from app.extensions import db
        from app.program_subscriptions import (
            commence_pt_subscription_on_first_business,
            process_user_subscription,
            set_pt_monthly_billing_enabled,
            try_restore_subscription_after_topup,
        )
        from app.protrade_documents import charge_document

        self._apply_migration("protrade_subscription_documents_024.py", "mig_024", direction="upgrade")
        _, shop_id = self._add_business_with_shop(10, "Suspended Co", trade="carpentry")
        debtor_id = self._add_debtor(10, shop_id, "Existing Debtor")
        self._set_wallet(10, 10)  # Insufficient for 50-token Basic monthly tariff

        set_pt_monthly_billing_enabled(True, actor_email="owner@example.com", as_of_date=date(2027, 1, 1), session=db.session)
        commence_pt_subscription_on_first_business(10, as_of_date=date(2027, 1, 1), session=db.session)
        # Expire grace period -> suspended on 10 Jan 2027
        process_user_subscription(10, program_slug="mechanic", as_of_date=date(2027, 1, 10), session=db.session)

        client = self.app.test_client()
        with client.session_transaction() as sess:
            sess["_user_id"] = "10"
            sess["user_id"] = 10
            sess["email"] = "pt.ordinary@example.com"

        with patch("app.program_subscriptions.billing_today", return_value=date(2027, 1, 10)):
            # 1) Existing records, Output, and Wallet remain accessible (GET 200)
            dash_res = client.get("/mechanic/dashboard")
            self.assertEqual(dash_res.status_code, 200)
            dash_txt = " ".join(lxml_html.fromstring(dash_res.get_data(as_text=True)).text_content().split())
            self.assertIn("ProTrade Subscription Suspended (Read-Only)", dash_txt)
            self.assertIn("Shortfall: 40 tokens", dash_txt)

            out_res = client.get(f"/mechanic/output?shop_id={shop_id}")
            self.assertEqual(out_res.status_code, 200)

            wal_res = client.get("/payments/wallet/topup/mechanic")
            self.assertEqual(wal_res.status_code, 200)
            wal_doc = lxml_html.fromstring(wal_res.get_data(as_text=True))
            self.assertEqual(wal_doc.xpath("string(//*[@id='pt-wallet-subscription-status'])").strip(), "Suspended (Read-Only)")
            self.assertEqual(wal_doc.xpath("string(//*[@id='pt-wallet-monthly-tariff'])").strip(), "50 tokens")
            self.assertEqual(len(wal_doc.xpath("//*[@id='pt-wallet-shortfall-box']")), 1)

            # 2) Server-side guard blocks operational mutations (browser POST -> redirect to wallet; JSON -> 402)
            post_dash = client.post("/mechanic/dashboard", data={"name": "Blocked Client"}, follow_redirects=False)
            self.assertEqual(post_dash.status_code, 302)
            self.assertIn("/payments/wallet/topup/mechanic", post_dash.location)

            post_json = client.post(
                "/mechanic/onboarding/process",
                json={"business_name": "Blocked Shop"},
                headers={"Accept": "application/json"},
            )
            self.assertEqual(post_json.status_code, 402)
            self.assertEqual(post_json.get_json()["error"], "subscription_suspended_readonly")

            post_sched = client.post("/mechanic/generate_debtors_schedule", data={}, follow_redirects=False)
            self.assertEqual(post_sched.status_code, 302)
            self.assertIn("/payments/wallet/topup/mechanic", post_sched.location)

            # Direct charge_document call (e.g. via debtors_bp SOA) also enforces 402 read-only block
            with self.assertRaises(HTTPException) as ctx_exc:
                charge_document(10, shop_id, debtor_id, "soa:blocked:1", "soa", snapshot={"closing": 0}, pdf=b"%PDF-1.4")
            self.assertEqual(ctx_exc.exception.code, 402)

            # 3) Verified top-up restores full access automatically
            self._set_wallet(10, 80)
            rest = try_restore_subscription_after_topup(10, preferred_program_slug="mechanic", as_of_date=date(2027, 1, 10), session=db.session)
            self.assertEqual(rest["outcome"], "paid")
            self.assertEqual(self._wallet_balance(10), Decimal("30.00"))

            # Operational writes succeed immediately after restoration (with 0 separate tokens charged)
            post_ok = client.post("/mechanic/generate_debtors_schedule", data={})
            self.assertEqual(post_ok.status_code, 200)
            self.assertEqual(self._wallet_balance(10), Decimal("30.00"))


if __name__ == "__main__":
    unittest.main()
