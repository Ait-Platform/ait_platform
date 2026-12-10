"""Focused tests for ProTrade Project BOQ (Measure, Cost and Consolidate).

Covers:
1. Additive PostgreSQL migration protrade_project_boq_025 (upgrade, guarded downgrade,
   re-upgrade, pre-migration graceful fallback, composite cross-user business FK guard).
2. Almond project hierarchy (Blocks A–D, Levels 1–2, Foundation ABCDE, Retaining Walls,
   Columns, Beams, Slab) plus simple flat projects without compulsory blocks/levels.
3. Spreadsheet measurement calculations, full Decimal internal precision, direct Area/Volume
   capture vs calculated quantities, and dependent-costing delete warning.
4. Comprehensive construction activity catalogue (21 foundation activities + multi-trade
   catalogue), non-compulsory selection, and custom user-defined activities.
5. Linked measurement costing (linear, area, volume, volume_allowance, surface_sides,
   activity_dimensions for separate trenching, manual), Price List lookup, split
   material+labour rates, incomplete/unpriced flagging, and Almond automatic recalculation
   when Foundation AB length changes from 15 m to 20 m (23,400 -> 31,200).
6. Automatic 7-level consolidation without combining incompatible units or specs.
7. Selective output (5 report types x 7 scopes + block filter), Landscape/Portrait A4
   ReportLab PDFs, duplicate-email protection, and immutable issued BOQ snapshots
   enforced at both application and PostgreSQL trigger levels.
8. User & business isolation, Comprehensive subscription classification (75 tokens/month
   with no extra tier), subscription read-only suspension enforcement, and all four
   commercial activation switches remaining OFF with zero token deductions.
"""
from __future__ import annotations

import importlib.util
import os
import re
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from alembic.migration import MigrationContext
from alembic.operations import Operations
from dotenv import dotenv_values
from flask import Flask
from flask_login import LoginManager
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError, InternalError, ProgrammingError
from sqlalchemy.pool import StaticPool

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


class ProTradeProjectBoqTests(unittest.TestCase):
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
            SECRET_KEY="pt-project-boq-test-secret",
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
        self.addCleanup(self._teardown_schema)

        # Isolated pg_temp schema (matches Stage 1-6 tests; zero mutations to permanent public tables).
        db.session.execute(text("SET search_path TO pg_temp, public"))

        for clone_tbl in ("auth_subject", "user_enrollment", "debtor", "ref_country_currency"):
            db.session.execute(
                text(f'CREATE TEMP TABLE "{clone_tbl}" (LIKE public."{clone_tbl}" INCLUDING DEFAULTS)')
            )
            if clone_tbl != "ref_country_currency":
                seq = f"tmp_pboq_{clone_tbl}_id_seq"
                db.session.execute(text(f'CREATE TEMP SEQUENCE "{seq}"'))
                db.session.execute(
                    text(
                        f'''ALTER TABLE pg_temp."{clone_tbl}" '''
                        f'''ALTER COLUMN id SET DEFAULT nextval('pg_temp."{seq}"')'''
                    )
                )
                db.session.execute(text(f'ALTER TABLE pg_temp."{clone_tbl}" ADD PRIMARY KEY (id)'))
            if clone_tbl == "debtor":
                for col_ddl in (
                    "shop_id integer",
                    "bank_account_id integer",
                    "sender_profile_id integer",
                    "slug_reference varchar(50)",
                    "reference_id integer",
                    "identity_debtor_id integer",
                    "opening_balance integer DEFAULT 0",
                    "apply_interest boolean DEFAULT false",
                    "interest_rate double precision DEFAULT 0.0",
                    "is_active boolean DEFAULT true",
                ):
                    db.session.execute(
                        text(f'ALTER TABLE pg_temp."debtor" ADD COLUMN IF NOT EXISTS {col_ddl}')
                    )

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
            """CREATE TEMP TABLE mech_shops (
                id serial PRIMARY KEY,
                user_id integer NOT NULL REFERENCES "user"(id),
                trade varchar(50) NOT NULL DEFAULT 'mechanic',
                business_name varchar(150) NOT NULL,
                registration_number varchar(100),
                tax_number varchar(100),
                vat_rate double precision DEFAULT 0.0,
                vat_registered boolean DEFAULT false,
                logo_url varchar(500),
                letterhead_url varchar(500),
                use_custom_letterhead boolean DEFAULT false,
                address text,
                phone varchar(50),
                email varchar(150),
                terms text,
                terms_and_conditions text,
                bank_details text,
                onboarding_status varchar(50) DEFAULT 'active',
                shadow_spent_cents integer DEFAULT 0,
                currency varchar(10) DEFAULT 'ZAR',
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
                combined_rate numeric(14,2),
                total_rate numeric(14,2),
                quantity numeric(14,3) DEFAULT 1,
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
            """CREATE TEMP TABLE mech_catalog_parts (
                id serial PRIMARY KEY,
                user_id integer REFERENCES "user"(id),
                shop_id integer REFERENCES mech_shops(id),
                trade varchar(50) DEFAULT 'mechanic',
                part_name varchar(150) NOT NULL,
                item_code varchar(50),
                category varchar(100),
                default_price double precision DEFAULT 0.0,
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE protrade_output_email (
                id serial PRIMARY KEY,
                request_key varchar(64) NOT NULL UNIQUE,
                user_id integer NOT NULL REFERENCES "user"(id),
                shop_id integer REFERENCES mech_shops(id),
                debtor_id integer,
                selection varchar(100) NOT NULL,
                recipient varchar(150) NOT NULL,
                status varchar(20) NOT NULL DEFAULT 'attempted',
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE protrade_vat_rate (
                id serial PRIMARY KEY,
                effective_date date NOT NULL DEFAULT CURRENT_DATE,
                rate numeric(5,2) NOT NULL DEFAULT 15.00,
                user_id integer REFERENCES "user"(id),
                reason varchar(400) NOT NULL DEFAULT 'Initial',
                created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE protrade_document (
                id serial PRIMARY KEY,
                user_id integer NOT NULL REFERENCES "user"(id),
                shop_id integer REFERENCES mech_shops(id),
                debtor_id integer REFERENCES debtor(id),
                document_key varchar(120) NOT NULL,
                kind varchar(12) NOT NULL,
                token_transaction_id integer UNIQUE REFERENCES ait_token_transaction(id),
                tokens integer NOT NULL DEFAULT 10,
                snapshot json,
                pdf bytea,
                created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT uq_protrade_document_key UNIQUE (user_id, document_key),
                CONSTRAINT ck_protrade_document_charge CHECK (tokens > 0 AND kind IN ('quote','invoice','soa','boq_section'))
            )""",
        ):
            db.session.execute(text(ddl))

        db.session.execute(
            text(
                """
                INSERT INTO auth_subject (slug, name, is_active) VALUES
                    ('billing', 'Property Management', 1),
                    ('mechanic', 'ProTrade', 1);
                INSERT INTO pg_temp.ref_country_currency
                    SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA', 'GB');
                INSERT INTO "user" (id, email, name, password_hash, is_active) VALUES
                    (10, 'almond.builder@example.com', 'Almond Builder', 'h', 1),
                    (30, 'other.builder@example.com', 'Other Builder', 'h', 1);
                SELECT setval(pg_get_serial_sequence('pg_temp."user"', 'id'), 100);
                INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency)
                    SELECT u.id, s.id, 'active', 'ZA', 'ZAR'
                      FROM "user" u CROSS JOIN auth_subject s WHERE s.slug = 'mechanic';
                INSERT INTO ait_token_wallet (user_id, balance) VALUES (10, 100.00), (30, 100.00);
                """
            )
        )
        from app.program_pricing import ensure_programme_tier_tariffs
        ensure_programme_tier_tariffs("billing", session=db.session)
        ensure_programme_tier_tariffs("mechanic", session=db.session)
        db.session.commit()

        # Apply prerequisite migrations 023 and 024
        self._apply_migration("protrade_business_identity_023.py", "mig_023", "upgrade")
        self._apply_migration("protrade_subscription_documents_024.py", "mig_024", "upgrade")

        # Seed User 10 shop + business + Price List entries, and User 30 shop + business
        self.biz10_id = self._seed_shop_and_business(10, "Almond Construction", "carpentry")
        self.shop10_id = db.session.execute(
            text("SELECT id FROM mech_shops WHERE user_id = 10 ORDER BY id ASC LIMIT 1")
        ).scalar_one()
        self.biz30_id = self._seed_shop_and_business(30, "Other Builders", "carpentry")
        self.shop30_id = db.session.execute(
            text("SELECT id FROM mech_shops WHERE user_id = 30 ORDER BY id ASC LIMIT 1")
        ).scalar_one()

        db.session.execute(
            text(
                """
                INSERT INTO protrade_boq_items (user_id, shop_id, trade, code, description, unit, material_rate, labour_rate, combined_rate, total_rate)
                VALUES
                    (10, :sid, 'carpentry', 'CON-25', 'Ready-Mix Concrete 25MPa', 'm³', 2200.00, 600.00, 2800.00, 2800.00),
                    (10, :sid, 'carpentry', 'STL-Y12', 'High-Tensile Steel Y12', 'kg', 16.00, 0.00, 16.00, 16.00),
                    (10, :sid, 'carpentry', 'FRM-STD', 'Foundation Formwork', 'm²', 600.00, 400.00, 1000.00, 1000.00)
                """
            ),
            {"sid": self.shop10_id},
        )
        db.session.commit()
        self.client = self.app.test_client()

    def _teardown_schema(self):
        from app.extensions import db
        try:
            db.session.rollback()
        except Exception:
            pass
        try:
            db.engine.dispose()
        except Exception:
            pass
        self.ctx.pop()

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

    def _seed_shop_and_business(self, user_id: int, name: str, trade: str = "carpentry") -> int:
        from app.extensions import db
        from app.program_mechanic.pt_pricing import create_or_link_shop_business
        sid = db.session.execute(
            text(
                """
                INSERT INTO mech_shops (user_id, trade, business_name, onboarding_status, currency)
                VALUES (:uid, :trade, :name, 'active', 'ZAR')
                RETURNING id
                """
            ),
            {"uid": user_id, "trade": trade, "name": name},
        ).scalar_one()
        bid = create_or_link_shop_business(user_id=user_id, shop_id=int(sid), business_name=name, session=db.session)
        db.session.commit()
        return int(bid)

    def _login(self, user_id: int):
        from flask import g
        g.pop("_login_user", None)
        with self.client.session_transaction() as sess:
            sess["_user_id"] = str(user_id)
            sess["_fresh"] = True

    def _cost_items_by_activity_code(self, component_id: int) -> dict[str, int]:
        from app.extensions import db
        rows = db.session.execute(
            text(
                """
                SELECT ci.id AS cost_item_id, a.activity_code
                  FROM protrade_project_cost_item ci
                  JOIN protrade_project_activity a ON a.id = ci.activity_id
                 WHERE ci.component_id = :cid
                """
            ),
            {"cid": component_id},
        ).mappings().all()
        return {str(r["activity_code"]): int(r["cost_item_id"]) for r in rows}

    def _save_cost_items(self, project_id: int, component_id: int, updates: list[dict]):
        payload: dict[str, object] = {
            "component_id": str(component_id),
            "cost_item_id[]": [str(u["id"]) for u in updates],
        }
        for u in updates:
            p = f"item_{u['id']}_"
            for field in (
                "measurement_id", "description", "unit", "quantity_mode",
                "allowance_factor", "sides_count", "extra_length_m", "extra_width_m",
                "extra_height_m", "manual_quantity", "rate_mode", "combined_rate",
                "material_rate", "labour_rate", "price_list_source", "material_spec",
            ):
                if field in u and u[field] is not None:
                    payload[p + field] = str(u[field])
        resp = self.client.post(f"/mechanic/project-boq/{project_id}/costing/save", data=payload)
        self.assertEqual(resp.status_code, 302)

    def _create_almond_with_foundation_ab(self, *, ab_length: str = "15") -> dict:
        """Create Almond -> Block A -> Level 1 -> Foundation (ABCDE) with row AB."""
        from app.extensions import db
        self._login(10)
        resp = self.client.post(
            "/mechanic/project-boq/projects/create",
            data={
                "name": "Almond",
                "project_code": "ALM-001",
                "location": "Pretoria East",
                "business_id": str(self.biz10_id),
                "shop_id": str(self.shop10_id),
                "currency_code": "ZAR",
            },
            follow_redirects=False,
        )
        self.assertEqual(resp.status_code, 302)
        pid = db.session.execute(
            text("SELECT id FROM protrade_project_boq WHERE user_id = 10 AND name = 'Almond' ORDER BY id DESC LIMIT 1")
        ).scalar_one()

        # Blocks A, B, C, D
        block_ids = {}
        for blk_name in ("Block A", "Block B", "Block C", "Block D"):
            r = self.client.post(
                f"/mechanic/project-boq/{pid}/nodes/add",
                data={"node_type": "block", "name": blk_name},
            )
            self.assertEqual(r.status_code, 302)
            block_ids[blk_name] = db.session.execute(
                text(
                    "SELECT id FROM protrade_project_node WHERE project_id = :pid AND node_type = 'block' AND name = :n"
                ),
                {"pid": pid, "n": blk_name},
            ).scalar_one()

        # Block A -> Level 1, Level 2
        level_ids = {}
        for lvl_name in ("Level 1", "Level 2"):
            self.client.post(
                f"/mechanic/project-boq/{pid}/nodes/add",
                data={"node_type": "level", "parent_id": str(block_ids["Block A"]), "name": lvl_name},
            )
            level_ids[lvl_name] = db.session.execute(
                text(
                    "SELECT id FROM protrade_project_node WHERE project_id = :pid AND node_type = 'level' AND name = :n"
                ),
                {"pid": pid, "n": lvl_name},
            ).scalar_one()

        # Level 1 -> Foundation (ABCDE), Retaining Walls, Columns, Beams, Slab
        comp_ids = {}
        for cname, ccat, shape in (
            ("Foundation", "foundation", "ABCDE"),
            ("Retaining Walls", "retaining_wall", ""),
            ("Columns", "column", ""),
            ("Beams", "beam", ""),
            ("Slab", "slab", ""),
        ):
            self.client.post(
                f"/mechanic/project-boq/{pid}/nodes/add",
                data={
                    "node_type": "component",
                    "parent_id": str(level_ids["Level 1"]),
                    "name": cname,
                    "component_category": ccat,
                    "shape_reference": shape,
                },
            )
            comp_ids[cname] = db.session.execute(
                text(
                    "SELECT id FROM protrade_project_node WHERE project_id = :pid AND node_type = 'component' AND name = :n"
                ),
                {"pid": pid, "n": cname},
            ).scalar_one()

        # Capture Foundation row AB (L=ab_length, W=1, H=0.30)
        self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/save",
            data={
                "component_id": str(comp_ids["Foundation"]),
                "row_id[]": [""],
                "reference[]": ["AB"],
                "quantity[]": ["1"],
                "length_m[]": [ab_length],
                "width_m[]": ["1"],
                "height_depth_m[]": ["0.30"],
                "direct_area_m2[]": [""],
                "direct_volume_m3[]": [""],
            },
        )
        ab_id = db.session.execute(
            text("SELECT id FROM protrade_project_measurement WHERE component_id = :cid AND reference = 'AB'"),
            {"cid": comp_ids["Foundation"]},
        ).scalar_one()

        return {
            "project_id": int(pid),
            "block_ids": {k: int(v) for k, v in block_ids.items()},
            "level_ids": {k: int(v) for k, v in level_ids.items()},
            "comp_ids": {k: int(v) for k, v in comp_ids.items()},
            "ab_id": int(ab_id),
        }

    # ------------------------------------------------------------------
    # 1. Migration 025: pre-migration safety, upgrade, guarded downgrade, re-upgrade
    # ------------------------------------------------------------------

    def test_01_migration_025_upgrade_guarded_downgrade_and_reupgrade(self):
        from app.extensions import db
        from app.program_mechanic.project_boq import (
            active_project_boq_business_and_shop_ids,
            issue_project_boq_snapshot,
            project_boq_schema_ready,
        )

        # Pre-migration: graceful fallback, zero crashes
        self.assertFalse(project_boq_schema_ready(session=db.session))
        self.assertEqual(active_project_boq_business_and_shop_ids(10, session=db.session), (set(), set()))
        self._login(10)
        pre_resp = self.client.get("/mechanic/project-boq")
        self.assertEqual(pre_resp.status_code, 200)
        self.assertIn(b"protrade_project_boq_025", pre_resp.data)

        # Upgrade 025
        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")
        self.assertTrue(project_boq_schema_ready(session=db.session))

        # Database-level cross-user business FK prevention
        with self.assertRaises(IntegrityError):
            db.session.execute(
                text(
                    """
                    INSERT INTO protrade_project_boq (user_id, business_id, name, currency_code)
                    VALUES (10, :foreign_biz, 'Cross User Attempt', 'ZAR')
                    """
                ),
                {"foreign_biz": self.biz30_id},
            )
            db.session.commit()
        db.session.rollback()

        # Guarded downgrade succeeds when 0 issued snapshots exist
        self._apply_migration("protrade_project_boq_025.py", "mig_025_down", "downgrade")
        self.assertFalse(project_boq_schema_ready(session=db.session))

        # Re-upgrade succeeds cleanly
        self._apply_migration("protrade_project_boq_025.py", "mig_025_reup", "upgrade")
        self.assertTrue(project_boq_schema_ready(session=db.session))

        # Create a project + issue a snapshot -> downgrade MUST be refused
        ids = self._create_almond_with_foundation_ab()
        issue_project_boq_snapshot(
            ids["project_id"],
            10,
            report_type="cost_summary",
            scope_type="project",
            issued_by_name="Almond Builder",
            session=db.session,
        )
        db.session.commit()
        with self.assertRaises(RuntimeError) as ctx:
            self._apply_migration("protrade_project_boq_025.py", "mig_025_refuse", "downgrade")
        self.assertIn("immutable issued BOQ snapshot", str(ctx.exception))
        db.session.rollback()
        self.assertTrue(project_boq_schema_ready(session=db.session))

    # ------------------------------------------------------------------
    # 2. Almond hierarchy, renaming, simple flat project, and navigation
    # ------------------------------------------------------------------

    def test_02_almond_hierarchy_flat_project_and_navigation(self):
        from app.extensions import db
        from app.program_mechanic.project_boq import compute_project_state

        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")
        ids = self._create_almond_with_foundation_ab()
        pid = ids["project_id"]

        # Rename Level 2 -> First Floor
        r = self.client.post(
            f"/mechanic/project-boq/{pid}/nodes/{ids['level_ids']['Level 2']}/update",
            data={"name": "First Floor", "shape_reference": "L2-A"},
        )
        self.assertEqual(r.status_code, 302)

        state = compute_project_state(pid, 10, session=db.session)
        self.assertEqual(state["project"]["name"], "Almond")
        self.assertEqual(len(state["blocks"]), 4)
        self.assertEqual(len(state["components"]), 5)
        level_names = [lv["name"] for lv in state["levels"]]
        self.assertIn("Level 1", level_names)
        self.assertIn("First Floor", level_names)
        fnd = state["nodes_by_id"][ids["comp_ids"]["Foundation"]]
        self.assertEqual(fnd["shape_reference"], "ABCDE")
        self.assertIn("Almond", fnd["breadcrumb"])
        self.assertIn("Block A", fnd["breadcrumb"])
        self.assertIn("Level 1", fnd["breadcrumb"])
        self.assertIn("Foundation", fnd["breadcrumb"])

        # Dashboard renders single unified BOQ entry bar (no separate Standard BOQ vs Project BOQ split)
        dash_resp = self.client.get(f"/mechanic/dashboard?shop_id={self.shop10_id}")
        self.assertEqual(dash_resp.status_code, 200)
        self.assertIn(b"Bill of Quantities (BOQ)", dash_resp.data)
        self.assertIn(b'id="boq-open-btn"', dash_resp.data)
        self.assertIn(b"/mechanic/project-boq", dash_resp.data)
        self.assertNotIn(b'id="boq-enter-standard"', dash_resp.data)
        self.assertNotIn(b'id="boq-enter-project"', dash_resp.data)

        # Active Project Hub renders clear heading + 6 two-row workspace tabs WITHOUT redundant mode switcher
        hub_clean = self.client.get(f"/mechanic/project-boq?project_id={pid}")
        self.assertEqual(hub_clean.status_code, 200)
        for label in (b"BOQ \xe2\x80\x94 Almond", b"Project Information", b"Project Structure", b"Measurements", b"Activities", b"Costing", b"Output"):
            self.assertIn(label, hub_clean.data)
        self.assertNotIn(b"protrade-boq-mode-switcher", hub_clean.data)
        self.assertIn(b"Measure, cost and consolidate", hub_clean.data)

        # Simple flat project (no blocks or levels required)
        self.client.post(
            "/mechanic/project-boq/projects/create",
            data={"name": "Garden Retaining Wall", "business_id": str(self.biz10_id), "currency_code": "ZAR"},
        )
        flat_pid = db.session.execute(
            text("SELECT id FROM protrade_project_boq WHERE user_id = 10 AND name = 'Garden Retaining Wall'")
        ).scalar_one()
        self.client.post(
            f"/mechanic/project-boq/{flat_pid}/nodes/add",
            data={"node_type": "component", "parent_id": "", "name": "Boundary Wall", "component_category": "retaining_wall"},
        )
        flat_cid = db.session.execute(
            text("SELECT id FROM protrade_project_node WHERE project_id = :pid AND node_type = 'component'"),
            {"pid": flat_pid},
        ).scalar_one()
        self.client.post(
            f"/mechanic/project-boq/{flat_pid}/measurements/save",
            data={
                "component_id": str(flat_cid),
                "row_id[]": [""],
                "reference[]": ["Wall 1"],
                "quantity[]": ["1"],
                "length_m[]": ["12"],
                "width_m[]": ["0.30"],
                "height_depth_m[]": ["1.80"],
                "direct_area_m2[]": [""],
                "direct_volume_m3[]": [""],
            },
        )
        flat_state = compute_project_state(int(flat_pid), 10, session=db.session)
        self.assertEqual(len(flat_state["blocks"]), 0)
        self.assertEqual(len(flat_state["levels"]), 0)
        self.assertEqual(len(flat_state["components"]), 1)
        self.assertEqual(flat_state["components"][0]["summary"]["total_volume_m3"], Decimal("6.480000"))

    # ------------------------------------------------------------------
    # 3. Measurements spreadsheet (Section 4), Direct Area/Volume, Delete warning
    # ------------------------------------------------------------------

    def test_03_measurements_spreadsheet_direct_capture_and_delete_warning(self):
        from app.extensions import db
        from app.program_mechanic.project_boq import compute_project_state

        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")
        ids = self._create_almond_with_foundation_ab(ab_length="10")
        pid = ids["project_id"]
        fnd_id = ids["comp_ids"]["Foundation"]

        # Save all 5 Almond Foundation rows (AB=10, BC=8, CD=6, DE=5, EA=7; W=1, H=0.30)
        # plus an irregular shape with direct Area=14.25 and direct Volume=4.275
        resp = self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/save",
            data={
                "component_id": str(fnd_id),
                "row_id[]": [str(ids["ab_id"]), "", "", "", "", ""],
                "reference[]": ["AB", "BC", "CD", "DE", "EA", "Irregular Pad"],
                "quantity[]": ["1", "1", "1", "1", "1", "1"],
                "length_m[]": ["10", "8", "6", "5", "7", ""],
                "width_m[]": ["1", "1", "1", "1", "1", ""],
                "height_depth_m[]": ["0.30", "0.30", "0.30", "0.30", "0.30", ""],
                "direct_area_m2[]": ["", "", "", "", "", "14.25"],
                "direct_volume_m3[]": ["", "", "", "", "", "4.275"],
            },
        )
        self.assertEqual(resp.status_code, 302)

        state = compute_project_state(pid, 10, session=db.session)
        rows_by_ref = {r["reference"]: r for r in state["measurements_by_component"][fnd_id]}
        self.assertEqual(rows_by_ref["AB"]["area_m2"], Decimal("10.000000"))
        self.assertEqual(rows_by_ref["AB"]["volume_m3"], Decimal("3.000000"))
        self.assertEqual(rows_by_ref["AB"]["area_source"], "calculated")
        self.assertEqual(rows_by_ref["AB"]["volume_source"], "calculated")

        # Sum of first 5 rectangular rows: Area = 36.00, Volume = 10.80
        rect_area = sum(rows_by_ref[k]["area_m2"] for k in ("AB", "BC", "CD", "DE", "EA"))
        rect_vol = sum(rows_by_ref[k]["volume_m3"] for k in ("AB", "BC", "CD", "DE", "EA"))
        self.assertEqual(rect_area, Decimal("36.000000"))
        self.assertEqual(rect_vol, Decimal("10.800000"))

        # Direct capture preserves full internal precision & distinct source flag
        irr = rows_by_ref["Irregular Pad"]
        self.assertEqual(irr["area_m2"], Decimal("14.250000"))
        self.assertEqual(irr["volume_m3"], Decimal("4.275000"))
        self.assertEqual(irr["area_source"], "direct")
        self.assertEqual(irr["volume_source"], "direct")

        # Measurements UI renders Direct badge distinctly & combined Area = 50.25
        m_page = self.client.get(f"/mechanic/project-boq?project_id={pid}&tab=measurements&component_id={fnd_id}")
        self.assertEqual(m_page.status_code, 200)
        self.assertIn(b"Direct", m_page.data)
        self.assertIn(b"50.25", m_page.data)

        # Link a costing item to AB, then test delete warning vs confirmed delete
        self.client.post(
            f"/mechanic/project-boq/{pid}/activities/add",
            data={"component_id": str(fnd_id), "activity_code[]": ["FND-011"]},
        )
        ci_map = self._cost_items_by_activity_code(fnd_id)
        self._save_cost_items(
            pid,
            fnd_id,
            [
                {
                    "id": ci_map["FND-011"],
                    "measurement_id": ids["ab_id"],
                    "description": "Foundation concrete",
                    "unit": "m³",
                    "quantity_mode": "volume",
                    "rate_mode": "combined",
                    "combined_rate": "2800",
                    "material_spec": "Concrete 25MPa",
                }
            ],
        )

        # Delete without confirmation -> refused, AB still exists
        del_warn = self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/{ids['ab_id']}/delete",
            data={"component_id": str(fnd_id)},
            follow_redirects=True,
        )
        self.assertIn(b"linked to", del_warn.data)
        still_there = db.session.execute(
            text("SELECT COUNT(*) FROM protrade_project_measurement WHERE id = :mid"),
            {"mid": ids["ab_id"]},
        ).scalar_one()
        self.assertEqual(still_there, 1)

        # Confirmed delete -> removes AB cleanly
        self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/{ids['ab_id']}/delete",
            data={"component_id": str(fnd_id), "confirm_delete": "yes"},
        )
        after_del = db.session.execute(
            text("SELECT COUNT(*) FROM protrade_project_measurement WHERE id = :mid"),
            {"mid": ids["ab_id"]},
        ).scalar_one()
        self.assertEqual(after_del, 0)

    # ------------------------------------------------------------------
    # 4. Activity catalogue (21 foundation items + multi-trade + custom)
    # ------------------------------------------------------------------

    def test_04_activities_catalogue_suggestions_and_custom_activities(self):
        from app.extensions import db
        from app.program_mechanic.project_boq import compute_project_state
        from app.program_mechanic.project_boq_catalog import (
            full_activity_catalogue_grouped,
            suggested_activities_for_component,
        )

        # Verify all 21 foundation activities are suggested
        fnd_suggestions = suggested_activities_for_component("Foundation", "foundation")
        fnd_names = {item["name"] for item in fnd_suggestions}
        required_21 = {
            "Site clearing",
            "Setting out",
            "Manual trench excavation",
            "Mechanical trench excavation",
            "Machine hire",
            "Removal of excavated material",
            "Soil compaction",
            "Imported filling",
            "Soil treatment",
            "Blinding concrete",
            "Foundation concrete",
            "Reinforcement steel",
            "Binding wire",
            "Formwork",
            "Concrete pumping",
            "Waterproofing",
            "Drainage",
            "Backfilling",
            "Labour",
            "Transport",
            "Testing and inspection",
        }
        self.assertTrue(required_21.issubset(fnd_names), f"Missing foundation activities: {required_21 - fnd_names}")

        # Verify multi-trade catalogue covers all major component groups
        grouped = {g["category"]: g for g in full_activity_catalogue_grouped()}
        for expected_cat in ("foundation", "retaining_wall", "column", "beam", "slab", "masonry", "roofing", "finishes", "plumbing", "electrical"):
            self.assertIn(expected_cat, grouped)
            self.assertGreater(len(grouped[expected_cat]["items"]), 0)

        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")
        ids = self._create_almond_with_foundation_ab()
        pid = ids["project_id"]
        fnd_id = ids["comp_ids"]["Foundation"]

        # Select 3 catalogue activities + 1 custom activity (non-compulsory)
        self.client.post(
            f"/mechanic/project-boq/{pid}/activities/add",
            data={
                "component_id": str(fnd_id),
                "activity_code[]": ["FND-011", "FND-012", "FND-014"],
                "custom_activity_name": "Geotechnical Soil Testing",
                "custom_activity_unit": "Each",
                "custom_quantity_mode": "manual",
            },
        )
        state = compute_project_state(pid, 10, session=db.session)
        acts = state["activities_by_component"][fnd_id]
        self.assertEqual(len(acts), 4)
        self.assertTrue(any(a["is_custom"] and a["activity_name"] == "Geotechnical Soil Testing" for a in acts))
        # Only selected activities exist — unselected 18 foundation activities are NOT forced into costing
        self.assertEqual(
            {a["activity_name"] for a in acts},
            {"Foundation concrete", "Reinforcement steel", "Formwork", "Geotechnical Soil Testing"},
        )

    # ------------------------------------------------------------------
    # 5. Almond Costing, Automatic Recalculation (15 m -> 20 m), Price List & Non-Combining
    # ------------------------------------------------------------------

    def test_05_almond_costing_automatic_recalculation_and_consolidation(self):
        from app.extensions import db
        from app.program_mechanic.project_boq import compute_project_state, load_shop_price_list_options

        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")
        ids = self._create_almond_with_foundation_ab(ab_length="15")
        pid = ids["project_id"]
        fnd_id = ids["comp_ids"]["Foundation"]
        ab_id = ids["ab_id"]

        # Price List lookup reuses existing unified Price List (protrade_boq_items)
        pl_options = load_shop_price_list_options(10, self.shop10_id, session=db.session)
        self.assertEqual(len(pl_options), 3)
        self.assertTrue(any(o["code"] == "CON-25" and o["combined_rate"] == "2800.00" for o in pl_options))

        # Select activities: Concrete, Steel, Formwork, Machine Hire, Trenching, Compaction (unpriced)
        self.client.post(
            f"/mechanic/project-boq/{pid}/activities/add",
            data={
                "component_id": str(fnd_id),
                "activity_code[]": ["FND-011", "FND-012", "FND-014", "FND-005", "FND-003", "FND-007"],
            },
        )
        ci = self._cost_items_by_activity_code(fnd_id)

        # Save costing items on Foundation AB:
        # 1. Concrete: volume (4.50 m³) @ 2,800 -> 12,600.00 (25MPa)
        # 2. Steel: volume_allowance (4.50 * 25 = 112.50 kg) @ 16 -> 1,800.00
        # 3. Formwork: surface_sides (15 * 0.30 * 2 * 1 = 9.00 m²) @ split 600 mat + 400 lab = 1,000 -> 9,000.00
        # 4. Machine Hire: manual (8 hrs) @ 500 -> 4,000.00
        # 5. Trenching: activity_dimensions (L=15 * extra_w=1.20 * extra_h=0.80 = 14.40 m³) @ 250 -> 3,600.00
        # 6. Compaction: area (15 m²) with NO rate -> incomplete/unpriced!
        self._save_cost_items(
            pid,
            fnd_id,
            [
                {
                    "id": ci["FND-011"],
                    "measurement_id": ab_id,
                    "description": "Foundation concrete",
                    "unit": "m³",
                    "quantity_mode": "volume",
                    "rate_mode": "combined",
                    "combined_rate": "2800",
                    "material_spec": "Concrete 25MPa",
                },
                {
                    "id": ci["FND-012"],
                    "measurement_id": ab_id,
                    "description": "Reinforcement steel",
                    "unit": "kg",
                    "quantity_mode": "volume_allowance",
                    "allowance_factor": "25",
                    "rate_mode": "combined",
                    "combined_rate": "16",
                    "material_spec": "Steel Y12",
                },
                {
                    "id": ci["FND-014"],
                    "measurement_id": ab_id,
                    "description": "Formwork",
                    "unit": "m²",
                    "quantity_mode": "surface_sides",
                    "sides_count": "2",
                    "rate_mode": "split",
                    "material_rate": "600",
                    "labour_rate": "400",
                    "material_spec": "Formwork Timber",
                },
                {
                    "id": ci["FND-005"],
                    "measurement_id": "",
                    "description": "Machine hire",
                    "unit": "Hours",
                    "quantity_mode": "manual",
                    "manual_quantity": "8",
                    "rate_mode": "combined",
                    "combined_rate": "500",
                },
                {
                    "id": ci["FND-003"],
                    "measurement_id": ab_id,
                    "description": "Manual trench excavation",
                    "unit": "m³",
                    "quantity_mode": "activity_dimensions",
                    "extra_width_m": "1.20",
                    "extra_height_m": "0.80",
                    "rate_mode": "combined",
                    "combined_rate": "250",
                    "material_spec": "Trench Soil",
                },
                {
                    "id": ci["FND-007"],
                    "measurement_id": ab_id,
                    "description": "Soil compaction",
                    "unit": "m²",
                    "quantity_mode": "area",
                    "rate_mode": "combined",
                    "combined_rate": "",
                },
            ],
        )

        # Also add a 30MPa Concrete row on Columns to verify incompatible specs are NEVER combined!
        col_id = ids["comp_ids"]["Columns"]
        self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/save",
            data={
                "component_id": str(col_id),
                "row_id[]": [""],
                "reference[]": ["C1"],
                "quantity[]": ["4"],
                "length_m[]": ["0.30"],
                "width_m[]": ["0.30"],
                "height_depth_m[]": ["3.00"],
                "direct_area_m2[]": [""],
                "direct_volume_m3[]": [""],
            },
        )
        c1_id = db.session.execute(
            text("SELECT id FROM protrade_project_measurement WHERE component_id = :cid AND reference = 'C1'"),
            {"cid": col_id},
        ).scalar_one()
        self.client.post(
            f"/mechanic/project-boq/{pid}/activities/add",
            data={"component_id": str(col_id), "activity_code[]": ["COL-001"]},
        )
        col_ci = self._cost_items_by_activity_code(col_id)
        self._save_cost_items(
            pid,
            col_id,
            [
                {
                    "id": col_ci["COL-001"],
                    "measurement_id": c1_id,
                    "description": "Column concrete 30MPa",
                    "unit": "m³",
                    "quantity_mode": "volume",
                    "rate_mode": "combined",
                    "combined_rate": "3100",
                    "material_spec": "Concrete 30MPa",
                }
            ],
        )

        # Verify ORIGINAL (AB Length = 15 m) exact calculations
        before = compute_project_state(pid, 10, session=db.session)
        fnd_meas_before = before["measurements_by_component"][fnd_id]
        items_before = {item["description"]: item for item in before["cost_items_by_component"][fnd_id]}
        fnd_sum_before = before["summaries"]["component_by_id"][fnd_id]

        self.assertEqual(fnd_meas_before[0]["area_m2"], Decimal("15.000000"))
        self.assertEqual(fnd_meas_before[0]["volume_m3"], Decimal("4.500000"))
        self.assertEqual(items_before["Foundation concrete"]["amount_2dp"], Decimal("12600.00"))
        self.assertEqual(items_before["Reinforcement steel"]["computed_qty"], Decimal("112.500000"))
        self.assertEqual(items_before["Reinforcement steel"]["amount_2dp"], Decimal("1800.00"))
        self.assertEqual(items_before["Formwork"]["computed_qty"], Decimal("9.000000"))
        self.assertEqual(items_before["Formwork"]["effective_rate"], Decimal("1000.00"))
        self.assertEqual(items_before["Formwork"]["amount_2dp"], Decimal("9000.00"))
        # Core Section 7 AB total = 12,600 + 1,800 + 9,000 = 23,400.00
        core_before = (
            items_before["Foundation concrete"]["amount_2dp"]
            + items_before["Reinforcement steel"]["amount_2dp"]
            + items_before["Formwork"]["amount_2dp"]
        )
        self.assertEqual(core_before, Decimal("23400.00"))

        # Trenching uses its own dimensions (15 * 1.2 * 0.8 = 14.40 m³ != 4.50 m³ concrete)
        self.assertEqual(items_before["Manual trench excavation"]["computed_qty"], Decimal("14.400000"))
        self.assertEqual(items_before["Manual trench excavation"]["amount_2dp"], Decimal("3600.00"))
        # Manual Machine Hire = 8 * 500 = 4,000.00
        self.assertEqual(items_before["Machine hire"]["computed_qty"], Decimal("8.000000"))
        self.assertEqual(items_before["Machine hire"]["amount_2dp"], Decimal("4000.00"))
        # Incomplete item flagged explicitly (not silently treated as completed 0)
        self.assertTrue(items_before["Soil compaction"]["is_incomplete"])
        self.assertEqual(fnd_sum_before["incomplete_count"], 1)
        self.assertEqual(fnd_sum_before["total_cost_2dp"], Decimal("31000.00"))

        # Verify incompatible material specs (25MPa vs 30MPa) are NEVER merged into one row
        mat_specs = {(m["material_spec"], m["unit"]): m for m in before["summaries"]["materials"]}
        self.assertIn(("Concrete 25MPa", "m³"), mat_specs)
        self.assertIn(("Concrete 30MPa", "m³"), mat_specs)
        self.assertEqual(mat_specs[("Concrete 25MPa", "m³")]["total_quantity"], Decimal("4.500000"))
        self.assertEqual(mat_specs[("Concrete 30MPa", "m³")]["total_quantity"], Decimal("1.080000"))

        # =====================================================================
        # REVISE ALMOND -> BLOCK A -> LEVEL 1 -> FOUNDATION -> AB: 15 m -> 20 m
        # =====================================================================
        self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/save",
            data={
                "component_id": str(fnd_id),
                "row_id[]": [str(ab_id)],
                "reference[]": ["AB"],
                "quantity[]": ["1"],
                "length_m[]": ["20"],
                "width_m[]": ["1"],
                "height_depth_m[]": ["0.30"],
                "direct_area_m2[]": [""],
                "direct_volume_m3[]": [""],
            },
        )

        after = compute_project_state(pid, 10, session=db.session)
        fnd_meas_after = after["measurements_by_component"][fnd_id]
        items_after = {item["description"]: item for item in after["cost_items_by_component"][fnd_id]}
        fnd_sum_after = after["summaries"]["component_by_id"][fnd_id]

        self.assertEqual(fnd_meas_after[0]["area_m2"], Decimal("20.000000"))
        self.assertEqual(fnd_meas_after[0]["volume_m3"], Decimal("6.000000"))
        self.assertEqual(items_after["Foundation concrete"]["amount_2dp"], Decimal("16800.00"))
        self.assertEqual(items_after["Reinforcement steel"]["computed_qty"], Decimal("150.000000"))
        self.assertEqual(items_after["Reinforcement steel"]["amount_2dp"], Decimal("2400.00"))
        self.assertEqual(items_after["Formwork"]["computed_qty"], Decimal("12.000000"))
        self.assertEqual(items_after["Formwork"]["amount_2dp"], Decimal("12000.00"))
        # Revised Section 7 AB core total = 16,800 + 2,400 + 12,000 = 31,200.00!
        core_after = (
            items_after["Foundation concrete"]["amount_2dp"]
            + items_after["Reinforcement steel"]["amount_2dp"]
            + items_after["Formwork"]["amount_2dp"]
        )
        self.assertEqual(core_after, Decimal("31200.00"))

        # Trenching updated automatically (20 * 1.2 * 0.8 = 19.20 m³ * 250 = 4,800.00)
        self.assertEqual(items_after["Manual trench excavation"]["computed_qty"], Decimal("19.200000"))
        self.assertEqual(items_after["Manual trench excavation"]["amount_2dp"], Decimal("4800.00"))
        # Manual Machine Hire UNCHANGED!
        self.assertEqual(items_after["Machine hire"]["computed_qty"], Decimal("8.000000"))
        self.assertEqual(items_after["Machine hire"]["amount_2dp"], Decimal("4000.00"))

        # Consolidated hierarchy totals all updated automatically:
        # Foundation = 31,200 + 4,800 + 4,000 = 40,000.00
        # Columns = 1.08 * 3,100 = 3,348.00
        # Level 1 = Block A = Almond Project Total = 43,348.00
        self.assertEqual(fnd_sum_after["total_cost_2dp"], Decimal("40000.00"))
        self.assertEqual(after["summaries"]["level_by_id"][ids["level_ids"]["Level 1"]]["total_cost_2dp"], Decimal("43348.00"))
        self.assertEqual(after["summaries"]["block_by_id"][ids["block_ids"]["Block A"]]["total_cost_2dp"], Decimal("43348.00"))
        self.assertEqual(after["summaries"]["project_total_cost_2dp"], Decimal("43348.00"))

        # Consolidated Material Summary updated automatically for 25MPa Concrete (6.00 m³) while 30MPa stayed 1.08 m³
        mat_after = {(m["material_spec"], m["unit"]): m for m in after["summaries"]["materials"]}
        self.assertEqual(mat_after[("Concrete 25MPa", "m³")]["total_quantity"], Decimal("6.000000"))
        self.assertEqual(mat_after[("Concrete 25MPa", "m³")]["total_cost_2dp"], Decimal("16800.00"))
        self.assertEqual(mat_after[("Concrete 30MPa", "m³")]["total_quantity"], Decimal("1.080000"))

        # Summary page renders Almond Project Cost Summary cleanly
        sum_resp = self.client.get(f"/mechanic/project-boq?project_id={pid}&tab=summary")
        self.assertEqual(sum_resp.status_code, 200)
        self.assertIn(b"Almond", sum_resp.data)
        self.assertIn(b"43,348.00", sum_resp.data)

    # ------------------------------------------------------------------
    # 6. Selective Output, Landscape/Portrait PDF, Email Protection & Immutable Issued Snapshots
    # ------------------------------------------------------------------

    def test_06_selective_output_pdf_email_and_immutable_issued_snapshots(self):
        from app.extensions import db
        from app.program_mechanic.project_boq import build_selective_report, compute_project_state

        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")
        ids = self._create_almond_with_foundation_ab(ab_length="20")
        pid = ids["project_id"]
        fnd_id = ids["comp_ids"]["Foundation"]
        ab_id = ids["ab_id"]

        self.client.post(
            f"/mechanic/project-boq/{pid}/activities/add",
            data={"component_id": str(fnd_id), "activity_code[]": ["FND-011", "FND-012"]},
        )
        ci = self._cost_items_by_activity_code(fnd_id)
        self._save_cost_items(
            pid,
            fnd_id,
            [
                {
                    "id": ci["FND-011"],
                    "measurement_id": ab_id,
                    "description": "Foundation concrete",
                    "unit": "m³",
                    "quantity_mode": "volume",
                    "rate_mode": "combined",
                    "combined_rate": "2800",
                    "material_spec": "Concrete 25MPa",
                },
                {
                    "id": ci["FND-012"],
                    "measurement_id": ab_id,
                    "description": "Reinforcement steel",
                    "unit": "kg",
                    "quantity_mode": "volume_allowance",
                    "allowance_factor": "25",
                    "rate_mode": "combined",
                    "combined_rate": "16",
                    "material_spec": "Steel Y12",
                },
            ],
        )

        # Selective reports across all 5 report types & MediaBox orientation verification
        state = compute_project_state(pid, 10, session=db.session)
        for rtype, expect_landscape in (
            ("measurement_schedule", True),
            ("detailed_boq", True),
            ("cost_summary", False),
            ("material_schedule", False),
            ("activity_schedule", False),
        ):
            rpt = build_selective_report(state, report_type=rtype, scope_type="project")
            self.assertEqual(rpt["report_type"], rtype)
            pdf_resp = self.client.get(
                f"/mechanic/project-boq/{pid}/output/pdf?report_type={rtype}&scope_type=project"
            )
            self.assertEqual(pdf_resp.status_code, 200)
            self.assertEqual(pdf_resp.mimetype, "application/pdf")
            self.assertTrue(pdf_resp.data.startswith(b"%PDF-"))
            mbox = re.search(rb"/MediaBox\s*\[\s*0\s+0\s+([0-9.]+)\s+([0-9.]+)\s*\]", pdf_resp.data)
            self.assertIsNotNone(mbox)
            w_pt, h_pt = float(mbox.group(1)), float(mbox.group(2))
            if expect_landscape:
                self.assertGreater(w_pt, h_pt)
            else:
                self.assertGreater(h_pt, w_pt)

        # Selective scope filters: Material + Block filter, Activity, Measurement
        rpt_mat = build_selective_report(
            state,
            report_type="material_schedule",
            scope_type="material",
            scope_value="Concrete 25MPa",
            block_filter_id=ids["block_ids"]["Block A"],
        )
        self.assertEqual(Decimal(rpt_mat["totals"]["cost_2dp"]), Decimal("16800.00"))
        rpt_act = build_selective_report(
            state,
            report_type="activity_schedule",
            scope_type="activity",
            scope_value="Reinforcement steel",
        )
        self.assertEqual(Decimal(rpt_act["totals"]["cost_2dp"]), Decimal("2400.00"))
        rpt_meas = build_selective_report(
            state,
            report_type="detailed_boq",
            scope_type="measurement",
            scope_id=ab_id,
        )
        self.assertEqual(Decimal(rpt_meas["totals"]["cost_2dp"]), Decimal("19200.00"))

        # Duplicate-email protection via signed Output tab email_token
        out_resp = self.client.get(
            f"/mechanic/project-boq?project_id={pid}&tab=output&report_type=cost_summary&scope_type=project"
        )
        self.assertEqual(out_resp.status_code, 200)
        tok_match = re.search(rb'name="email_token"\s+value="([^"]+)"', out_resp.data)
        self.assertIsNotNone(tok_match)
        email_token = tok_match.group(1).decode("utf-8")

        with patch("app.utils.mailer.send_standard_report_email", return_value=True) as mock_send:
            em1 = self.client.post(
                f"/mechanic/project-boq/{pid}/output/email",
                data={
                    "to_email": "client@example.com",
                    "subject": "Almond Cost Summary",
                    "message": "Please find attached.",
                    "email_token": email_token,
                },
                follow_redirects=True,
            )
            self.assertEqual(em1.status_code, 200)
            self.assertIn(b"client@example.com", em1.data)
            # Replay identical email_token -> blocked by duplicate protection
            em2 = self.client.post(
                f"/mechanic/project-boq/{pid}/output/email",
                data={
                    "to_email": "client@example.com",
                    "subject": "Almond Cost Summary",
                    "message": "Please find attached.",
                    "email_token": email_token,
                },
                follow_redirects=True,
            )
            self.assertIn(b"already", em2.data.lower())
            self.assertEqual(mock_send.call_count, 1)

        # Issue immutable BOQ snapshot at L=20 (total = 19,200.00)
        iss_resp = self.client.post(
            f"/mechanic/project-boq/{pid}/output/issue",
            data={"report_type": "detailed_boq", "scope_type": "project"},
            follow_redirects=False,
        )
        self.assertEqual(iss_resp.status_code, 302)
        issue_row = db.session.execute(
            text("SELECT id, issue_number, total_cost FROM protrade_project_boq_issue WHERE project_id = :pid"),
            {"pid": pid},
        ).mappings().one()
        self.assertEqual(issue_row["issue_number"], f"PBOQ-{pid:04d}-R1")
        self.assertEqual(Decimal(str(issue_row["total_cost"])), Decimal("19200.00"))
        issue_id = int(issue_row["id"])

        # Revise working BOQ AB length from 20 m -> 30 m (working total becomes 28,800.00)
        self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/save",
            data={
                "component_id": str(fnd_id),
                "row_id[]": [str(ab_id)],
                "reference[]": ["AB"],
                "quantity[]": ["1"],
                "length_m[]": ["30"],
                "width_m[]": ["1"],
                "height_depth_m[]": ["0.30"],
                "direct_area_m2[]": [""],
                "direct_volume_m3[]": [""],
            },
        )
        working_after = compute_project_state(pid, 10, session=db.session)
        self.assertEqual(working_after["summaries"]["project_total_cost_2dp"], Decimal("28800.00"))

        # Issued snapshot Preview & PDF MUST STILL show 19,200.00 (never altered retroactively!)
        iss_prev = self.client.get(f"/mechanic/project-boq/{pid}/output/preview?issue_id={issue_id}")
        self.assertEqual(iss_prev.status_code, 200)
        self.assertIn(b"19,200.00", iss_prev.data)
        self.assertNotIn(b"28,800.00", iss_prev.data)

        iss_pdf = self.client.get(f"/mechanic/project-boq/{pid}/output/pdf?issue_id={issue_id}")
        self.assertEqual(iss_pdf.status_code, 200)
        self.assertTrue(iss_pdf.data.startswith(b"%PDF-"))

        # PostgreSQL trigger enforces immutability against UPDATE and DELETE
        with self.assertRaises((InternalError, ProgrammingError, Exception)) as upd_err:
            db.session.execute(
                text("UPDATE protrade_project_boq_issue SET total_cost = 0 WHERE id = :iid"),
                {"iid": issue_id},
            )
            db.session.commit()
        self.assertIn("immutable", str(upd_err.exception).lower())
        db.session.rollback()

        with self.assertRaises((InternalError, ProgrammingError, Exception)) as del_err:
            db.session.execute(
                text("DELETE FROM protrade_project_boq_issue WHERE id = :iid"),
                {"iid": issue_id},
            )
            db.session.commit()
        self.assertIn("immutable", str(del_err.exception).lower())
        db.session.rollback()

    # ------------------------------------------------------------------
    # 7. Isolation, Comprehensive Tier, Read-Only Suspension Guard & Switches OFF
    # ------------------------------------------------------------------

    def test_07_isolation_comprehensive_tier_readonly_guard_and_switches_off(self):
        from app.extensions import db
        from app.franchise_client_billing import is_programme_franchise_client_billing_enabled
        from app.program_mechanic.pt_pricing import classify_pt_operator_portfolio
        from app.program_subscriptions import (
            is_pm_monthly_billing_enabled,
            is_pt_monthly_billing_enabled,
        )

        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")

        # All four commercial activation switches MUST be OFF by default
        self.assertFalse(is_pm_monthly_billing_enabled(session=db.session))
        self.assertFalse(is_programme_franchise_client_billing_enabled("billing", session=db.session))
        self.assertFalse(is_pt_monthly_billing_enabled(session=db.session))
        self.assertFalse(is_programme_franchise_client_billing_enabled("mechanic", session=db.session))

        # Before Project BOQ: User 10 has Carpentry shop only -> Basic (50 tokens/month)
        before_port = classify_pt_operator_portfolio(10, session=db.session)
        self.assertEqual(before_port["independent_client_count"], 1)
        self.assertEqual(before_port["basic_client_count"], 1)
        self.assertEqual(before_port["comprehensive_client_count"], 0)
        self.assertEqual(before_port["total_monthly_tokens"], Decimal("50.00"))

        # Create active Almond Project BOQ linked to User 10's business -> Comprehensive (75 tokens/month)
        ids = self._create_almond_with_foundation_ab()
        pid = ids["project_id"]

        # Zero wallet token deduction while commercial switches are OFF
        bal = db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar_one()
        self.assertEqual(Decimal(str(bal)), Decimal("100.00"))

        after_port = classify_pt_operator_portfolio(10, session=db.session)
        self.assertEqual(after_port["independent_client_count"], 1)
        self.assertEqual(after_port["basic_client_count"], 0)
        self.assertEqual(after_port["comprehensive_client_count"], 1)
        self.assertEqual(after_port["total_monthly_tokens"], Decimal("75.00"))

        # Adding a Standard BOQ shop under the SAME business stays ONE Comprehensive client (75 tokens, no new tier!)
        db.session.execute(
            text(
                """
                INSERT INTO mech_shops (user_id, trade, business_name, business_id, onboarding_status, currency)
                VALUES (10, 'boq', 'Almond BOQ Division', :bid, 'active', 'ZAR')
                """
            ),
            {"bid": self.biz10_id},
        )
        db.session.commit()
        both_port = classify_pt_operator_portfolio(10, session=db.session)
        self.assertEqual(both_port["independent_client_count"], 1)
        self.assertEqual(both_port["comprehensive_client_count"], 1)
        self.assertEqual(both_port["total_monthly_tokens"], Decimal("75.00"))

        # Cross-user isolation: User 30 gets 404 on User 10's project routes & cannot link User 10's business
        self._login(30)
        self.assertEqual(self.client.get(f"/mechanic/project-boq?project_id={pid}").status_code, 404)
        self.assertEqual(self.client.get(f"/mechanic/project-boq/{pid}/output/preview").status_code, 404)
        self.assertEqual(self.client.get(f"/mechanic/project-boq/{pid}/output/pdf").status_code, 404)
        self.assertEqual(
            self.client.post(f"/mechanic/project-boq/{pid}/nodes/add", data={"node_type": "block", "name": "Hack"}).status_code,
            404,
        )
        self.assertEqual(
            self.client.post(f"/mechanic/project-boq/{pid}/output/issue", data={"report_type": "cost_summary"}).status_code,
            404,
        )
        self.assertEqual(
            self.client.post(
                "/mechanic/project-boq/projects/create",
                data={"name": "Foreign Biz Project", "business_id": str(self.biz10_id)},
            ).status_code,
            404,
        )

        # Subscription read-only suspension enforcement on Project BOQ routes
        self._login(10)
        db.session.execute(
            text(
                """
                INSERT INTO system_settings (key, value)
                VALUES ('pt_monthly_subscription_control', '{"enabled": true}')
                ON CONFLICT (key) DO UPDATE SET value = '{"enabled": true}';
                INSERT INTO ait_program_subscription (
                    user_id, program_slug, status, commencement_date, anniversary_day,
                    current_period_start, current_period_end, next_renewal_date,
                    grace_until, suspended_at, outstanding_tariff, outstanding_period_key
                ) VALUES (
                    10, 'mechanic', 'suspended', DATE '2026-10-01', 1,
                    DATE '2026-10-01', DATE '2026-10-31', DATE '2026-11-01',
                    DATE '2026-11-08', CURRENT_TIMESTAMP, 75.00, '2026-11-01'
                );
                """
            )
        )
        db.session.commit()

        # Suspended user: GET (Hub, Preview, PDF) stays 200 OK
        self.assertEqual(self.client.get(f"/mechanic/project-boq?project_id={pid}").status_code, 200)
        self.assertEqual(self.client.get(f"/mechanic/project-boq/{pid}/output/preview").status_code, 200)
        self.assertEqual(self.client.get(f"/mechanic/project-boq/{pid}/output/pdf").status_code, 200)

        # Suspended user: POST mutations (nodes/add, output/issue) blocked server-side (402 JSON)
        blocked_json = self.client.post(
            f"/mechanic/project-boq/{pid}/nodes/add",
            data={"node_type": "block", "name": "Blocked Block"},
            headers={"Accept": "application/json"},
        )
        self.assertEqual(blocked_json.status_code, 402)
        self.assertEqual(blocked_json.get_json()["error"], "subscription_suspended_readonly")

        blocked_issue = self.client.post(
            f"/mechanic/project-boq/{pid}/output/issue",
            data={"report_type": "cost_summary"},
            headers={"Accept": "application/json"},
        )
        self.assertEqual(blocked_issue.status_code, 402)

        # Restore switch OFF and remove BOQ shop, then archive Project BOQ -> reverts to Basic (50 tokens)
        db.session.execute(
            text(
                """
                UPDATE system_settings SET value = '{"enabled": false}' WHERE key = 'pt_monthly_subscription_control';
                DELETE FROM mech_shops WHERE user_id = 10 AND trade = 'boq';
                """
            )
        )
        db.session.commit()
        arch = self.client.post(f"/mechanic/project-boq/{pid}/update", data={"action": "archive"})
        self.assertEqual(arch.status_code, 302)
        reverted_port = classify_pt_operator_portfolio(10, session=db.session)
        self.assertEqual(reverted_port["basic_client_count"], 1)
        self.assertEqual(reverted_port["comprehensive_client_count"], 0)
        self.assertEqual(reverted_port["total_monthly_tokens"], Decimal("50.00"))

    # ------------------------------------------------------------------
    # 8. BOQ Placement (below Shop Setup, above Client Register), Shop Context & No Redundant Switcher
    # ------------------------------------------------------------------

    def test_08_boq_placement_shop_context_and_no_redundant_switcher(self):
        from app.extensions import db

        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")
        self._login(10)

        # Create a single BOQ trade shop under User 10's existing business (one shop, two costing methods)
        boq_shop_id = int(
            db.session.execute(
                text(
                    """
                    INSERT INTO mech_shops (user_id, trade, business_name, business_id, onboarding_status, currency)
                    VALUES (10, 'boq', 'Almond BOQ Shop', :bid, 'active', 'ZAR')
                    RETURNING id
                    """
                ),
                {"bid": self.biz10_id},
            ).scalar_one()
        )
        db.session.commit()

        # Dashboard with BOQ shop selected
        dash = self.client.get(f"/mechanic/dashboard?shop_id={boq_shop_id}")
        self.assertEqual(dash.status_code, 200)
        body = dash.get_data(as_text=True)

        # BOQ opens from the corresponding row's Service cell, below its label.
        from lxml import html
        tree = html.fromstring(body)
        self.assertNotIn('id="protrade-boq-mode-bar"', body)
        row = tree.xpath('//table[@id="client-register-table"]//tr[td[1]/a[text()="Almond BOQ Shop"]]')[0]
        service = row.xpath('./td[3]')[0]
        self.assertIn("Bill of Quantities", service.text_content())
        self.assertEqual(service.xpath('./div/a/text()'), ["Open BOQ"])
        self.assertEqual(service.xpath('./div/a/@href'), [f"/mechanic/project-boq?shop_id={boq_shop_id}"])
        self.assertEqual(row.xpath('./td[4]/a/text()'), ["Price List", "Debtor Register"])
        self.assertNotIn('id="boq-enter-standard"', body)
        self.assertNotIn('id="boq-enter-project"', body)

        # Existing Debtor Register workspace remains accessible & preserves BOQ context
        std_resp = self.client.get(f"/mechanic/shop/{boq_shop_id}/debtors")
        self.assertEqual(std_resp.status_code, 200)
        std_html = std_resp.get_data(as_text=True)
        self.assertIn("Almond BOQ Shop", std_html)
        self.assertNotIn("protrade-boq-mode-switcher", std_html)

        # Main BOQ Hub opens clean with preserved shop context, New Project | Project Register menu, Back -> Dashboard
        pboq_resp = self.client.get(f"/mechanic/project-boq?shop_id={boq_shop_id}")
        self.assertEqual(pboq_resp.status_code, 200)
        pboq_html = pboq_resp.get_data(as_text=True)
        self.assertIn("Bill of Quantities (BOQ)", pboq_html)
        self.assertIn("Active Shop: <strong class=\"text-slate-900\">Almond BOQ Shop</strong>", pboq_html)
        self.assertIn("New Project", pboq_html)
        self.assertIn("Project Register", pboq_html)
        self.assertIn('id="boq-main-clean-hub"', pboq_html)
        self.assertNotIn('id="workspace-new-project"', pboq_html)
        self.assertNotIn('id="workspace-project-register"', pboq_html)
        self.assertNotIn("protrade-boq-mode-switcher", pboq_html)
        self.assertIn(f"/mechanic/dashboard?shop_id={boq_shop_id}", pboq_html)

        # Foreign shop_id rejected with 404 (isolation)
        self.assertEqual(self.client.get(f"/mechanic/project-boq?shop_id={self.shop30_id}").status_code, 404)

    # ------------------------------------------------------------------
    # 9. Costing Presentations: Illustrative R900 Foundation Reconciliation & Confidentiality
    # ------------------------------------------------------------------

    def test_09_r900_foundation_presentations_reconcile_and_protect_confidentiality(self):
        from app.extensions import db
        from app.program_mechanic.project_boq import build_selective_report, compute_project_state

        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")
        self._login(10)

        # Create clean project with Foundations component totaling exactly R900.00:
        # Excavation R150 + Concrete R350 + Reinforcement R150 + Formwork R100 + Labour R150 = R900.00
        self.client.post(
            "/mechanic/project-boq/projects/create",
            data={
                "name": "R900 Foundation Verification",
                "business_id": str(self.biz10_id),
                "shop_id": str(self.shop10_id),
                "currency_code": "ZAR",
            },
        )
        pid = int(
            db.session.execute(
                text("SELECT id FROM protrade_project_boq WHERE user_id = 10 AND name = 'R900 Foundation Verification'")
            ).scalar_one()
        )
        self.client.post(
            f"/mechanic/project-boq/{pid}/nodes/add",
            data={"node_type": "component", "parent_id": "", "name": "Foundations", "component_category": "foundation"},
        )
        cid = int(
            db.session.execute(
                text("SELECT id FROM protrade_project_node WHERE project_id = :pid AND name = 'Foundations'"),
                {"pid": pid},
            ).scalar_one()
        )
        # Single measurement row F1: Qty=1, L=10, W=1, H=0.10 -> Area=10 m², Volume=1.00 m³
        self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/save",
            data={
                "component_id": str(cid),
                "row_id[]": [""],
                "reference[]": ["F1-INTERNAL-REF"],
                "quantity[]": ["1"],
                "length_m[]": ["10"],
                "width_m[]": ["1"],
                "height_depth_m[]": ["0.10"],
                "direct_area_m2[]": [""],
                "direct_volume_m3[]": [""],
            },
        )
        mid = int(
            db.session.execute(
                text("SELECT id FROM protrade_project_measurement WHERE component_id = :cid AND reference = 'F1-INTERNAL-REF'"),
                {"cid": cid},
            ).scalar_one()
        )
        # Add 5 foundation activities: Excavation, Concrete, Reinforcement, Formwork, Labour
        self.client.post(
            f"/mechanic/project-boq/{pid}/activities/add",
            data={
                "component_id": str(cid),
                "activity_code[]": ["FND-003", "FND-011", "FND-012", "FND-014", "FND-019"],
            },
        )
        ci = self._cost_items_by_activity_code(cid)
        # Configure split material/labour rates & measurement links totaling exactly R900.00:
        # 1. Excavation: activity_dimensions (10 * 1 * 0.15 = 1.50 m³) @ 100 = R150.00
        # 2. Concrete: volume (1.00 m³) @ split Mat 220 + Lab 130 = 350 = R350.00
        # 3. Reinforcement: volume_allowance (1.00 m³ * 10 kg/m³ = 10 kg) @ 15 = R150.00
        # 4. Formwork: surface_sides (10 * 0.10 * 2 = 2.00 m²) @ split Mat 30 + Lab 20 = 50 = R100.00
        # 5. Labour: manual (1 Day) @ 150 = R150.00
        self._save_cost_items(
            pid,
            cid,
            [
                {
                    "id": ci["FND-003"],
                    "measurement_id": mid,
                    "description": "Excavation",
                    "unit": "m³",
                    "quantity_mode": "activity_dimensions",
                    "extra_width_m": "1.00",
                    "extra_height_m": "0.15",
                    "rate_mode": "combined",
                    "combined_rate": "100",
                },
                {
                    "id": ci["FND-011"],
                    "measurement_id": mid,
                    "description": "Concrete",
                    "unit": "m³",
                    "quantity_mode": "volume",
                    "rate_mode": "split",
                    "material_rate": "220",
                    "labour_rate": "130",
                    "material_spec": "Concrete 25MPa",
                },
                {
                    "id": ci["FND-012"],
                    "measurement_id": mid,
                    "description": "Reinforcement",
                    "unit": "kg",
                    "quantity_mode": "volume_allowance",
                    "allowance_factor": "10",
                    "rate_mode": "combined",
                    "combined_rate": "15",
                    "material_spec": "Steel Y12",
                },
                {
                    "id": ci["FND-014"],
                    "measurement_id": mid,
                    "description": "Formwork",
                    "unit": "m²",
                    "quantity_mode": "surface_sides",
                    "sides_count": "2",
                    "rate_mode": "split",
                    "material_rate": "30",
                    "labour_rate": "20",
                },
                {
                    "id": ci["FND-019"],
                    "measurement_id": "",
                    "description": "Labour",
                    "unit": "Days",
                    "quantity_mode": "manual",
                    "manual_quantity": "1",
                    "rate_mode": "combined",
                    "combined_rate": "150",
                },
            ],
        )

        # Build all 3 presentation payloads and confirm EXACT R900.00 reconciliation
        state = compute_project_state(pid, 10, session=db.session)
        rep_summary = build_selective_report(state, report_type="detailed_boq", scope_type="project", presentation="summary_client")
        rep_detailed = build_selective_report(state, report_type="detailed_boq", scope_type="project", presentation="detailed_client")
        rep_internal = build_selective_report(state, report_type="detailed_boq", scope_type="project", presentation="internal_working")

        for rep in (rep_summary, rep_detailed, rep_internal):
            self.assertEqual(Decimal(rep["totals"]["cost_2dp"]), Decimal("900.00"))

        # 1) Summary BOQ — Client Presentation: lump-sum Foundations R900.00 ONLY; NO internal details
        sum_prev = self.client.get(f"/mechanic/project-boq/{pid}/output/preview?report_type=detailed_boq&presentation=summary_client")
        self.assertEqual(sum_prev.status_code, 200)
        sum_txt = sum_prev.get_data(as_text=True)
        self.assertIn("Summary BOQ", sum_txt)
        self.assertIn("Foundations", sum_txt)
        self.assertIn("900.00", sum_txt)
        for forbidden in ("INTERNAL WORKING COPY", "F1-INTERNAL-REF", "Mat 220.00", "Lab 130.00", "Excavation", "Reinforcement", "2 sides"):
            self.assertNotIn(forbidden, sum_txt)

        sum_pdf = self.client.get(f"/mechanic/project-boq/{pid}/output/pdf?report_type=detailed_boq&presentation=summary_client")
        self.assertEqual(sum_pdf.status_code, 200)
        self.assertTrue(sum_pdf.data.startswith(b"%PDF-"))
        mbox_s = re.search(rb"/MediaBox\s*\[\s*0\s+0\s+([0-9.]+)\s+([0-9.]+)\s*\]", sum_pdf.data)
        self.assertGreater(float(mbox_s.group(2)), float(mbox_s.group(1)))  # Portrait A4

        # 2) Detailed BOQ — Client Presentation: all 5 activities totaling R900.00; NO material/labour split or measurements
        det_prev = self.client.get(f"/mechanic/project-boq/{pid}/output/preview?report_type=detailed_boq&presentation=detailed_client")
        self.assertEqual(det_prev.status_code, 200)
        det_txt = det_prev.get_data(as_text=True)
        self.assertIn("Detailed BOQ", det_txt)
        for expected in ("Excavation", "150.00", "Concrete", "350.00", "Reinforcement", "Formwork", "100.00", "Labour", "900.00"):
            self.assertIn(expected, det_txt)
        for forbidden in ("INTERNAL WORKING COPY", "F1-INTERNAL-REF", "Mat 220.00", "Lab 130.00", "Mat 30.00", "Lab 20.00", "Supporting Measurement Schedule"):
            self.assertNotIn(forbidden, det_txt)

        det_pdf = self.client.get(f"/mechanic/project-boq/{pid}/output/pdf?report_type=detailed_boq&presentation=detailed_client")
        self.assertEqual(det_pdf.status_code, 200)
        self.assertTrue(det_pdf.data.startswith(b"%PDF-"))

        # 3) Internal Working Copy: unmistakably labelled + full supporting dimensions, formulas & Mat/Lab breakdown
        int_prev = self.client.get(f"/mechanic/project-boq/{pid}/output/preview?report_type=detailed_boq&presentation=internal_working")
        self.assertEqual(int_prev.status_code, 200)
        int_txt = int_prev.get_data(as_text=True)
        self.assertIn("INTERNAL WORKING COPY — NOT FOR CLIENT DISTRIBUTION", int_txt)
        self.assertIn("F1-INTERNAL-REF", int_txt)
        self.assertIn("Mat 220.00 + Lab 130.00 = 350.00", int_txt)
        self.assertIn("Supporting Measurement Schedule", int_txt)
        self.assertIn("900.00", int_txt)

        int_pdf = self.client.get(f"/mechanic/project-boq/{pid}/output/pdf?report_type=detailed_boq&presentation=internal_working")
        self.assertEqual(int_pdf.status_code, 200)
        self.assertTrue(int_pdf.data.startswith(b"%PDF-"))
        mbox_i = re.search(rb"/MediaBox\s*\[\s*0\s+0\s+([0-9.]+)\s+([0-9.]+)\s*\]", int_pdf.data)
        self.assertGreater(float(mbox_i.group(1)), float(mbox_i.group(2)))  # Landscape A4

        # Email Client Summary BOQ (duplicate-protected)
        out_tab = self.client.get(f"/mechanic/project-boq?project_id={pid}&tab=output&report_type=detailed_boq&presentation=summary_client")
        self.assertEqual(out_tab.status_code, 200)
        tok = re.search(rb'name="email_token"\s+value="([^"]+)"', out_tab.data).group(1).decode("utf-8")
        with patch("app.utils.mailer.send_standard_report_email", return_value=True) as mock_mail:
            self.client.post(
                f"/mechanic/project-boq/{pid}/output/email",
                data={"to_email": "owner@example.com", "subject": "Foundations Summary BOQ", "message": "Attached.", "email_token": tok},
            )
            self.client.post(
                f"/mechanic/project-boq/{pid}/output/email",
                data={"to_email": "owner@example.com", "subject": "Foundations Summary BOQ", "message": "Attached.", "email_token": tok},
            )
            self.assertEqual(mock_mail.call_count, 1)

        # Issue frozen Summary BOQ snapshot at R900.00, then edit measurement -> issued snapshot stays R900.00!
        self.client.post(
            f"/mechanic/project-boq/{pid}/output/issue",
            data={"report_type": "detailed_boq", "presentation": "summary_client", "scope_type": "project"},
        )
        issue_id = int(
            db.session.execute(
                text("SELECT id FROM protrade_project_boq_issue WHERE project_id = :pid ORDER BY id DESC LIMIT 1"),
                {"pid": pid},
            ).scalar_one()
        )
        self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/save",
            data={
                "component_id": str(cid),
                "row_id[]": [str(mid)],
                "reference[]": ["F1-INTERNAL-REF"],
                "quantity[]": ["1"],
                "length_m[]": ["20"],
                "width_m[]": ["1"],
                "height_depth_m[]": ["0.10"],
                "direct_area_m2[]": [""],
                "direct_volume_m3[]": [""],
            },
        )
        frozen_prev = self.client.get(f"/mechanic/project-boq/{pid}/output/preview?issue_id={issue_id}")
        self.assertEqual(frozen_prev.status_code, 200)
        frozen_txt = frozen_prev.get_data(as_text=True)
        self.assertIn("900.00", frozen_txt)
        self.assertIn("Summary BOQ", frozen_txt)
        self.assertNotIn("F1-INTERNAL-REF", frozen_txt)

        # Wallet balance untouched (0 token deductions; all commercial switches OFF)
        bal = db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = 10")).scalar_one()
        self.assertEqual(Decimal(str(bal)), Decimal("100.00"))

    # ------------------------------------------------------------------
    # 10. Unified Main Hub, Project Register, Structure Sub-Workspaces, Direct/Lump-Sum Costing,
    #     Combined Simple+Detailed Costing, Anti-Double-Counting & Historical BOQ Records
    # ------------------------------------------------------------------

    def test_10_unified_boq_hub_structure_direct_costing_antidouble_and_historical_records(self):
        from app.extensions import db
        from app.program_mechanic.project_boq import build_selective_report, compute_project_state

        self._apply_migration("protrade_project_boq_025.py", "mig_025", "upgrade")
        self._login(10)

        # Create a BOQ shop + a preserved historical Standard BOQ quotation row
        boq_shop_id = int(
            db.session.execute(
                text(
                    """
                    INSERT INTO mech_shops (user_id, trade, business_name, business_id, onboarding_status, currency)
                    VALUES (10, 'boq', 'Almond', :bid, 'active', 'ZAR')
                    RETURNING id
                    """
                ),
                {"bid": self.biz10_id},
            ).scalar_one()
        )
        db.session.execute(
            text(
                """
                CREATE TEMP TABLE IF NOT EXISTS protrade_boq_quotes (
                    id serial PRIMARY KEY,
                    user_id integer NOT NULL REFERENCES "user"(id),
                    shop_id integer NOT NULL REFERENCES mech_shops(id),
                    debtor_id integer,
                    trade varchar(50) NOT NULL DEFAULT 'boq',
                    quote_number varchar(50) NOT NULL,
                    client_name varchar(150) NOT NULL,
                    grand_total numeric(14,2) NOT NULL DEFAULT 0.00,
                    created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                INSERT INTO protrade_boq_quotes (user_id, shop_id, trade, quote_number, client_name, grand_total)
                VALUES (10, :sid, 'boq', 'BOQ-HIST-001', 'Legacy Contractor', 4500.00);
                """
            ),
            {"sid": boq_shop_id},
        )
        db.session.commit()

        # 1. Main BOQ Hub -> New Project opens ONLY #workspace-new-project
        np_resp = self.client.get(f"/mechanic/project-boq?shop_id={boq_shop_id}&tab=new_project")
        self.assertEqual(np_resp.status_code, 200)
        np_html = np_resp.get_data(as_text=True)
        self.assertIn('id="workspace-new-project"', np_html)
        self.assertNotIn('id="workspace-project-register"', np_html)

        # Create 'Almond' -> opens Active Project Hub directly
        create_resp = self.client.post(
            "/mechanic/project-boq/projects/create",
            data={
                "name": "Almond",
                "project_code": "ALM-100",
                "location": "Centurion",
                "shop_id": str(boq_shop_id),
                "currency_code": "ZAR",
            },
            follow_redirects=False,
        )
        self.assertEqual(create_resp.status_code, 302)
        pid = int(
            db.session.execute(
                text("SELECT id FROM protrade_project_boq WHERE user_id = 10 AND name = 'Almond' ORDER BY id DESC LIMIT 1")
            ).scalar_one()
        )
        self.assertIn(f"project_id={pid}", create_resp.headers["Location"])

        # Active Project Hub: clean hub, Back -> Main BOQ Hub, 2-row 6-button menu
        act_hub = self.client.get(f"/mechanic/project-boq?project_id={pid}&shop_id={boq_shop_id}")
        self.assertEqual(act_hub.status_code, 200)
        act_html = act_hub.get_data(as_text=True)
        self.assertIn("BOQ — Almond", act_html)
        self.assertIn('id="pboq-clean-hub"', act_html)
        self.assertIn(f'id="boq-project-back-btn" href="/mechanic/project-boq?shop_id={boq_shop_id}"', act_html)
        for label in ("Project Information", "Project Structure", "Measurements", "Activities", "Costing", "Output"):
            self.assertIn(label, act_html)

        # Saved project context overrides a stale same-user shop session; explicit mismatch is rejected.
        with self.client.session_transaction() as sess:
            sess["active_shop_id"] = self.shop10_id
        restored = self.client.get(f"/mechanic/project-boq?project_id={pid}")
        self.assertIn(f"shop_id={boq_shop_id}".encode(), restored.data)
        with self.client.session_transaction() as sess:
            self.assertEqual(sess["active_shop_id"], boq_shop_id)
        self.assertEqual(self.client.get(f"/mechanic/project-boq?project_id={pid}&shop_id={self.shop10_id}").status_code, 404)

        # 2. Project Information opens ONLY #workspace-project-info
        pi_resp = self.client.get(f"/mechanic/project-boq?project_id={pid}&shop_id={boq_shop_id}&tab=project_info")
        self.assertEqual(pi_resp.status_code, 200)
        pi_html = pi_resp.get_data(as_text=True)
        self.assertIn('id="workspace-project-info"', pi_html)
        self.assertNotIn('id="workspace-structure"', pi_html)

        # 3. Project Structure secondary menu: Add Block | Add Level | Add Component | Show Register (ONE open at a time)
        sb = self.client.get(f"/mechanic/project-boq?project_id={pid}&tab=structure&sub=add_block").get_data(as_text=True)
        self.assertIn('id="pboq-form-add-block"', sb)
        self.assertNotIn('id="pboq-form-add-level"', sb)
        self.assertNotIn('id="pboq-form-add-component"', sb)
        self.assertNotIn('id="pboq-hierarchy-tree"', sb)  # Never shown beneath capture form!

        # Add Block A (ABCDE), Block B, Level LGF + Ground Floor, Components Foundations + Retaining Walls
        self.client.post(f"/mechanic/project-boq/{pid}/nodes/add", data={"node_type": "block", "name": "Block A", "shape_reference": "ABCDE"})
        self.client.post(f"/mechanic/project-boq/{pid}/nodes/add", data={"node_type": "block", "name": "Block B"})
        blk_a = int(db.session.execute(text("SELECT id FROM protrade_project_node WHERE project_id = :p AND name = 'Block A'"), {"p": pid}).scalar_one())

        sl = self.client.get(f"/mechanic/project-boq?project_id={pid}&tab=structure&sub=add_level").get_data(as_text=True)
        self.assertIn('id="pboq-form-add-level"', sl)
        self.assertNotIn('id="pboq-hierarchy-tree"', sl)

        self.client.post(f"/mechanic/project-boq/{pid}/nodes/add", data={"node_type": "level", "parent_id": str(blk_a), "name": "LGF"})
        self.client.post(f"/mechanic/project-boq/{pid}/nodes/add", data={"node_type": "level", "parent_id": str(blk_a), "name": "Ground Floor"})
        lgf = int(db.session.execute(text("SELECT id FROM protrade_project_node WHERE project_id = :p AND name = 'LGF'"), {"p": pid}).scalar_one())

        sc = self.client.get(f"/mechanic/project-boq?project_id={pid}&tab=structure&sub=add_component").get_data(as_text=True)
        self.assertIn('id="pboq-form-add-component"', sc)
        self.assertNotIn('id="pboq-hierarchy-tree"', sc)

        self.client.post(f"/mechanic/project-boq/{pid}/nodes/add", data={"node_type": "component", "parent_id": str(lgf), "name": "Foundations", "component_category": "foundation"})
        self.client.post(f"/mechanic/project-boq/{pid}/nodes/add", data={"node_type": "component", "parent_id": str(lgf), "name": "Retaining Walls", "component_category": "retaining_wall"})
        fnd_id = int(db.session.execute(text("SELECT id FROM protrade_project_node WHERE project_id = :p AND name = 'Foundations'"), {"p": pid}).scalar_one())

        # Show Register displays full Almond hierarchy on demand
        sr = self.client.get(f"/mechanic/project-boq?project_id={pid}&tab=structure&sub=register").get_data(as_text=True)
        self.assertIn('id="pboq-hierarchy-tree"', sr)
        for node_lbl in ("Block A", "ABCDE", "LGF", "Foundations", "Retaining Walls", "Ground Floor", "Block B"):
            self.assertIn(node_lbl, sr)

        # 4. Combined Simple + Detailed Costing within the SAME project:
        #    (a) Detailed measurement-based Foundations = R900.00 (Concrete R350 + Excavation R150 + Reinforcement R150 + Formwork R100 + Labour R150)
        self.client.post(
            f"/mechanic/project-boq/{pid}/measurements/save",
            data={
                "component_id": str(fnd_id),
                "row_id[]": [""], "reference[]": ["F1"], "quantity[]": ["1"],
                "length_m[]": ["10"], "width_m[]": ["1"], "height_depth_m[]": ["0.10"],
                "direct_area_m2[]": [""], "direct_volume_m3[]": [""],
            },
        )
        f1_id = int(db.session.execute(text("SELECT id FROM protrade_project_measurement WHERE component_id = :c"), {"c": fnd_id}).scalar_one())
        self.client.post(f"/mechanic/project-boq/{pid}/activities/add", data={"component_id": str(fnd_id), "activity_code[]": ["FND-003", "FND-011", "FND-012", "FND-014", "FND-019"]})
        ci = self._cost_items_by_activity_code(fnd_id)
        self._save_cost_items(pid, fnd_id, [
            {"id": ci["FND-003"], "measurement_id": f1_id, "description": "Excavation", "unit": "m³", "quantity_mode": "activity_dimensions", "extra_width_m": "1", "extra_height_m": "0.15", "rate_mode": "combined", "combined_rate": "100"},
            {"id": ci["FND-011"], "measurement_id": f1_id, "description": "Concrete", "unit": "m³", "quantity_mode": "volume", "rate_mode": "split", "material_rate": "220", "labour_rate": "130"},
            {"id": ci["FND-012"], "measurement_id": f1_id, "description": "Reinforcement", "unit": "kg", "quantity_mode": "volume_allowance", "allowance_factor": "10", "rate_mode": "combined", "combined_rate": "15"},
            {"id": ci["FND-014"], "measurement_id": f1_id, "description": "Formwork", "unit": "m²", "quantity_mode": "surface_sides", "sides_count": "2", "rate_mode": "combined", "combined_rate": "50"},
            {"id": ci["FND-019"], "measurement_id": "", "description": "Labour", "unit": "Days", "quantity_mode": "manual", "manual_quantity": "1", "rate_mode": "combined", "combined_rate": "150"},
        ])

        #    (b) Direct Quantity × Rate without measurements (Painting: 20 m² × R45 = R900.00)
        self.client.post(
            f"/mechanic/project-boq/{pid}/costing/direct-add",
            data={"entry_type": "qty_rate", "new_section_name": "Painting", "item_name": "Exterior painting", "unit": "m²", "manual_quantity": "20", "combined_rate": "45"},
        )
        #    (c) Direct Component Lump Sum without measurements (Gate Motor = R1,200.00)
        self.client.post(
            f"/mechanic/project-boq/{pid}/costing/direct-add",
            data={"entry_type": "component_lump_sum", "new_section_name": "Gate Motor", "item_name": "Gate Motor Supply & Install", "combined_rate": "1200"},
        )
        gate_cid = int(db.session.execute(text("SELECT id FROM protrade_project_node WHERE project_id = :p AND name = 'Gate Motor'"), {"p": pid}).scalar_one())

        # 5. Anti-Double-Counting Protections:
        #    (a) Cannot add a component lump sum to Foundations (already has detailed items totaling R900)
        dbl1 = self.client.post(
            f"/mechanic/project-boq/{pid}/costing/direct-add",
            data={"entry_type": "component_lump_sum", "component_id": str(fnd_id), "item_name": "Foundations Lump Sum", "combined_rate": "900"},
            follow_redirects=True,
        )
        self.assertIn(b"prevent double-counting", dbl1.data)

        #    (b) Cannot add detailed activities to Gate Motor (already has a component lump sum)
        dbl2 = self.client.post(
            f"/mechanic/project-boq/{pid}/activities/add",
            data={"component_id": str(gate_cid), "activity_code[]": ["ELC-001"]},
            follow_redirects=True,
        )
        self.assertIn(b"prevent double-counting", dbl2.data)

        #    (c) Cannot add duplicate direct item with identical name on Painting
        paint_cid = int(db.session.execute(text("SELECT id FROM protrade_project_node WHERE project_id = :p AND name = 'Painting'"), {"p": pid}).scalar_one())
        dbl3 = self.client.post(
            f"/mechanic/project-boq/{pid}/costing/direct-add",
            data={"entry_type": "qty_rate", "component_id": str(paint_cid), "item_name": "Exterior painting", "unit": "m²", "manual_quantity": "10", "combined_rate": "45"},
            follow_redirects=True,
        )
        self.assertIn(b"already exists", dbl3.data)

        # Verify Combined Project Total = 900 + 900 + 1,200 = R3,000.00 (ZERO double-counting!)
        combined_state = compute_project_state(pid, 10, session=db.session)
        self.assertEqual(combined_state["summaries"]["project_total_cost_2dp"], Decimal("3000.00"))

        # Summary BOQ automatically shows Foundations R900.00, Painting R900.00, Gate Motor R1,200.00 -> Total R3,000.00
        sum_rep = build_selective_report(combined_state, report_type="detailed_boq", scope_type="project", presentation="summary_client")
        det_rep = build_selective_report(combined_state, report_type="detailed_boq", scope_type="project", presentation="detailed_client")
        int_rep = build_selective_report(combined_state, report_type="detailed_boq", scope_type="project", presentation="internal_working")
        for rep in (sum_rep, det_rep, int_rep):
            self.assertEqual(Decimal(rep["totals"]["cost_2dp"]), Decimal("3000.00"))
        sum_map = {r["description"]: r["amount"] for r in sum_rep["client_summary_rows"]}
        self.assertEqual(sum_map["Foundations"], "900.00")
        self.assertEqual(sum_map["Painting"], "900.00")
        self.assertEqual(sum_map["Gate Motor"], "1,200.00")

        # 6. Simulate leaving BOQ / re-signing in -> Project Register reopens saved Almond with live R3,000.00 total
        #    AND exposes preserved Historical Standard BOQ quotation (BOQ-HIST-001) read-only
        self.client = self.app.test_client()
        self._login(10)
        reg_resp = self.client.get(f"/mechanic/project-boq?shop_id={boq_shop_id}&tab=project_register")
        self.assertEqual(reg_resp.status_code, 200)
        reg_html = reg_resp.get_data(as_text=True)
        self.assertIn('id="boq-project-register-table"', reg_html)
        self.assertIn("Almond", reg_html)
        self.assertIn("ALM-100", reg_html)
        self.assertIn("Centurion", reg_html)
        self.assertIn("3,000.00", reg_html)
        self.assertIn("Active", reg_html)
        self.assertIn(f"project_id={pid}", reg_html)
        # Historical Standard BOQ quotation preserved and accessible
        self.assertIn('id="boq-historical-standard-register"', reg_html)
        self.assertIn("BOQ-HIST-001", reg_html)
        self.assertIn("Legacy Contractor", reg_html)
        self.assertIn("4,500.00", reg_html)

        # User 30 cannot see User 10's saved project or historical quote in Project Register
        self._login(30)
        foreign_reg = self.client.get(f"/mechanic/project-boq?shop_id={self.shop30_id}&tab=project_register").get_data(as_text=True)
        self.assertNotIn("Almond", foreign_reg)
        self.assertNotIn("BOQ-HIST-001", foreign_reg)


if __name__ == "__main__":
    unittest.main()
