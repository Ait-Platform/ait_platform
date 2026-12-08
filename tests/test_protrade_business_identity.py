"""Stage 1 focused tests: retired debug routes, independent business identity migration,
reliable business grouping, active-BOQ Comprehensive classification, and exact Decimal
Franchisee discount verification on isolated session-temporary PostgreSQL tables.
"""
from __future__ import annotations

import ast
import importlib.util
import json
import os
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from dotenv import dotenv_values
from flask import Blueprint, Flask
from flask_login import LoginManager, UserMixin
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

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


class RetiredMechanicDebugRoutesTests(unittest.TestCase):
    """Verify the three obsolete mechanic debug routes are completely retired."""

    def test_obsolete_debug_routes_removed_from_source_and_not_registered(self):
        source = (ROOT / "app/program_mechanic/routes.py").read_text(encoding="utf-8")
        for forbidden in (
            "/mechanic/debug_graham",
            "/mechanic/fix_quotes",
            "/mechanic/fix_wallet",
            "def debug_graham",
            "def fix_quotes",
            "def fix_wallet",
        ):
            self.assertNotIn(forbidden, source)

        # Confirm the AST declares no route or view function matching the retired debug endpoints
        tree = ast.parse(source)
        fn_names = {n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}
        self.assertTrue({"debug_graham", "fix_quotes", "fix_wallet"}.isdisjoint(fn_names))

    def test_retired_debug_paths_return_404_on_registered_mechanic_blueprint(self):
        from app.program_mechanic import mechanic_bp

        app = Flask("pt-debug-route-security")
        app.secret_key = "test-only"
        app.config["TESTING"] = True
        lm = LoginManager(app)

        class _User(UserMixin):
            def __init__(self, uid):
                self.id = uid

        lm.user_loader(lambda uid: _User(int(uid)))
        app.register_blueprint(mechanic_bp)

        rules = {r.rule for r in app.url_map.iter_rules()}
        for retired in ("/mechanic/debug_graham", "/mechanic/fix_quotes", "/mechanic/fix_wallet"):
            self.assertNotIn(retired, rules)

        client = app.test_client()
        # Unauthenticated requests return 404
        for retired in ("/mechanic/debug_graham", "/mechanic/fix_quotes", "/mechanic/fix_wallet"):
            self.assertEqual(client.get(retired).status_code, 404)
            self.assertEqual(client.post(retired).status_code, 404)
        # Authenticated requests also return 404
        with client.session_transaction() as sess:
            sess["_user_id"] = "7"
            sess["_fresh"] = True
        for retired in ("/mechanic/debug_graham", "/mechanic/fix_quotes", "/mechanic/fix_wallet"):
            self.assertEqual(client.get(retired).status_code, 404)
            self.assertEqual(client.post(retired).status_code, 404)


class ProTradeBusinessIdentityAndClassificationTests(unittest.TestCase):
    """Isolated pg_temp PostgreSQL verification of migration 023 & PT Stage 1 classification."""

    def setUp(self):
        url = _local_pg_url()
        if not url:
            self.skipTest("Verified local PostgreSQL configuration required")
        self.engine = sa.create_engine(url)
        self.conn = self.engine.connect()
        self.addCleanup(self.engine.dispose)
        self.addCleanup(self.conn.close)

        self.conn.execute(sa.text("SET search_path TO pg_temp, public"))
        for sql in (
            'CREATE TEMP TABLE "user"(id integer PRIMARY KEY, name text, email text UNIQUE, is_active integer DEFAULT 1)',
            """CREATE TEMP TABLE mech_shops(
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
                trade varchar(50) DEFAULT 'mechanic',
                onboarding_status varchar(50) DEFAULT 'active',
                created_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE debtor(
                id serial PRIMARY KEY,
                user_id integer NOT NULL,
                shop_id integer REFERENCES mech_shops(id),
                name varchar(255) NOT NULL
            )""",
            """CREATE TEMP TABLE protrade_boq_quotes(
                id serial PRIMARY KEY,
                user_id integer NOT NULL,
                shop_id integer NOT NULL REFERENCES mech_shops(id),
                trade varchar(50) NOT NULL,
                quote_number varchar(50) NOT NULL,
                client_name varchar(150) NOT NULL,
                grand_total numeric(28,2) NOT NULL DEFAULT 0
            )""",
            """CREATE TEMP TABLE protrade_document(
                id serial PRIMARY KEY,
                user_id integer NOT NULL,
                shop_id integer REFERENCES mech_shops(id),
                document_key varchar(120) NOT NULL,
                kind varchar(12) NOT NULL,
                tokens integer NOT NULL DEFAULT 25
            )""",
            """CREATE TEMP TABLE universal_token_tariff(
                id serial PRIMARY KEY,
                program_slug varchar(64) NOT NULL,
                action_name varchar(64) NOT NULL,
                base_token_cost integer NOT NULL,
                UNIQUE (program_slug, action_name)
            )""",
            """CREATE TEMP TABLE universal_signup_bonus(
                id serial PRIMARY KEY,
                program_slug varchar(64) NOT NULL UNIQUE,
                bonus_tokens integer NOT NULL
            )""",
            """CREATE TEMP TABLE system_settings(
                key varchar(128) PRIMARY KEY,
                value varchar(255),
                updated_at timestamp DEFAULT CURRENT_TIMESTAMP
            )""",
            """CREATE TEMP TABLE franchise_registration(
                id serial PRIMARY KEY,
                email varchar(254) NOT NULL UNIQUE,
                user_id integer UNIQUE,
                status varchar(16) NOT NULL,
                franchisee_number varchar(32) UNIQUE,
                history jsonb NOT NULL DEFAULT '[]'::jsonb
            )""",
        ):
            self.conn.execute(sa.text(sql))

        self.conn.execute(
            sa.text(
                """
                INSERT INTO "user"(id, name, email) VALUES
                    (10, 'Happiness Franchisee', 'happiness@example.test'),
                    (11, 'Ordinary Operator', 'ordinary@example.test')
                """
            )
        )
        self.conn.commit()
        self.session = Session(self.conn)
        self.addCleanup(self.session.close)

    def _load_migration(self):
        spec = importlib.util.spec_from_file_location(
            "pt_biz_migration_023",
            ROOT / "migrations/versions/protrade_business_identity_023.py",
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod

    def _run_upgrade(self):
        mod = self._load_migration()
        ctx = MigrationContext.configure(self.conn)
        with patch.object(mod, "op", Operations(ctx)):
            mod.upgrade()
        self.conn.commit()
        return mod

    def _run_downgrade(self, mod):
        ctx = MigrationContext.configure(self.conn)
        with patch.object(mod, "op", Operations(ctx)):
            mod.downgrade()
        self.conn.commit()

    def _make_franchisee(self, user_id=10, status="Approved", suspended=False, pt_enabled=True):
        history = [{"action": "approved"}]
        if suspended:
            history.append({"action": "suspended"})
        self.session.execute(
            sa.text(
                """
                INSERT INTO franchise_registration(email, user_id, status, franchisee_number, history)
                VALUES (:email, :uid, :status, :num, CAST(:hist AS jsonb))
                ON CONFLICT (user_id) DO UPDATE
                    SET status = EXCLUDED.status,
                        franchisee_number = EXCLUDED.franchisee_number,
                        history = EXCLUDED.history
                """
            ),
            {
                "email": f"user{user_id}@example.test",
                "uid": user_id,
                "status": status,
                "num": f"FR-{user_id:04d}" if status == "Approved" else None,
                "hist": json.dumps(history),
            },
        )
        self.session.execute(
            sa.text(
                """
                INSERT INTO system_settings(key, value) VALUES ('franchise_enabled_mechanic', :v)
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
                """
            ),
            {"v": "1" if pt_enabled else "0"},
        )
        self.session.commit()

    def _add_shop(self, user_id, name, trade="mechanic", status="active", business_id=None, reg_no=None):
        if business_id is not None:
            sid = self.session.execute(
                sa.text(
                    """
                    INSERT INTO mech_shops(user_id, business_name, trade, onboarding_status, registration_number, business_id)
                    VALUES (:u, :n, :t, :s, :r, :b) RETURNING id
                    """
                ),
                {"u": user_id, "n": name, "t": trade, "s": status, "r": reg_no, "b": business_id},
            ).scalar_one()
        else:
            sid = self.session.execute(
                sa.text(
                    """
                    INSERT INTO mech_shops(user_id, business_name, trade, onboarding_status, registration_number)
                    VALUES (:u, :n, :t, :s, :r) RETURNING id
                    """
                ),
                {"u": user_id, "n": name, "t": trade, "s": status, "r": reg_no},
            ).scalar_one()
        self.session.commit()
        return int(sid)

    def _add_business(self, user_id, name, is_archived=False):
        bid = self.session.execute(
            sa.text(
                """
                INSERT INTO protrade_business(user_id, business_name, is_archived)
                VALUES (:u, :n, :a) RETURNING id
                """
            ),
            {"u": user_id, "n": name, "a": is_archived},
        ).scalar_one()
        self.session.commit()
        return int(bid)

    def test_pre_migration_zero_downtime_fallback(self):
        from app.program_mechanic.pt_pricing import (
            business_identity_schema_ready,
            classify_pt_operator_portfolio,
        )

        self.assertFalse(business_identity_schema_ready(self.session))
        self._add_shop(11, "Apex Auto", trade="mechanic")
        self._add_shop(11, "Apex Auto", trade="carpentry")
        summary = classify_pt_operator_portfolio(11, session=self.session)
        # Never merges by similar name pre-migration
        self.assertEqual(summary["independent_client_count"], 2)
        self.assertEqual(summary["total_monthly_tokens"], Decimal("100.00"))
        self.assertTrue(all(c["client_key"].startswith("pt-shop:") for c in summary["clients"]))

    def test_migration_023_conservative_backfill_preserves_records_and_guards_downgrade(self):
        from app.program_mechanic.pt_pricing import business_identity_schema_ready

        # Seed two identically named shops + debtor + quote before migration
        s1 = self._add_shop(10, "Apex Auto", trade="mechanic", reg_no=None)
        s2 = self._add_shop(10, "Apex Auto", trade="carpentry", reg_no=None)
        self.session.execute(
            sa.text("INSERT INTO debtor(user_id, shop_id, name) VALUES (10, :s, 'Debtor One')"),
            {"s": s1},
        )
        self.session.execute(
            sa.text(
                "INSERT INTO protrade_boq_quotes(user_id, shop_id, trade, quote_number, client_name, grand_total) "
                "VALUES (10, :s, 'carpentry', 'Q-0001', 'Debtor One', 1500.00)"
            ),
            {"s": s2},
        )
        self.session.commit()

        mod = self._run_upgrade()
        self.assertTrue(business_identity_schema_ready(self.session))

        # Verify 1-to-1 conservative backfill: 2 distinct protrade_business rows (NOT merged by name!)
        b_ids = self.session.execute(
            sa.text("SELECT id, business_id FROM mech_shops ORDER BY id")
        ).all()
        self.assertEqual(len(b_ids), 2)
        self.assertIsNotNone(b_ids[0].business_id)
        self.assertIsNotNone(b_ids[1].business_id)
        self.assertNotEqual(b_ids[0].business_id, b_ids[1].business_id)

        # Existing debtor and quote preserved untouched
        self.assertEqual(self.session.execute(sa.text("SELECT COUNT(*) FROM debtor")).scalar(), 1)
        self.assertEqual(self.session.execute(sa.text("SELECT COUNT(*) FROM protrade_boq_quotes")).scalar(), 1)

        # Explicitly grouping both shops under 1 business blocks destructive downgrade
        self.session.execute(
            sa.text("UPDATE mech_shops SET business_id = :b WHERE id = :s"),
            {"b": b_ids[0].business_id, "s": s2},
        )
        self.session.commit()
        with self.assertRaisesRegex(RuntimeError, "Refusing downgrade"):
            self._run_downgrade(mod)

        # Unlinking back to 1-to-1 permits clean rollback without touching existing shops/debtors/quotes
        self.session.execute(
            sa.text("UPDATE mech_shops SET business_id = :b WHERE id = :s"),
            {"b": b_ids[1].business_id, "s": s2},
        )
        self.session.commit()
        self._run_downgrade(mod)
        self.assertFalse(business_identity_schema_ready(self.session))
        self.assertEqual(self.session.execute(sa.text("SELECT COUNT(*) FROM mech_shops")).scalar(), 2)
        self.assertEqual(self.session.execute(sa.text("SELECT COUNT(*) FROM debtor")).scalar(), 1)

    def test_independent_business_grouping_multi_trade_multi_branch_and_user_isolation(self):
        from app.program_mechanic.pt_pricing import (
            classify_pt_operator_portfolio,
            create_or_link_shop_business,
        )

        self._run_upgrade()
        # Business 1: 3 trades + 2 branches of same business -> STILL 1 Basic client (50 tokens)
        b1 = self._add_business(10, "ABC Contractors")
        s1 = self._add_shop(10, "ABC Carpentry (North)", trade="carpentry", business_id=b1)
        self._add_shop(10, "ABC Plumbing (North)", trade="plumbing", business_id=b1)
        self._add_shop(10, "ABC Carpentry (South)", trade="carpentry", business_id=b1)
        # Debtors of the business must NEVER count as subscription clients
        for i in range(5):
            self.session.execute(
                sa.text("INSERT INTO debtor(user_id, shop_id, name) VALUES (10, :s, :n)"),
                {"s": s1, "n": f"Shop Debtor {i}"},
            )

        # Business 2: similar name but separate independent business -> separate client!
        b2 = self._add_business(10, "ABC Contractors")
        self._add_shop(10, "ABC Contractors", trade="carpentry", business_id=b2)

        # Archived business excluded
        b_arch = self._add_business(10, "Closed Business", is_archived=True)
        self._add_shop(10, "Closed Business", trade="boq", business_id=b_arch)

        # Another user's business must stay strictly isolated
        b_other = self._add_business(11, "Other Operator Business")
        self._add_shop(11, "Other Operator Business", trade="boq", business_id=b_other)

        summary = classify_pt_operator_portfolio(10, session=self.session)
        self.assertEqual(summary["independent_client_count"], 2)
        self.assertEqual(summary["basic_client_count"], 2)
        self.assertEqual(summary["comprehensive_client_count"], 0)
        self.assertEqual(summary["total_monthly_tokens"], Decimal("100.00"))

        # Cross-user linking attempt rejected cleanly
        with self.assertRaises(LookupError):
            create_or_link_shop_business(
                user_id=10,
                shop_id=s1,
                business_name="Hijack",
                target_business_id=b_other,
                session=self.session,
            )

    def test_comprehensive_requires_active_boq_functionality_not_historical_boq_documents(self):
        from app.program_mechanic.pt_pricing import classify_pt_operator_portfolio

        self._run_upgrade()
        # Business A: active Carpentry shop + historical BOQ quote & BOQ section receipt,
        # plus an archived/draft BOQ shop -> NO active BOQ functionality -> MUST remain BASIC (50)!
        b_hist = self._add_business(10, "Historical BOQ Only Ltd")
        s_carp = self._add_shop(10, "Historical BOQ Only Ltd", trade="carpentry", status="active", business_id=b_hist)
        s_draft_boq = self._add_shop(10, "Historical BOQ Only Ltd", trade="boq", status="draft_setup", business_id=b_hist)
        self.session.execute(
            sa.text(
                "INSERT INTO protrade_boq_quotes(user_id, shop_id, trade, quote_number, client_name, grand_total) "
                "VALUES (10, :s, 'boq', 'Q-HIST-1', 'Past Client', 25000.00)"
            ),
            {"s": s_carp},
        )
        self.session.execute(
            sa.text(
                "INSERT INTO protrade_document(user_id, shop_id, document_key, kind, tokens) "
                "VALUES (10, :s, 'boq-section:1:abc', 'boq_section', 25)"
            ),
            {"s": s_draft_boq},
        )
        self.session.commit()

        s_before = classify_pt_operator_portfolio(10, session=self.session)
        self.assertEqual(s_before["independent_client_count"], 1)
        self.assertEqual(s_before["basic_client_count"], 1)
        self.assertEqual(s_before["comprehensive_client_count"], 0)
        self.assertEqual(s_before["clients"][0]["tier"], "basic")
        self.assertFalse(s_before["clients"][0]["has_active_boq"])
        self.assertEqual(s_before["total_monthly_tokens"], Decimal("50.00"))

        # Activating BOQ functionality on that business upgrades it to Comprehensive (75) — still 1 client!
        self.session.execute(
            sa.text("UPDATE mech_shops SET onboarding_status = 'active' WHERE id = :s"),
            {"s": s_draft_boq},
        )
        self.session.commit()

        s_after = classify_pt_operator_portfolio(10, session=self.session)
        self.assertEqual(s_after["independent_client_count"], 1)
        self.assertEqual(s_after["basic_client_count"], 0)
        self.assertEqual(s_after["comprehensive_client_count"], 1)
        self.assertEqual(s_after["clients"][0]["tier"], "comprehensive")
        self.assertTrue(s_after["clients"][0]["has_active_boq"])
        self.assertEqual(s_after["total_monthly_tokens"], Decimal("75.00"))

    def test_all_seven_franchisee_verification_examples_and_ordinary_user_no_discount(self):
        from app.program_mechanic.pt_pricing import classify_pt_operator_portfolio

        self._run_upgrade()
        self._make_franchisee(user_id=10, status="Approved", suspended=False, pt_enabled=True)

        cases = [
            # (basic_count, comprehensive_count, expected_std, expected_franchisee, expected_discount_pct)
            (1, 0, Decimal("50.00"), Decimal("50.00"), 0),
            (2, 0, Decimal("100.00"), Decimal("100.00"), 0),
            (3, 0, Decimal("150.00"), Decimal("75.00"), 50),
            (2, 1, Decimal("175.00"), Decimal("87.50"), 50),
            (0, 3, Decimal("225.00"), Decimal("112.50"), 50),
            (4, 0, Decimal("200.00"), Decimal("100.00"), 50),
            (100, 0, Decimal("5000.00"), Decimal("2500.00"), 50),
        ]

        for basic_n, comp_n, exp_std, exp_ait, exp_pct in cases:
            with self.subTest(basic=basic_n, comprehensive=comp_n):
                self.session.execute(sa.text("DELETE FROM mech_shops WHERE user_id IN (10, 11)"))
                self.session.execute(sa.text("DELETE FROM protrade_business WHERE user_id IN (10, 11)"))
                self.session.commit()
                for uid in (10, 11):
                    for i in range(basic_n):
                        b = self._add_business(uid, f"Basic Biz {i:03d}")
                        self._add_shop(uid, f"Basic Biz {i:03d}", trade="carpentry", business_id=b)
                    for j in range(comp_n):
                        b = self._add_business(uid, f"Comp Biz {j:03d}")
                        self._add_shop(uid, f"Comp Biz {j:03d}", trade="boq", business_id=b)

                # Eligible Franchisee (user 10)
                fr = classify_pt_operator_portfolio(10, session=self.session)
                self.assertEqual(fr["independent_client_count"], basic_n + comp_n)
                self.assertEqual(fr["combined_standard_tariff"], exp_std)
                self.assertEqual(fr["total_monthly_tokens"], exp_ait)
                self.assertEqual(fr["commercial_discount_pct"], exp_pct)
                self.assertEqual(
                    sum((c["ait_charge"] for c in fr["clients"]), Decimal("0.00")),
                    exp_ait,
                )

                # Ordinary user (user 11) ALWAYS pays 100% regardless of client count
                ord_res = classify_pt_operator_portfolio(11, session=self.session)
                self.assertFalse(ord_res["qualifies_for_commercial"])
                self.assertEqual(ord_res["combined_standard_tariff"], exp_std)
                self.assertEqual(ord_res["total_monthly_tokens"], exp_std)
                self.assertEqual(ord_res["commercial_discount_pct"], 0)

    def test_suspended_or_disabled_franchisee_receives_no_discount_and_admin_tariffs_override(self):
        from app.program_mechanic.pt_pricing import classify_pt_operator_portfolio

        self._run_upgrade()
        for i in range(3):
            b = self._add_business(10, f"Client {i}")
            self._add_shop(10, f"Client {i}", trade="plumbing", business_id=b)

        # Suspended Franchisee -> 0% discount
        self._make_franchisee(user_id=10, status="Approved", suspended=True, pt_enabled=True)
        res = classify_pt_operator_portfolio(10, session=self.session)
        self.assertFalse(res["qualifies_for_commercial"])
        self.assertEqual(res["total_monthly_tokens"], Decimal("150.00"))

        # Active Franchisee but PT franchise programme disabled -> 0% discount
        self._make_franchisee(user_id=10, status="Approved", suspended=False, pt_enabled=False)
        res = classify_pt_operator_portfolio(10, session=self.session)
        self.assertFalse(res["qualifies_for_commercial"])
        self.assertEqual(res["total_monthly_tokens"], Decimal("150.00"))

        # Re-enable PT franchisee + custom Admin tariff (40% discount, threshold 3, Basic 60)
        self._make_franchisee(user_id=10, status="Approved", suspended=False, pt_enabled=True)
        for action, cost in (
            ("pt_basic_monthly_tokens", 60),
            ("pt_commercial_qualifying_clients", 3),
            ("pt_commercial_discount_pct", 40),
        ):
            self.session.execute(
                sa.text(
                    "INSERT INTO universal_token_tariff(program_slug, action_name, base_token_cost) "
                    "VALUES ('mechanic', :a, :c)"
                ),
                {"a": action, "c": cost},
            )
        self.session.commit()
        res = classify_pt_operator_portfolio(10, session=self.session)
        self.assertTrue(res["qualifies_for_commercial"])
        self.assertEqual(res["combined_standard_tariff"], Decimal("180.00"))
        self.assertEqual(res["total_monthly_tokens"], Decimal("108.00"))
        self.assertEqual(res["commercial_discount_pct"], 40)

    def test_database_level_composite_fk_blocks_cross_user_business_linking(self):
        from sqlalchemy.exc import IntegrityError

        self._run_upgrade()
        b_user10 = self._add_business(10, "User 10 Business")
        b_user11 = self._add_business(11, "User 11 Business")
        s_user10 = self._add_shop(10, "User 10 Shop", trade="carpentry", business_id=b_user10)

        # Direct SQL cross-user UPDATE must be rejected by PostgreSQL composite FK
        with self.assertRaises(IntegrityError):
            self.session.execute(
                sa.text("UPDATE mech_shops SET business_id = :other_b WHERE id = :sid"),
                {"other_b": b_user11, "sid": s_user10},
            )
            self.session.commit()
        self.session.rollback()

        # Direct SQL cross-user INSERT must also be rejected by PostgreSQL composite FK
        with self.assertRaises(IntegrityError):
            self.session.execute(
                sa.text(
                    "INSERT INTO mech_shops(user_id, business_name, trade, onboarding_status, business_id) "
                    "VALUES (10, 'Cross User Shop', 'plumbing', 'active', :other_b)"
                ),
                {"other_b": b_user11},
            )
            self.session.commit()
        self.session.rollback()

        # Deleting a referenced protrade_business must be rejected (ON DELETE RESTRICT)
        with self.assertRaises(IntegrityError):
            self.session.execute(
                sa.text("DELETE FROM protrade_business WHERE id = :b"),
                {"b": b_user10},
            )
            self.session.commit()
        self.session.rollback()

        # Nullable business_id remains valid under PostgreSQL MATCH SIMPLE
        null_shop_id = self._add_shop(10, "Unlinked Shop", trade="painting", business_id=None)
        self.assertIsNone(
            self.session.execute(
                sa.text("SELECT business_id FROM mech_shops WHERE id = :sid"),
                {"sid": null_shop_id},
            ).scalar()
        )

    def test_migration_upgrade_guarded_downgrade_and_reupgrade_cycle(self):
        from app.program_mechanic.pt_pricing import business_identity_schema_ready

        s1 = self._add_shop(10, "Cycle Shop A", trade="mechanic")
        s2 = self._add_shop(10, "Cycle Shop B", trade="plumbing")
        self.session.execute(
            sa.text("INSERT INTO debtor(user_id, shop_id, name) VALUES (10, :s, 'Cycle Debtor')"),
            {"s": s1},
        )
        self.session.commit()

        # 1) Upgrade
        mod = self._run_upgrade()
        self.assertTrue(business_identity_schema_ready(self.session))
        insp = sa.inspect(self.conn)
        fk_names = {fk["name"] for fk in insp.get_foreign_keys("mech_shops")}
        uq_names = {uq["name"] for uq in insp.get_unique_constraints("protrade_business")}
        self.assertIn("fk_mech_shops_business_same_user", fk_names)
        self.assertIn("uq_protrade_business_id_user", uq_names)

        # 2) Downgrade (1-to-1 ungrouped shops -> allowed)
        self._run_downgrade(mod)
        self.assertFalse(business_identity_schema_ready(self.session))
        self.assertEqual(self.session.execute(sa.text("SELECT COUNT(*) FROM mech_shops")).scalar(), 2)
        self.assertEqual(self.session.execute(sa.text("SELECT COUNT(*) FROM debtor")).scalar(), 1)

        # 3) Re-upgrade (must cleanly recreate table, composite FK, and 1-to-1 backfill)
        self._run_upgrade()
        self.assertTrue(business_identity_schema_ready(self.session))
        b_rows = self.session.execute(
            sa.text("SELECT id, business_id FROM mech_shops ORDER BY id")
        ).all()
        self.assertEqual(len(b_rows), 2)
        self.assertNotEqual(b_rows[0].business_id, b_rows[1].business_id)
        self.assertEqual(self.session.execute(sa.text("SELECT COUNT(*) FROM debtor")).scalar(), 1)

    def test_controlled_regrouping_of_existing_shops_preserves_records_and_updates_client_count(self):
        from app.program_mechanic.pt_pricing import (
            classify_pt_operator_portfolio,
            create_or_link_shop_business,
        )

        # Seed two existing shops with debtors & quotes before migration
        s1 = self._add_shop(10, "North Branch Auto", trade="mechanic")
        s2 = self._add_shop(10, "South Branch Carpentry", trade="carpentry")
        self.session.execute(
            sa.text("INSERT INTO debtor(user_id, shop_id, name) VALUES (10, :s1, 'Debtor North'), (10, :s2, 'Debtor South')"),
            {"s1": s1, "s2": s2},
        )
        self.session.execute(
            sa.text(
                "INSERT INTO protrade_boq_quotes(user_id, shop_id, trade, quote_number, client_name, grand_total) "
                "VALUES (10, :s2, 'carpentry', 'Q-REGROUP-1', 'Debtor South', 4200.00)"
            ),
            {"s2": s2},
        )
        self.session.commit()

        # Pre-migration: 2 standalone clients
        pre = classify_pt_operator_portfolio(10, session=self.session)
        self.assertEqual(pre["independent_client_count"], 2)
        self.session.commit()

        # Post-migration conservative 1-to-1 backfill: still 2 independent clients
        self._run_upgrade()
        post_backfill = classify_pt_operator_portfolio(10, session=self.session)
        self.assertEqual(post_backfill["independent_client_count"], 2)

        b1_id = self.session.execute(
            sa.text("SELECT business_id FROM mech_shops WHERE id = :s"), {"s": s1}
        ).scalar_one()

        # Controlled regrouping: explicitly link s2 under s1's independent business
        linked_id = create_or_link_shop_business(
            user_id=10,
            shop_id=s2,
            business_name="South Branch Carpentry",
            target_business_id=int(b1_id),
            session=self.session,
        )
        self.session.commit()
        self.assertEqual(linked_id, int(b1_id))

        grouped = classify_pt_operator_portfolio(10, session=self.session)
        self.assertEqual(grouped["independent_client_count"], 1)
        self.assertEqual(grouped["total_monthly_tokens"], Decimal("50.00"))
        # Debtors and quotes preserved untouched on their shops
        self.assertEqual(self.session.execute(sa.text("SELECT COUNT(*) FROM debtor")).scalar(), 2)
        self.assertEqual(
            self.session.execute(
                sa.text("SELECT grand_total FROM protrade_boq_quotes WHERE quote_number = 'Q-REGROUP-1'")
            ).scalar_one(),
            Decimal("4200.00"),
        )

        # Controlled ungrouping: split s2 back into its own new independent business
        split_id = create_or_link_shop_business(
            user_id=10,
            shop_id=s2,
            business_name="Independent South Carpentry",
            target_business_id=None,
            create_new_business=True,
            session=self.session,
        )
        self.session.commit()
        self.assertNotEqual(split_id, int(b1_id))
        ungrouped = classify_pt_operator_portfolio(10, session=self.session)
        self.assertEqual(ungrouped["independent_client_count"], 2)
        self.assertEqual(ungrouped["total_monthly_tokens"], Decimal("100.00"))


if __name__ == "__main__":
    unittest.main()
