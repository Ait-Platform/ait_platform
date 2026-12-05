"""Focused verification for Alembic migration geo_ref_002 and international property country persistence.

Covers all Section 4 verification criteria on guarded local TEMP PostgreSQL:
1. Migration geo_ref_002 upgrade & downgrade on existing geo_reference branch (down_revision=geo_ref_001).
2. Existing property backfill through municipality -> province -> country_code (properties 26 & 27 -> ZA;
   unassigned property stays NULL and is never inferred from manager enrolment or session).
3. FK constraint (ref_country_currency.alpha2 ON DELETE RESTRICT) and index ix_bil_property_country_code.
4. Default new property capture to user's enrolled country (BW / ZA).
5. South African and Botswana property creation, multi-country properties under one manager, and editing.
6. Prevention of inconsistent country, province, and municipality combinations on Create & Edit.
7. Permanent country persistence across fresh sessions regardless of session country_code.
8. Manager/property isolation.
9. Existing eThekwini automated utilities and manual utility charge posting for Botswana/unsupported properties.
"""
import os
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from dotenv import dotenv_values
from flask import Flask, g
from flask_login import LoginManager
from lxml import html as lxml_html
from sqlalchemy import inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.pool import StaticPool

ROOT = Path(__file__).resolve().parents[1]


class GeoRef002Tests(unittest.TestCase):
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
        from app.auth.routes import auth_bp
        from app.bridge.routes import bridge_bp
        from app.modes.routes import modes_bp
        from app.payments.routes import payment_bp
        from app.program_billing.routes import billing_bp
        from app.models.auth import User
        import app.program_billing.property_management  # noqa: F401

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "app" / "static"),
        )
        app.config.update(
            SECRET_KEY="test-secret-geo-ref-002",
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

        app.url_build_error_handlers.append(lambda err, ep, vals: f"/stub/{ep}")

        @app.context_processor
        def _inject_template_helpers():
            return {
                "csrf_token": lambda: "test-csrf",
                "has_endpoint": lambda ep: ep in app.view_functions,
                "active_mode": None,
                "now": lambda: datetime.now(timezone.utc),
            }

        @app.route("/welcome", endpoint="public_bp.welcome")
        def _welcome():
            return "welcome"

        app.register_blueprint(auth_bp)
        app.register_blueprint(bridge_bp)
        app.register_blueprint(modes_bp)
        app.register_blueprint(payment_bp)
        app.register_blueprint(billing_bp)
        return app

    def _alembic_cfg(self):
        from app.extensions import db
        cfg = AlembicConfig(str(ROOT / "migrations" / "alembic.ini"))
        cfg.set_main_option("script_location", str(ROOT / "migrations"))
        cfg.attributes["connection"] = db.session.connection()
        return cfg

    def setUp(self):
        from app.extensions import db

        self.app = self._build_app()
        self.ctx = self.app.app_context()
        self.ctx.push()

        tables_to_clone = [
            "user",
            "auth_subject",
            "auth_approved_admin",
            "auth_subject_admin",
            "crm_practice_user",
            "user_enrollment",
            "ref_country_currency",
            "subject_country_price",
            "ait_token_wallet",
            "ait_token_transaction",
            "universal_token_tariff",
            "universal_signup_bonus",
            "bil_platform_settings",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_muni_account",
            "bil_meter",
            "bil_meter_reading",
            "bil_consumption",
            "bil_municipal_payment",
            "bil_tenant",
            "bil_lease",
            "bil_tenant_ledger",
            "bil_bank_detail",
            "bil_pm_test_record",
        ]
        for tbl in tables_to_clone:
            exists = db.session.execute(text("SELECT to_regclass(:t)"), {"t": f"public.{tbl}"}).scalar()
            if not exists:
                continue
            db.session.execute(
                text(f'CREATE TEMP TABLE "{tbl}" (LIKE public."{tbl}" INCLUDING DEFAULTS INCLUDING CONSTRAINTS)')
            )
            has_id = db.session.execute(
                text(
                    "SELECT data_type FROM information_schema.columns "
                    "WHERE table_schema = 'public' AND table_name = :t AND column_name = 'id'"
                ),
                {"t": tbl},
            ).scalar()
            if has_id in ("integer", "bigint", "smallint"):
                seq = f"tmp_g2_{tbl}_id_seq"
                db.session.execute(text(f'CREATE TEMP SEQUENCE "{seq}"'))
                db.session.execute(
                    text(f'''ALTER TABLE pg_temp."{tbl}" ALTER COLUMN id SET DEFAULT nextval('pg_temp."{seq}"')''')
                )
                db.session.execute(text(f'ALTER TABLE pg_temp."{tbl}" ADD PRIMARY KEY (id)'))
            if tbl == "ref_country_currency":
                db.session.execute(text('ALTER TABLE pg_temp."ref_country_currency" ADD PRIMARY KEY (alpha2)'))
            if tbl == "user_enrollment":
                db.session.execute(text('ALTER TABLE pg_temp."user_enrollment" ADD UNIQUE (user_id, subject_id)'))

        db.session.execute(text("""
            CREATE TEMP TABLE IF NOT EXISTS bil_lease_draft (
                id SERIAL PRIMARY KEY,
                property_id INTEGER,
                manager_id INTEGER,
                status VARCHAR(50),
                items JSONB,
                updated_at TIMESTAMP
            );
            CREATE TEMP TABLE IF NOT EXISTS bil_statement_finalisation (
                id SERIAL PRIMARY KEY,
                property_id INTEGER,
                tenant_id INTEGER,
                period_start DATE,
                period_end DATE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            ALTER TABLE pg_temp.bil_tenant
              ADD COLUMN IF NOT EXISTS manager_id INTEGER,
              ADD COLUMN IF NOT EXISTS notes TEXT;
            ALTER TABLE pg_temp.bil_tenant_ledger
              ALTER COLUMN amount TYPE NUMERIC(12, 2),
              ALTER COLUMN ref TYPE VARCHAR(100),
              ADD COLUMN IF NOT EXISTS posting_key VARCHAR(64),
              ADD COLUMN IF NOT EXISTS posting_hash VARCHAR(64),
              ADD COLUMN IF NOT EXISTS posting_notes TEXT,
              ADD COLUMN IF NOT EXISTS correction_of INTEGER,
              ADD COLUMN IF NOT EXISTS correction_role VARCHAR(32),
              ADD COLUMN IF NOT EXISTS corrected_at TIMESTAMP;
        """))
        db.session.execute(text("CREATE TEMP SEQUENCE pm_ledger_debit_ref_seq START WITH 1 INCREMENT BY 1 MAXVALUE 9999"))
        db.session.execute(text("CREATE TEMP SEQUENCE pm_ledger_credit_ref_seq START WITH 1 INCREMENT BY 1 MAXVALUE 9999"))
        db.session.execute(text("CREATE UNIQUE INDEX uq_pm_ledger_posting_key ON pg_temp.bil_tenant_ledger (posting_key) WHERE posting_key IS NOT NULL"))
        db.session.execute(text("CREATE UNIQUE INDEX uq_pm_ledger_opening ON pg_temp.bil_tenant_ledger (tenant_id) WHERE kind = 'opening_balance'"))
        db.session.execute(text("CREATE UNIQUE INDEX uq_pm_ledger_dc_ref ON pg_temp.bil_tenant_ledger (ref) WHERE ref IS NOT NULL"))

        # Start strictly pre-geo_ref_001 so we exercise geo_ref_001 -> geo_ref_002 cleanly
        db.session.execute(text("ALTER TABLE pg_temp.bil_property DROP COLUMN IF EXISTS country_code"))
        db.session.execute(text("ALTER TABLE pg_temp.bil_property DROP COLUMN IF EXISTS municipality_id"))

        db.session.execute(text("SET search_path TO pg_temp;"))
        db.session.execute(text("""
            INSERT INTO pg_temp.auth_subject
            SELECT * FROM public.auth_subject WHERE lower(slug) IN ('billing', 'budget');

            INSERT INTO pg_temp.ref_country_currency
            SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA', 'BW', 'GB', 'IN');

            INSERT INTO pg_temp.universal_signup_bonus (program_slug, bonus_tokens) VALUES ('billing', 50);
            INSERT INTO pg_temp.universal_token_tariff (program_slug, action_name, base_token_cost)
            VALUES
              ('billing', 'pm_basic_monthly_tokens', 50),
              ('billing', 'pm_comprehensive_monthly_tokens', 75),
              ('billing', 'pm_commercial_additional_rate_pct', 50),
              ('billing', 'pm_minimum_topup_tokens', 50);
        """))
        db.session.commit()

        # Apply geo_ref_001 first (matching live production state prior to geo_ref_002)
        alembic_command.upgrade(self._alembic_cfg(), "geo_ref_001")
        db.session.commit()

    def tearDown(self):
        from app.extensions import db
        db.session.rollback()
        db.session.remove()
        db.engine.dispose()
        self.ctx.pop()

    def test_1_geo_ref_002_upgrade_backfill_constraints_and_downgrade(self):
        from app.extensions import db

        # Seed a manager with an enrolled country ('ZA') and three pre-geo_ref_002 properties:
        # - Properties 26 & 27 assigned to eThekwini (mirroring live production)
        # - Property 99 unassigned (municipality_id = NULL) — MUST NOT be inferred from manager's ZA enrolment
        mgr_id = db.session.execute(
            text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (\'prod.sim@example.com\', \'Prod Mgr\', \'h\', 1) RETURNING id')
        ).scalar()
        subj_id = db.session.execute(text("SELECT id FROM auth_subject WHERE lower(slug) = 'billing'")).scalar()
        db.session.execute(
            text("INSERT INTO user_enrollment (user_id, subject_id, country_code, local_currency, status) VALUES (:u, :s, 'ZA', 'ZAR', 'active')"),
            {"u": mgr_id, "s": subj_id},
        )
        eth_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'ETH'")).scalar()
        db.session.execute(
            text("""
                INSERT INTO bil_property (id, name, manager_id, is_archived, onboarding_status, municipality_id)
                VALUES
                  (26, 'Prod Property 26', :u, false, 'completed', :eth),
                  (27, 'Prod Property 27', :u, false, 'completed', :eth),
                  (99, 'Unassigned Legacy Property', :u, false, 'completed', NULL)
            """),
            {"u": mgr_id, "eth": eth_id},
        )
        db.session.execute(text("SELECT setval('pg_temp.tmp_g2_bil_property_id_seq', 100)"))
        db.session.commit()

        # 1) Upgrade geo_ref_001 -> geo_ref_002
        alembic_command.upgrade(self._alembic_cfg(), "geo_ref_002")
        db.session.commit()

        # Verify column, FK (ON DELETE RESTRICT), and index
        insp = inspect(db.session.connection())
        pg_temp_schema = db.session.execute(text("SELECT current_schema()")).scalar()
        cols = {c["name"]: c for c in insp.get_columns("bil_property", schema=pg_temp_schema)}
        self.assertIn("country_code", cols)
        self.assertTrue(cols["country_code"]["nullable"])
        self.assertEqual(getattr(cols["country_code"]["type"], "length", None), 2)

        fks = {fk["name"]: fk for fk in insp.get_foreign_keys("bil_property", schema=pg_temp_schema)}
        self.assertIn("fk_bil_property_country_code", fks)
        self.assertEqual(fks["fk_bil_property_country_code"]["referred_table"], "ref_country_currency")
        self.assertEqual(fks["fk_bil_property_country_code"]["referred_columns"], ["alpha2"])
        self.assertEqual(fks["fk_bil_property_country_code"]["options"].get("ondelete"), "RESTRICT")

        idxs = {ix["name"]: ix for ix in insp.get_indexes("bil_property", schema=pg_temp_schema)}
        self.assertIn("ix_bil_property_country_code", idxs)
        self.assertEqual(idxs["ix_bil_property_country_code"]["column_names"], ["country_code"])

        # Verify backfill: 26 & 27 -> 'ZA', 99 -> NULL (NOT inferred from manager's ZA enrolment!)
        rows = dict(
            db.session.execute(text("SELECT id, country_code FROM bil_property WHERE id IN (26, 27, 99)")).all()
        )
        self.assertEqual(rows, {26: "ZA", 27: "ZA", 99: None})

        # Verify FK rejects invalid country code
        with self.assertRaises(IntegrityError):
            with db.session.begin_nested():
                db.session.execute(
                    text("UPDATE bil_property SET country_code = 'XX' WHERE id = 99")
                )

        # 2) Downgrade geo_ref_002 -> geo_ref_001 preserves all existing properties & municipality_id
        alembic_command.downgrade(self._alembic_cfg(), "geo_ref_001")
        db.session.commit()

        insp_down = inspect(db.session.connection())
        cols_down = {c["name"] for c in insp_down.get_columns("bil_property", schema=pg_temp_schema)}
        self.assertNotIn("country_code", cols_down)
        self.assertIn("municipality_id", cols_down)
        preserved = dict(
            db.session.execute(text("SELECT id, municipality_id FROM bil_property WHERE id IN (26, 27, 99)")).all()
        )
        self.assertEqual(preserved, {26: eth_id, 27: eth_id, 99: None})

        # 3) Re-upgrade geo_ref_002 idempotently
        alembic_command.upgrade(self._alembic_cfg(), "geo_ref_002")
        db.session.commit()
        rows_again = dict(
            db.session.execute(text("SELECT id, country_code FROM bil_property WHERE id IN (26, 27, 99)")).all()
        )
        self.assertEqual(rows_again, {26: "ZA", 27: "ZA", 99: None})

    def test_2_international_property_crud_consistency_persistence_isolation_and_utilities(self):
        from app.extensions import db
        from app.program_billing.pm_pricing import classify_manager_portfolio

        alembic_command.upgrade(self._alembic_cfg(), "geo_ref_002")
        db.session.commit()

        subj_id = db.session.execute(text("SELECT id FROM auth_subject WHERE lower(slug) = 'billing'")).scalar()
        kzn_id = db.session.execute(text("SELECT id FROM ref_province WHERE short_code = 'KZN'")).scalar()
        wc_id = db.session.execute(text("SELECT id FROM ref_province WHERE short_code = 'WC'")).scalar()
        eth_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'ETH'")).scalar()
        cpt_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'CPT'")).scalar()
        dc29_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'DC29'")).scalar()

        # Create Manager A (enrolled in Botswana BW) and Manager B (enrolled in South Africa ZA)
        mgr_a = db.session.execute(
            text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (\'bw.owner@example.com\', \'BW Owner\', \'h\', 1) RETURNING id')
        ).scalar()
        mgr_b = db.session.execute(
            text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (\'za.owner@example.com\', \'ZA Owner\', \'h\', 1) RETURNING id')
        ).scalar()
        db.session.execute(
            text("""
                INSERT INTO user_enrollment (user_id, subject_id, country_code, local_currency, status)
                VALUES (:a, :s, 'BW', 'BWP', 'active'), (:b, :s, 'ZA', 'ZAR', 'active')
            """),
            {"a": mgr_a, "b": mgr_b, "s": subj_id},
        )
        db.session.commit()

        def _client_for(uid, email, session_cc=None):
            g.pop("_login_user", None)
            c = self.app.test_client()
            with c.session_transaction() as sess:
                sess["_user_id"] = str(uid)
                sess["user_id"] = int(uid)
                sess["email"] = email
                if session_cc is not None:
                    sess["country_code"] = session_cc
            return c

        # 1) Manager A (enrolled BW): Create Property defaults Country to BW
        client_a = _client_for(mgr_a, "bw.owner@example.com", session_cc="BW")
        po_a = client_a.get("/billing/property-owner")
        self.assertEqual(po_a.status_code, 200)
        po_doc = lxml_html.fromstring(po_a.get_data(as_text=True))
        self.assertEqual(po_doc.xpath("//select[@id='property-country']/option[@selected]/@value"), ["BW"])

        # Inconsistent combination rejected: BW + SA province/municipality -> 400
        bad_combo = client_a.post(
            "/billing/property-owner",
            data={"country_code": "BW", "province_id": str(kzn_id), "municipality_id": str(eth_id), "property_name": "Inconsistent BW"},
        )
        self.assertEqual(bad_combo.status_code, 400)
        self.assertIn("cannot be assigned", bad_combo.get_data(as_text=True).lower())

        # Create valid Botswana property -> persists country_code='BW', municipality_id=NULL
        ok_bw = client_a.post(
            "/billing/property-owner",
            data={"country_code": "BW", "property_name": "Gaborone Heights"},
            follow_redirects=False,
        )
        self.assertEqual(ok_bw.status_code, 302)
        bw_pid = db.session.execute(
            text("SELECT id FROM bil_property WHERE manager_id = :u AND name = 'Gaborone Heights'"),
            {"u": mgr_a},
        ).scalar()
        bw_row = db.session.execute(
            text("SELECT country_code, municipality_id FROM bil_property WHERE id = :p"),
            {"p": bw_pid},
        ).mappings().first()
        self.assertEqual((bw_row["country_code"], bw_row["municipality_id"]), ("BW", None))

        # Same Manager A also creates a South African eThekwini property (multi-country under one manager!)
        ok_sa_under_a = client_a.post(
            "/billing/property-owner",
            data={"country_code": "ZA", "province_id": str(kzn_id), "municipality_id": str(eth_id), "property_name": "Umhlanga View"},
            follow_redirects=False,
        )
        self.assertEqual(ok_sa_under_a.status_code, 302)
        sa_pid = db.session.execute(
            text("SELECT id FROM bil_property WHERE manager_id = :u AND name = 'Umhlanga View'"),
            {"u": mgr_a},
        ).scalar()
        sa_row = db.session.execute(
            text("SELECT country_code, municipality_id FROM bil_property WHERE id = :p"),
            {"p": sa_pid},
        ).mappings().first()
        self.assertEqual((sa_row["country_code"], sa_row["municipality_id"]), ("ZA", eth_id))

        # Inconsistent SA combinations rejected: District (DC29) & cross-province (WC + ETH)
        self.assertEqual(
            client_a.post(
                "/billing/property-owner",
                data={"country_code": "ZA", "province_id": str(kzn_id), "municipality_id": str(dc29_id), "property_name": "Bad DC"},
            ).status_code,
            400,
        )
        self.assertEqual(
            client_a.post(
                "/billing/property-owner",
                data={"country_code": "ZA", "province_id": str(wc_id), "municipality_id": str(eth_id), "property_name": "Bad CrossProv"},
            ).status_code,
            400,
        )

        # 2) Permanent country persistence across a FRESH session with opposite session country_code ('ZA')
        fresh_a = _client_for(mgr_a, "bw.owner@example.com", session_cc="ZA")
        edit_bw = fresh_a.get(f"/billing/property-owner/{bw_pid}/edit")
        self.assertEqual(edit_bw.status_code, 200)
        edit_bw_doc = lxml_html.fromstring(edit_bw.get_data(as_text=True))
        self.assertEqual(edit_bw_doc.xpath("//select[@id='edit-country']/option[@selected]/@value"), ["BW"])

        # Property Register shows both Botswana and eThekwini, KwaZulu-Natal, South Africa accurately
        reg_html = fresh_a.get("/billing/property-owner").get_data(as_text=True)
        self.assertIn("Botswana", reg_html)
        self.assertIn("eThekwini", reg_html)

        # 3) Editing: reject inconsistent BW + CPT on edit, then edit BW -> ZA/CPT, then edit ZA/CPT -> GB (clears municipality_id)
        self.assertEqual(
            fresh_a.post(
                f"/billing/property-owner/{bw_pid}/edit",
                data={"country_code": "BW", "province_id": str(wc_id), "municipality_id": str(cpt_id), "property_name": "Gaborone Heights", "active": "on"},
            ).status_code,
            400,
        )
        edit_to_cpt = fresh_a.post(
            f"/billing/property-owner/{bw_pid}/edit",
            data={"country_code": "ZA", "province_id": str(wc_id), "municipality_id": str(cpt_id), "property_name": "Cape Annex", "active": "on"},
            follow_redirects=False,
        )
        self.assertEqual(edit_to_cpt.status_code, 302)
        row_cpt = db.session.execute(
            text("SELECT country_code, municipality_id, name FROM bil_property WHERE id = :p"),
            {"p": bw_pid},
        ).mappings().first()
        self.assertEqual((row_cpt["country_code"], row_cpt["municipality_id"], row_cpt["name"]), ("ZA", cpt_id, "Cape Annex"))

        edit_back_bw = fresh_a.post(
            f"/billing/property-owner/{bw_pid}/edit",
            data={"country_code": "BW", "province_id": "", "municipality_id": "", "property_name": "Gaborone Heights", "active": "on"},
            follow_redirects=False,
        )
        self.assertEqual(edit_back_bw.status_code, 302)
        row_bw2 = db.session.execute(
            text("SELECT country_code, municipality_id FROM bil_property WHERE id = :p"),
            {"p": bw_pid},
        ).mappings().first()
        self.assertEqual((row_bw2["country_code"], row_bw2["municipality_id"]), ("BW", None))

        # 4) Utilities Hub: eThekwini retains automated utilities; Botswana displays Botswana, blocks automated & posts manual charge
        util_sa = fresh_a.get(f"/billing/utilities?property_id={sa_pid}")
        self.assertEqual(util_sa.status_code, 200)
        util_sa_html = util_sa.get_data(as_text=True)
        self.assertIn("Reconciliation", util_sa_html)
        self.assertNotIn("utilities-manual-charge-card", util_sa_html)

        bw_tid = db.session.execute(
            text("""
                INSERT INTO bil_tenant (name, email, phone, property_id, manager_id, rent_includes_metro)
                VALUES ('Kabo Kgosi', 'kabo@example.com', '0722223333', :p, :u, 0)
                RETURNING id
            """),
            {"p": bw_pid, "u": mgr_a},
        ).scalar()
        db.session.commit()

        util_bw = fresh_a.get(f"/billing/utilities?property_id={bw_pid}")
        self.assertEqual(util_bw.status_code, 200)
        util_bw_html = util_bw.get_data(as_text=True)
        self.assertIn("Botswana", util_bw_html)
        self.assertIn("utilities-manual-charge-card", util_bw_html)
        self.assertEqual(fresh_a.get(f"/billing/utilities/{bw_pid}/consumption/2026-12").status_code, 400)

        u_doc = lxml_html.fromstring(util_bw_html)
        pkey = u_doc.xpath(f"//input[@name='posting_key_{bw_tid}']/@value")[0]
        post_manual = fresh_a.post(
            f"/billing/utilities?property_id={bw_pid}",
            data={
                "property_id": str(bw_pid),
                "billing_month": "2026-12",
                "action": "post_manual_utility",
                "tenant_id": str(bw_tid),
                f"posting_key_{bw_tid}": pkey,
                "txn_date": "2026-12-05",
                "description": "Electricity Charges",
                "amount": "275.50",
            },
            follow_redirects=False,
        )
        self.assertEqual(post_manual.status_code, 302)
        lrow = db.session.execute(
            text("SELECT description, amount, ref FROM bil_tenant_ledger WHERE tenant_id = :t"),
            {"t": bw_tid},
        ).mappings().first()
        self.assertEqual(lrow["description"], "Electricity Charges")
        self.assertEqual(Decimal(str(lrow["amount"])), Decimal("275.50"))
        self.assertTrue(str(lrow["ref"]).startswith("D"))
        # Neither property has meters/accounts -> Manager A stays Basic/Commercial Basic (not Comprehensive)
        summary_a = classify_manager_portfolio(mgr_a, session=db.session, currency_code="BWP")
        self.assertTrue(all(not c["uses_utilities"] for c in summary_a["clients"]))

        # 5) Manager isolation: Manager B cannot access or edit Manager A's Botswana or SA property
        client_b = _client_for(mgr_b, "za.owner@example.com", session_cc="ZA")
        self.assertEqual(client_b.get(f"/billing/property-owner/{bw_pid}/edit").status_code, 404)
        self.assertEqual(client_b.get(f"/billing/property-owner/{sa_pid}/edit").status_code, 404)
        self.assertIn(client_b.get(f"/billing/utilities?property_id={bw_pid}").status_code, (403, 404))


if __name__ == "__main__":
    unittest.main()
