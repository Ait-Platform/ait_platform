"""Focused verification for AIT Global Geographical Reference Architecture.

Covers:
1. Reference data integrity (9 ZA provinces, 257 active MDB municipalities: 8 metro, 44 district, 205 local).
2. Country -> Province -> Municipality -> Property relationships & billing engine verification safeguard.
3. Dependent province -> municipality API/dropdown (excludes District municipalities; rejects cross-province/district).
4. Property creation and editing with per-property municipality assignment.
5. Municipality persistence across fresh subsequent sessions (zero session/price_version dependency).
6. Multiple properties in different municipalities under one manager + strict manager/property isolation.
7. Existing property backfill (reliable eThekwini evidence -> ETH; unidentified -> NULL) & owner preservation.
8. eThekwini automated billing vs. unsupported municipality protection (exact message + server-side guards).
9. Manual utility charge capture in tenant ledger without triggering Comprehensive classification.
10. Simplified Pricing & Wallet (no municipality dropdown) + Registration flow (no municipality in price_version).
11. Alembic migration upgrade and downgrade in an isolated temporary PostgreSQL schema.
12. Pre-migration production compatibility before geo_ref_001 is applied.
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
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.pool import StaticPool
from werkzeug.exceptions import BadRequest

ROOT = Path(__file__).resolve().parents[1]


class GeoReferenceArchitectureTests(unittest.TestCase):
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

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "static"),
        )
        app.config.update(
            SECRET_KEY="geo-ref-arch-test-secret",
            TESTING=True,
            WTF_CSRF_ENABLED=False,
            SQLALCHEMY_DATABASE_URI=self.db_url,
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
            SQLALCHEMY_ENGINE_OPTIONS={
                "poolclass": StaticPool,
                "connect_args": {"connect_timeout": 5},
            },
        )

        @app.route("/", endpoint="public_bp.welcome")
        def _welcome():
            return "welcome"

        app.url_build_error_handlers.append(lambda err, ep, vals: f"/stub/{ep}")

        @app.context_processor
        def _inject_template_helpers():
            return {
                "csrf_token": lambda: "test-csrf-token",
                "has_endpoint": lambda ep: ep in app.view_functions,
                "active_mode": None,
                "now": lambda: datetime.now(timezone.utc),
            }

        db.init_app(app)
        csrf.init_app(app)
        login_manager = LoginManager()
        login_manager.init_app(app)
        login_manager.login_view = "auth_bp.login"

        @login_manager.user_loader
        def _load_user(uid):
            return db.session.get(User, int(uid))

        app.register_blueprint(auth_bp)
        app.register_blueprint(billing_bp)
        app.register_blueprint(payment_bp)
        app.register_blueprint(bridge_bp)
        app.register_blueprint(modes_bp)
        return app

    def setUp(self):
        from app.extensions import db

        self.app = self._build_app()
        self.ctx = self.app.app_context()
        self.ctx.push()
        self.addCleanup(db.engine.dispose)
        self.addCleanup(self.ctx.pop)

        # Clone tables into isolated pg_temp schema (zero mutations to public tables)
        tables_to_clone = [
            "user",
            "auth_approved_admin",
            "auth_subject",
            "auth_subject_admin",
            "user_enrollment",
            "ref_country_currency",
            "subject_country_price",
            "universal_token_tariff",
            "universal_signup_bonus",
            "ait_token_wallet",
            "ait_token_transaction",
            "bil_platform_settings",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
            "bil_municipal_payment",
            "bil_consumption",
            "bil_tenant",
            "bil_tenant_ledger",
            "bil_statement_payment",
            "crm_practice_user",
        ]
        for tbl in tables_to_clone:
            exists = db.session.execute(
                text("SELECT to_regclass(:t)"), {"t": f'public."{tbl}"'}
            ).scalar()
            if not exists:
                continue
            db.session.execute(text(f'CREATE TEMP TABLE "{tbl}" (LIKE public."{tbl}" INCLUDING DEFAULTS)'))
            has_id = db.session.execute(
                text("""
                    SELECT data_type FROM information_schema.columns
                     WHERE table_schema = 'public' AND table_name = :t AND column_name = 'id'
                """),
                {"t": tbl},
            ).scalar()
            if has_id in ("integer", "bigint", "smallint"):
                seq = f"tmp_{tbl}_id_seq"
                db.session.execute(text(f'CREATE TEMP SEQUENCE "{seq}"'))
                db.session.execute(
                    text(f'''ALTER TABLE pg_temp."{tbl}" ALTER COLUMN id SET DEFAULT nextval('pg_temp."{seq}"')''')
                )
                db.session.execute(text(f'ALTER TABLE pg_temp."{tbl}" ADD PRIMARY KEY (id)'))
            if tbl == "user_enrollment":
                db.session.execute(text('ALTER TABLE pg_temp."user_enrollment" ADD UNIQUE (user_id, subject_id)'))
            if tbl == "universal_token_tariff":
                db.session.execute(
                    text('ALTER TABLE pg_temp."universal_token_tariff" ADD UNIQUE (program_slug, action_name)')
                )
            if tbl == "universal_signup_bonus":
                db.session.execute(text('ALTER TABLE pg_temp."universal_signup_bonus" ADD UNIQUE (program_slug)'))

        # Drop geo columns if cloned from already-migrated local public.bil_property
        # so geo_ref_001 upgrade exercises the exact pre-migration -> migrated transition!
        db.session.execute(text('ALTER TABLE pg_temp."bil_property" DROP COLUMN IF EXISTS country_code'))
        db.session.execute(text('ALTER TABLE pg_temp."bil_property" DROP COLUMN IF EXISTS municipality_id'))
        db.session.execute(text('ALTER TABLE pg_temp."ref_country_currency" ADD PRIMARY KEY (alpha2)'))
        db.session.execute(text("SET search_path TO pg_temp;"))
        db.session.execute(text("""
            INSERT INTO pg_temp.auth_subject
            SELECT * FROM public.auth_subject WHERE lower(slug) IN ('billing', 'budget');

            INSERT INTO pg_temp.ref_country_currency
            SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA');

            INSERT INTO pg_temp.universal_signup_bonus (program_slug, bonus_tokens)
            VALUES ('billing', 50);
        """))
        from app.program_pricing import ensure_programme_tier_tariffs
        ensure_programme_tier_tariffs("billing", session=db.session)
        db.session.commit()

    def _run_geo_migration_upgrade_on_pg_temp(self):
        """Execute migrations/versions/geo_ref_001.py upgrade against the active pg_temp connection."""
        from app.extensions import db

        conn = db.session.connection()
        cfg = AlembicConfig(str(ROOT / "migrations/alembic.ini"))
        cfg.attributes["connection"] = conn
        cfg.attributes["skip_app_metadata"] = True
        alembic_command.upgrade(cfg, "geo_ref_001")
        db.session.commit()

    def _run_geo_migration_downgrade_on_pg_temp(self):
        from app.extensions import db

        conn = db.session.connection()
        cfg = AlembicConfig(str(ROOT / "migrations/alembic.ini"))
        cfg.attributes["connection"] = conn
        cfg.attributes["skip_app_metadata"] = True
        alembic_command.downgrade(cfg, "geo_reference@base")
        db.session.commit()

    def test_1_migration_upgrade_reference_data_backfill_safeguards_and_downgrade(self):
        from app.extensions import db
        from app.geo_service import get_municipality_details, municipality_record_supports_automated_billing
        from app.program_billing.pm_municipality import get_property_municipality_context

        # Seed existing properties BEFORE migration:
        # - prop_eth_acc: has bil_muni_account -> reliable eThekwini evidence -> backfilled to ETH
        # - prop_eth_meter: has bil_meter -> reliable eThekwini evidence -> backfilled to ETH
        # - prop_unidentified: no municipal records -> MUST remain unassigned (NULL)
        uid = db.session.execute(
            text("""INSERT INTO "user" (email, name, password_hash, is_active) VALUES ('legacy@example.com', 'Legacy Mgr', 'hash', 1) RETURNING id""")
        ).scalar()
        prop_eth_acc = db.session.execute(
            text("INSERT INTO bil_property (name, manager_id, is_archived, onboarding_status) VALUES ('Almond Legacy', :u, false, 'completed') RETURNING id"),
            {"u": uid},
        ).scalar()
        prop_eth_meter = db.session.execute(
            text("INSERT INTO bil_property (name, manager_id, is_archived, onboarding_status) VALUES ('Dale Legacy', :u, false, 'completed') RETURNING id"),
            {"u": uid},
        ).scalar()
        prop_unidentified = db.session.execute(
            text("INSERT INTO bil_property (name, manager_id, is_archived, onboarding_status) VALUES ('Unconfirmed Prop', :u, false, 'completed') RETURNING id"),
            {"u": uid},
        ).scalar()
        db.session.execute(
            text("INSERT INTO bil_muni_account (property_id, account_number) VALUES (:p, 'ACC-1001')"),
            {"p": prop_eth_acc},
        )
        db.session.execute(
            text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p, 'MTR-2001', 'Water', 'active')"),
            {"p": prop_eth_meter},
        )
        db.session.commit()

        # Pre-migration production compatibility check (before geo_ref_001 runs)
        pre_ctx = get_property_municipality_context(prop_eth_acc, db_session=db.session)
        self.assertFalse(pre_ctx["geo_ready"])
        self.assertTrue(pre_ctx["automated_billing_supported"])

        # Run Alembic UPGRADE geo_ref_001
        self._run_geo_migration_upgrade_on_pg_temp()

        # 1) Verify all 9 South African provinces linked to ZA
        provs = db.session.execute(
            text("SELECT code, short_code, name, country_code FROM ref_province ORDER BY name")
        ).mappings().all()
        self.assertEqual(len(provs), 9)
        self.assertCountEqual(
            [p["name"] for p in provs],
            [
                "Eastern Cape",
                "Free State",
                "Gauteng",
                "KwaZulu-Natal",
                "Limpopo",
                "Mpumalanga",
                "North West",
                "Northern Cape",
                "Western Cape",
            ],
        )
        self.assertTrue(all(p["country_code"] == "ZA" for p in provs))

        # 2) Verify all 257 active South African municipalities (8 metro, 44 district, 205 local)
        counts = dict(
            db.session.execute(
                text("SELECT municipality_type, COUNT(*) FROM ref_municipality GROUP BY municipality_type")
            ).all()
        )
        self.assertEqual(counts, {"metropolitan": 8, "district": 44, "local": 205})
        self.assertEqual(sum(counts.values()), 257)

        # Districts are NEVER selectable for properties; Metros & Locals ARE selectable
        selectable_counts = dict(
            db.session.execute(
                text("SELECT municipality_type, SUM(CASE WHEN is_selectable_for_property THEN 1 ELSE 0 END) FROM ref_municipality GROUP BY municipality_type")
            ).all()
        )
        self.assertEqual(selectable_counts, {"metropolitan": 8, "district": 0, "local": 205})

        # Every Local municipality has a valid District parent
        orphan_locals = db.session.execute(
            text("""
                SELECT COUNT(*)
                  FROM ref_municipality m
                  LEFT JOIN ref_municipality d ON d.id = m.parent_municipality_id AND d.municipality_type = 'district'
                 WHERE m.municipality_type = 'local' AND d.id IS NULL
            """)
        ).scalar()
        self.assertEqual(orphan_locals, 0)

        # 3) Billing configuration: ONLY ETH has automated_billing_supported = true
        auto_rows = db.session.execute(
            text("""
                SELECT m.official_code, cfg.billing_engine_key
                  FROM ref_municipality_billing_config cfg
                  JOIN ref_municipality m ON m.id = cfg.municipality_id
                 WHERE cfg.automated_billing_supported = true
            """)
        ).all()
        self.assertEqual(auto_rows, [("ETH", "ethekwini_za_v1")])

        # DB CHECK constraint forbids enabling automated_billing_supported without a billing_engine_key
        cpt_id = db.session.execute(
            text("SELECT id FROM ref_municipality WHERE official_code = 'CPT'")
        ).scalar()
        with self.assertRaises(IntegrityError):
            with db.session.begin_nested():
                db.session.execute(
                    text("UPDATE ref_municipality_billing_config SET automated_billing_supported = true, billing_engine_key = NULL WHERE municipality_id = :mid"),
                    {"mid": cpt_id},
                )

        # Even if someone sets an unverified billing_engine_key in DB, code STILL blocks automated billing!
        with db.session.begin_nested():
            db.session.execute(
                text("UPDATE ref_municipality_billing_config SET automated_billing_supported = true, billing_engine_key = 'unverified_cpt_v0' WHERE municipality_id = :mid"),
                {"mid": cpt_id},
            )
            cpt_details = get_municipality_details(cpt_id, db_session=db.session)
            self.assertFalse(municipality_record_supports_automated_billing(cpt_details))
            db.session.rollback()

        # 4) Verify conservative backfill results on existing properties
        bf = dict(
            db.session.execute(
                text("""
                    SELECT p.id, m.official_code
                      FROM bil_property p
                      LEFT JOIN ref_municipality m ON m.id = p.municipality_id
                """)
            ).all()
        )
        self.assertEqual(bf[prop_eth_acc], "ETH")
        self.assertEqual(bf[prop_eth_meter], "ETH")
        self.assertIsNone(bf[prop_unidentified])

        # Unassigned property is NOT assumed to be eThekwini
        unassigned_ctx = get_property_municipality_context(prop_unidentified, db_session=db.session)
        self.assertFalse(unassigned_ctx["assigned"])
        self.assertFalse(unassigned_ctx["automated_billing_supported"])

        # 5) Run Alembic DOWNGRADE geo_reference@base and verify clean rollback preserving existing properties
        self._run_geo_migration_downgrade_on_pg_temp()
        self.assertIsNone(db.session.execute(text("SELECT to_regclass('ref_province')")).scalar())
        self.assertIsNone(db.session.execute(text("SELECT to_regclass('ref_municipality')")).scalar())
        self.assertIsNone(db.session.execute(text("SELECT to_regclass('ref_municipality_billing_config')")).scalar())
        self.assertEqual(db.session.execute(text("SELECT COUNT(*) FROM bil_property")).scalar(), 3)

    def test_2_pricing_registration_property_crud_multi_municipality_utilities_ledger_and_isolation(self):
        from app.extensions import db
        from app.program_billing.pm_pricing import classify_manager_portfolio
        from app.program_billing.municipal_metsoa import build as metsoa_build
        from app.program_billing.utilities_reconciliation import reconcile as utilities_reconcile
        from app.program_billing.utilities_configuration import save as utilities_save

        self._run_geo_migration_upgrade_on_pg_temp()

        # 1) Pricing & Wallet has NO municipality dropdown; retains fixed ZA / ZAR & dynamic pricing
        g.pop("_login_user", None)
        client = self.app.test_client()
        price_res = client.get("/billing/price")
        self.assertEqual(price_res.status_code, 200)
        price_doc = lxml_html.fromstring(price_res.get_data(as_text=True))
        price_text = " ".join(price_doc.text_content().split())
        self.assertEqual(price_doc.xpath("//select[@id='pm-country-select']/option[@selected]/@value"), ["ZA"])
        self.assertEqual(price_doc.xpath("string(//*[@id='pm-currency-display'])").strip(), "ZAR")
        self.assertEqual(len(price_doc.xpath("//*[@id='pm_municipality_selector']")), 0)
        self.assertIn("FREE REGISTRATION — 50 complimentary tokens", price_text)
        self.assertIn("R50/month", price_text)
        self.assertIn("R75/month", price_text)

        # 2) Registration does NOT request province/municipality and does NOT store municipality in price_version
        reg_get = client.get("/register?subject=billing&next=/billing/dashboard&country_code=ZA")
        self.assertEqual(reg_get.status_code, 200)
        reg_doc = lxml_html.fromstring(reg_get.get_data(as_text=True))
        self.assertEqual(len(reg_doc.xpath("//input[@name='municipality']")), 0)

        reg_post = client.post(
            "/register",
            data={
                "subject": "billing",
                "role": "user",
                "next": "/billing/dashboard",
                "country_code": "ZA",
                "full_name": "Multi Geo Manager",
                "email": "multigeo@example.com",
                "password": "ValidPass123!",
            },
            follow_redirects=False,
        )
        self.assertEqual(reg_post.status_code, 302)
        dec_res = client.get(reg_post.location, follow_redirects=False)
        self.assertEqual(dec_res.status_code, 302)

        enr = db.session.execute(
            text("""
                SELECT u.id AS user_id, ue.country_code, ue.local_currency, ue.price_version, w.balance
                  FROM "user" u
                  JOIN user_enrollment ue ON ue.user_id = u.id
                  JOIN auth_subject s ON s.id = ue.subject_id AND lower(s.slug) = 'billing'
                  LEFT JOIN ait_token_wallet w ON w.user_id = u.id
                 WHERE lower(u.email) = 'multigeo@example.com'
            """)
        ).mappings().first()
        self.assertEqual(enr["country_code"], "ZA")
        self.assertEqual(enr["local_currency"], "ZAR")
        self.assertEqual(enr["price_version"], "pm-tariff")
        self.assertEqual(enr["balance"], 50)
        uid = int(enr["user_id"])

        # Look up IDs for KwaZulu-Natal (eThekwini + District DC22) and Western Cape (Cape Town + Stellenbosch)
        kzn = db.session.execute(text("SELECT id FROM ref_province WHERE code = 'ZA-KZN'")).scalar()
        wc = db.session.execute(text("SELECT id FROM ref_province WHERE code = 'ZA-WC'")).scalar()
        eth_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'ETH'")).scalar()
        dc22_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'DC22'")).scalar()
        cpt_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'CPT'")).scalar()
        wc024_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'WC024'")).scalar()

        # 3) Dependent province -> municipality API returns ONLY Metro & Local for selected province (excludes Districts!)
        api_res = client.get(f"/billing/api/geo/municipalities?province_id={kzn}")
        self.assertEqual(api_res.status_code, 200)
        kzn_munis = api_res.get_json()["municipalities"]
        self.assertTrue(any(m["official_code"] == "ETH" for m in kzn_munis))
        self.assertFalse(any(m["municipality_type"] == "district" for m in kzn_munis))
        self.assertFalse(any(m["official_code"] == "CPT" for m in kzn_munis))

        # 4) Create Property form shows Country (default South Africa), Select Province, Select Municipality BEFORE Property Name
        po_get = client.get("/billing/property-owner")
        self.assertEqual(po_get.status_code, 200)
        po_html = po_get.get_data(as_text=True)
        self.assertIn('id="property-country"', po_html)
        self.assertIn("South Africa", po_html)
        self.assertLess(po_html.index('id="property-province"'), po_html.index('id="property-name"'))
        self.assertLess(po_html.index('id="property-municipality"'), po_html.index('id="property-name"'))

        # Validation rejects District municipality and cross-province mismatch
        bad_district = client.post(
            "/billing/property-owner",
            data={"property_name": "Bad District Prop", "province_id": str(kzn), "municipality_id": str(dc22_id)},
        )
        self.assertEqual(bad_district.status_code, 400)
        self.assertIn("district municipalities cannot be assigned", bad_district.get_data(as_text=True).lower())

        bad_cross = client.post(
            "/billing/property-owner",
            data={"property_name": "Bad Cross Prop", "province_id": str(kzn), "municipality_id": str(cpt_id)},
        )
        self.assertEqual(bad_cross.status_code, 400)

        # 5) Create two properties in DIFFERENT municipalities under the SAME manager:
        # Property 1 -> eThekwini (KZN), Property 2 -> Cape Town (WC)
        res_p1 = client.post(
            "/billing/property-owner",
            data={"property_name": "Durban North", "province_id": str(kzn), "municipality_id": str(eth_id)},
            follow_redirects=False,
        )
        self.assertEqual(res_p1.status_code, 302)
        res_p2 = client.post(
            "/billing/property-owner",
            data={"property_name": "Sea Point Flat", "province_id": str(wc), "municipality_id": str(cpt_id)},
            follow_redirects=False,
        )
        self.assertEqual(res_p2.status_code, 302)

        p1 = db.session.execute(text("SELECT id, municipality_id FROM bil_property WHERE name = 'Durban North'")).mappings().one()
        p2 = db.session.execute(text("SELECT id, municipality_id FROM bil_property WHERE name = 'Sea Point Flat'")).mappings().one()
        self.assertEqual(p1["municipality_id"], eth_id)
        self.assertEqual(p2["municipality_id"], cpt_id)

        # 6) Edit Property shows pre-populated location & allows changing Property 2 to Stellenbosch Local (WC024)
        edit_get = client.get(f"/billing/property-owner/{p2['id']}/edit")
        self.assertEqual(edit_get.status_code, 200)
        edit_html = edit_get.get_data(as_text=True)
        self.assertLess(edit_html.index('id="edit-province"'), edit_html.index('id="edit-name"'))
        self.assertIn(f'data-selected-municipality="{cpt_id}"', edit_html)

        edit_post = client.post(
            f"/billing/property-owner/{p2['id']}/edit",
            data={
                "active": "on",
                "property_name": "Stellenbosch Cottage",
                "province_id": str(wc),
                "municipality_id": str(wc024_id),
            },
            follow_redirects=False,
        )
        self.assertEqual(edit_post.status_code, 302)
        updated_mid = db.session.execute(
            text("SELECT municipality_id FROM bil_property WHERE id = :p"),
            {"p": p2["id"]},
        ).scalar()
        self.assertEqual(updated_mid, wc024_id)

        # 7) Fresh subsequent session preserves municipalities from DB (zero session dependency!)
        g.pop("_login_user", None)
        fresh = self.app.test_client()
        with patch("app.sace_activity.resolve_response", return_value=None):
            login_res = fresh.post(
                "/login",
                data={"email": "multigeo@example.com", "password": "ValidPass123!"},
                follow_redirects=False,
            )
        self.assertEqual(login_res.status_code, 302)

        # Utilities Hub for Property 1 (eThekwini) -> automated billing enabled, NO temporary dropdown!
        u1 = fresh.get(f"/billing/utilities?property_id={p1['id']}")
        self.assertEqual(u1.status_code, 200)
        u1_html = u1.get_data(as_text=True)
        self.assertIn("eThekwini, KwaZulu-Natal", u1_html)
        self.assertNotIn("utilities-municipality-select", u1_html)
        self.assertNotIn("utilities-unsupported-municipality-notice", u1_html)

        # Utilities Hub for Property 2 (Stellenbosch) -> exact concise unsupported message, NO eThekwini actions!
        u2 = fresh.get(f"/billing/utilities?property_id={p2['id']}")
        self.assertEqual(u2.status_code, 200)
        u2_html = u2.get_data(as_text=True)
        self.assertIn("Stellenbosch, Western Cape", u2_html)
        self.assertIn(
            "Automated municipal billing is not yet available for this municipality. Utility charges calculated independently may be captured in the Ledger Hub.",
            u2_html,
        )
        self.assertNotIn("utilities-municipality-select", u2_html)
        self.assertNotIn("Municipal Accounts", u2_html)

        # Server-side protection blocks eThekwini tariff calculations, reconciliation, setup, and METSOA on Property 2
        self.assertEqual(fresh.get(f"/metsoa/{p2['id']}/2026-12").status_code, 400)
        self.assertEqual(fresh.get(f"/metsoa/{p2['id']}/2026-12/pdf").status_code, 400)
        self.assertEqual(fresh.get(f"/billing/utilities/{p2['id']}/consumption/2026-12").status_code, 400)
        with self.app.test_request_context():
            with patch("app.program_billing.metsoa_setup_safety.property_scope", return_value=p2["id"]):
                with self.assertRaises(BadRequest):
                    metsoa_build(p2["id"], "2026-12")
                with self.assertRaises(BadRequest):
                    utilities_reconcile(p2["id"], "2026-12")
                with self.assertRaises(BadRequest):
                    utilities_save(p2["id"], {})

        # 8) Manual utility charges in tenant ledger on Property 2 do NOT trigger Comprehensive classification
        t_id = db.session.execute(
            text("INSERT INTO bil_tenant (property_id, name, is_active, rent_includes_metro) VALUES (:p, 'Lease Tenant', true, 0) RETURNING id"),
            {"p": p2["id"]},
        ).scalar()
        db.session.execute(
            text("""
                INSERT INTO bil_tenant_ledger (tenant_id, txn_date, kind, description, amount)
                VALUES (:t, '2026-12-01', 'charge', 'Water Charges', 250.00),
                       (:t, '2026-12-01', 'charge', 'Electricity Charges', 600.00)
            """),
            {"t": t_id},
        )
        # Same owner across both properties -> single Basic client (50 tokens / R50)
        owner_id = db.session.execute(
            text("""
                INSERT INTO bil_owner_identity (identity_type, display_name, identity_number, created_by)
                VALUES ('individual', 'Shared Owner', '8201015009081', :u)
                RETURNING id
            """),
            {"u": uid},
        ).scalar()
        db.session.execute(
            text("""
                INSERT INTO bil_property_ownership (property_id, owner_id, owner_name_snapshot, owner_type_snapshot, created_by)
                VALUES (:p1, :o, 'Shared Owner', 'individual', :u),
                       (:p2, :o, 'Shared Owner', 'individual', :u)
            """),
            {"p1": p1["id"], "p2": p2["id"], "o": owner_id, "u": uid},
        )
        db.session.commit()

        summary = classify_manager_portfolio(uid, session=db.session, currency_code="ZAR")
        self.assertEqual(summary["classification"], "basic")
        self.assertEqual(summary["monthly_tariff"], Decimal("50.00"))

        # 9) Manager and property isolation: cannot edit another manager's property
        other_uid = db.session.execute(
            text("""INSERT INTO "user" (email, name, password_hash, is_active) VALUES ('other.geo@example.com', 'Other', 'hash', 1) RETURNING id""")
        ).scalar()
        other_pid = db.session.execute(
            text("INSERT INTO bil_property (name, manager_id, is_archived, onboarding_status, municipality_id) VALUES ('Private Prop', :u, false, 'completed', :m) RETURNING id"),
            {"u": other_uid, "m": eth_id},
        ).scalar()
        db.session.commit()
        self.assertEqual(fresh.get(f"/billing/property-owner/{other_pid}/edit").status_code, 404)
        self.assertEqual(
            fresh.post(
                f"/billing/property-owner/{other_pid}/edit",
                data={"property_name": "Hacked", "province_id": str(wc), "municipality_id": str(cpt_id)},
            ).status_code,
            404,
        )


if __name__ == "__main__":
    unittest.main()
