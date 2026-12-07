"""Focused verification for PM International Access and Interface Refinements.

Covers all Section 10 verification criteria on guarded local TEMP PostgreSQL:
- About and Pricing page top-right CTA placement, darkened readability, no redundant bottom CTA.
- International availability wording and dynamic country/currency selector (ZA, BW, GB, IN).
- South African and Botswana free registration, country persistence through Enrolment, Bridge, PM Dashboard & Wallet.
- Single source of truth for complimentary registration tokens (universal_signup_bonus only;
  ignores retired pm_basic_complimentary_tokens; no silent fallback to 100 or 50; duplicate grant prevention).
- Simplified Admin Platform Token Tariffs (/admin/tariffs): 4 active PM rows only, retired keys hidden
  and preserved in DB, dynamic Admin edits reflected live, other modules preserved.
- South African Country -> Province -> Municipality capture + Botswana/international property capture
  (verified both on current schema without bil_property.country_code AND schema-ready with country_code).
- eThekwini automated utilities vs unsupported municipality/country protection + Manual Utility Charge
  flow posting directly to bil_tenant_ledger without triggering Comprehensive classification.
- Manager/property isolation and preservation of other programmes (BudgetCash).
"""
import os
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from dotenv import dotenv_values
from flask import Flask, g, url_for
from flask_login import LoginManager
from lxml import html as lxml_html
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool
from werkzeug.exceptions import BadRequest

ROOT = Path(__file__).resolve().parents[1]


class PMInternationalAndRefinementsTests(unittest.TestCase):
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
        from app.bridge.routes import bridge_bp
        from app.modes.routes import modes_bp
        from app.payments.routes import payment_bp
        from app.program_billing.routes import billing_bp
        from app.models.auth import User

        # Ensure admin routes module is imported so /admin/tariffs is registered
        import app.admin.general.routes  # noqa: F401
        import app.program_billing.property_management  # noqa: F401

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "app" / "static"),
        )
        app.config.update(
            SECRET_KEY="test-secret-pm-intl-refinements",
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
            from flask import g
            g.pop("_login_user", None)

        app.url_build_error_handlers.append(lambda err, ep, vals: f"/stub/{ep}")

        @app.context_processor
        def _inject_template_helpers():
            from datetime import datetime, timezone
            return {
                "csrf_token": lambda: "test-csrf",
                "has_endpoint": lambda ep: ep in app.view_functions,
                "active_mode": None,
                "now": lambda: datetime.now(timezone.utc),
            }

        @app.route("/welcome", endpoint="public_bp.welcome")
        def _welcome():
            return "welcome"

        @app.route("/budget/dashboard", endpoint="budget_bp.dashboard")
        def _budget_dash():
            return "budget-dashboard"

        app.register_blueprint(auth_bp)
        app.register_blueprint(bridge_bp)
        app.register_blueprint(modes_bp)
        app.register_blueprint(payment_bp)
        app.register_blueprint(billing_bp)
        app.register_blueprint(admin_bp, url_prefix="/admin")
        return app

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
            "system_settings",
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
            "bil_lease_draft",
            "bil_tenant_ledger",
            "bil_statement_finalisation",
            "bil_statement_branding",
            "bil_bank_detail",
            "bil_pm_test_record",
        ]
        for tbl in tables_to_clone:
            exists = db.session.execute(
                text("SELECT to_regclass(:t)"), {"t": f"public.{tbl}"}
            ).scalar()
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
                seq = f"tmp_intl_{tbl}_id_seq"
                db.session.execute(text(f'CREATE TEMP SEQUENCE "{seq}"'))
                db.session.execute(
                    text(f'''ALTER TABLE pg_temp."{tbl}" ALTER COLUMN id SET DEFAULT nextval('pg_temp."{seq}"')''')
                )
                db.session.execute(text(f'ALTER TABLE pg_temp."{tbl}" ADD PRIMARY KEY (id)'))
            if tbl == "ref_country_currency":
                db.session.execute(text('ALTER TABLE pg_temp."ref_country_currency" ADD PRIMARY KEY (alpha2)'))
            if tbl == "user_enrollment":
                db.session.execute(text('ALTER TABLE pg_temp."user_enrollment" ADD UNIQUE (user_id, subject_id)'))
            if tbl == "universal_token_tariff":
                db.session.execute(
                    text('ALTER TABLE pg_temp."universal_token_tariff" ADD UNIQUE (program_slug, action_name)')
                )
            if tbl == "universal_signup_bonus":
                db.session.execute(text('ALTER TABLE pg_temp."universal_signup_bonus" ADD UNIQUE (program_slug)'))

        # Ensure pg_temp.bil_tenant, bil_lease_draft, bil_statement_finalisation & bil_tenant_ledger have production PM SOA columns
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

        # Ensure pg_temp.bil_property starts cleanly without geo columns before applying geo_ref_001
        db.session.execute(text("ALTER TABLE pg_temp.bil_property DROP COLUMN IF EXISTS country_code"))
        db.session.execute(text("ALTER TABLE pg_temp.bil_property DROP COLUMN IF EXISTS municipality_id"))

        db.session.execute(text("SET search_path TO pg_temp;"))
        db.session.execute(text("""
            INSERT INTO pg_temp.auth_subject
            SELECT * FROM public.auth_subject WHERE lower(slug) IN ('billing', 'budget');

            INSERT INTO pg_temp.ref_country_currency
            SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA', 'BW', 'GB', 'IN', 'US');

            INSERT INTO pg_temp.universal_signup_bonus (program_slug, bonus_tokens)
            VALUES ('billing', 50), ('budget', 50);

            -- Seed legacy retired PM keys with conflicting values (e.g. 100 / 75) to prove they are ignored!
            INSERT INTO pg_temp.universal_token_tariff (program_slug, action_name, base_token_cost)
            VALUES
              ('billing', 'pm_basic_registration_fee', 50),
              ('billing', 'pm_comprehensive_registration_fee', 75),
              ('billing', 'pm_basic_complimentary_tokens', 100),
              ('billing', 'pm_comprehensive_complimentary_tokens', 75),
              ('billing', 'pm_basic_monthly_tokens', 50),
              ('billing', 'pm_comprehensive_monthly_tokens', 75),
              ('billing', 'pm_commercial_additional_rate_pct', 50),
              ('billing', 'pm_minimum_topup_tokens', 50),
              ('budget', 'save_transaction', 1);
        """))
        db.session.commit()

        # Apply geo_ref_001 on pg_temp (identical to verified production state)
        cfg = AlembicConfig(str(ROOT / "migrations" / "alembic.ini"))
        cfg.set_main_option("script_location", str(ROOT / "migrations"))
        cfg.attributes["connection"] = db.session.connection()
        alembic_command.upgrade(cfg, "geo_ref_001")
        db.session.commit()

    def tearDown(self):
        from app.extensions import db
        db.session.rollback()
        db.session.remove()
        db.engine.dispose()
        self.ctx.pop()

    def _register_pm_user(self, client, *, name, email, country_code):
        reg_get = client.get(f"/register?subject=billing&next=/billing/dashboard&country_code={country_code}")
        self.assertEqual(reg_get.status_code, 200)
        reg_post = client.post(
            "/register",
            data={
                "subject": "billing",
                "role": "user",
                "next": "/billing/dashboard",
                "country_code": country_code,
                "full_name": name,
                "email": email,
                "password": "ValidPassword123!",
            },
            follow_redirects=False,
        )
        self.assertEqual(reg_post.status_code, 302)
        dec_res = client.get(reg_post.location, follow_redirects=False)
        self.assertEqual(dec_res.status_code, 302)
        with self.app.test_request_context():
            bridge_url = url_for("auth_bp.bridge_dashboard")
        self.assertTrue(dec_res.location.endswith(bridge_url) or dec_res.location.endswith("/bridge"))
        return dec_res

    def test_1_about_pricing_interface_international_currencies_and_complimentary_single_source_of_truth(self):
        from app.extensions import db
        from app.program_pricing import (
            get_global_complimentary_tokens,
            grant_once_registration_complimentary_tokens,
            load_programme_tier_config,
        )

        client = self.app.test_client()

        # 1) About page: international wording, darkened text, See Pricing & Enrol top-right under Back, no bottom footer CTA
        about_res = client.get("/billing/about")
        self.assertEqual(about_res.status_code, 200)
        about_html = about_res.get_data(as_text=True)
        about_doc = lxml_html.fromstring(about_html)
        about_text = " ".join(about_doc.text_content().split())

        self.assertIn("internationally", about_text)
        self.assertIn("independently of automated municipal billing", about_text)
        self.assertIn("eThekwini Municipality", about_text)
        self.assertIn("sample municipal accounts", about_text)
        self.assertIn("text-slate-800", about_html)
        cta_links = about_doc.xpath("//a[@id='about-pricing-cta']")
        self.assertEqual(len(cta_links), 1)
        self.assertIn("See Pricing & Enrol", cta_links[0].text_content())
        self.assertIn("bg-orange-600", cta_links[0].get("class", ""))
        # Verify Back and See Pricing & Enrol share the same top-right stacked container directly under header
        parent_links = cta_links[0].getparent().xpath("./a")
        self.assertEqual(len(parent_links), 2)
        self.assertIn("Back", parent_links[0].text_content())
        self.assertIn("See Pricing & Enrol", parent_links[1].text_content())
        # No redundant second pricing link at bottom
        all_price_links = about_doc.xpath("//a[contains(@href, '/billing/price')]")
        self.assertEqual(len(all_price_links), 1)

        # 2) Pricing & Wallet: default ZA, dynamic country/currency selector, top-right Register button, no bottom button, no hardcoded ZA
        price_tpl = (ROOT / "templates/program_billing/price.html").read_text(encoding="utf-8")
        self.assertNotIn("country_code='ZA'", price_tpl)
        self.assertNotIn('country_code="ZA"', price_tpl)

        # Default (South Africa) — and confirms legacy pm_basic_complimentary_tokens=100 is IGNORED (displays 50!)
        za_res = client.get("/billing/price")
        self.assertEqual(za_res.status_code, 200)
        za_html = za_res.get_data(as_text=True)
        za_doc = lxml_html.fromstring(za_html)
        za_text = " ".join(za_doc.text_content().split())
        self.assertIn("FREE REGISTRATION — 50 complimentary tokens", za_text)
        self.assertNotIn("100 complimentary tokens", za_text)
        self.assertIn("R50/month", za_text)
        self.assertIn("R75/month", za_text)
        self.assertIn("1 token = R1", za_text)
        self.assertIn("supported municipalities", za_text)
        self.assertIn("log in to your dashboard", za_text)
        # No province or municipality selector on /billing/price
        self.assertEqual(len(za_doc.xpath("//select[@name='municipality' or @name='province_id' or @name='municipality_id']")), 0)
        # Register button stacked directly below Back to Info in top-right, only one Register CTA
        reg_btns = za_doc.xpath("//a[@id='register_btn']")
        self.assertEqual(len(reg_btns), 1)
        self.assertIn("bg-orange-600", reg_btns[0].get("class", ""))
        self.assertIn("country_code=ZA", reg_btns[0].get("href", ""))
        top_links = reg_btns[0].getparent().xpath("./a")
        self.assertEqual(len(top_links), 2)
        self.assertIn("Back to Info", top_links[0].text_content())
        self.assertIn("Register & Get Started", top_links[1].text_content())

        # Dynamic international currencies (independent of empty subject_country_price!)
        for cc, cur, basic_exp, comp_exp, rate_exp in [
            ("BW", "BWP", "P50/month", "P75/month", "1 token = P1"),
            ("GB", "GBP", "£50/month", "£75/month", "1 token = £1"),
            ("IN", "INR", "₹50/month", "₹75/month", "1 token = ₹1"),
        ]:
            r = client.get(f"/billing/price?country_code={cc}")
            self.assertEqual(r.status_code, 200)
            doc = lxml_html.fromstring(r.get_data(as_text=True))
            txt = " ".join(doc.text_content().split())
            self.assertIn(cur, txt)
            self.assertIn(basic_exp, txt)
            self.assertIn(comp_exp, txt)
            self.assertIn(rate_exp, txt)
            href = doc.xpath("//a[@id='register_btn']/@href")[0]
            self.assertIn(f"country_code={cc}", href)

        # 3) Single source of truth for complimentary tokens: updating universal_signup_bonus updates both Pricing and wallet credit
        db.session.execute(text("UPDATE universal_signup_bonus SET bonus_tokens = 65 WHERE program_slug = 'billing'"))
        db.session.commit()
        self.assertEqual(get_global_complimentary_tokens("billing", session=db.session), 65)
        self.assertEqual(load_programme_tier_config("billing", session=db.session).complimentary_tokens, 65)

        r65 = client.get("/billing/price?country_code=BW")
        self.assertIn("FREE REGISTRATION — 65 complimentary tokens", " ".join(lxml_html.fromstring(r65.get_data(as_text=True)).text_content().split()))

        # Restore to 50 for registration test, and verify missing row never falls back to 100 or 50
        db.session.execute(text("DELETE FROM universal_signup_bonus WHERE program_slug = 'billing'"))
        db.session.commit()
        self.assertIsNone(get_global_complimentary_tokens("billing", session=db.session))
        self.assertEqual(load_programme_tier_config("billing", session=db.session).complimentary_tokens, 0)
        r0 = client.get("/billing/price?country_code=ZA")
        r0_txt = " ".join(lxml_html.fromstring(r0.get_data(as_text=True)).text_content().split())
        self.assertNotIn("100 complimentary tokens", r0_txt)
        self.assertNotIn("50 complimentary tokens", r0_txt)

        db.session.execute(text("INSERT INTO universal_signup_bonus (program_slug, bonus_tokens) VALUES ('billing', 50)"))
        db.session.commit()

        # 4) Admin /admin/tariffs: shows ONLY 4 active PM settings, hides 4 retired keys (leaving legacy DB rows untouched)
        admin_uid = db.session.execute(
            text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (\'admin@example.com\', \'Admin\', \'h\', 1) RETURNING id')
        ).scalar()
        db.session.execute(
            text("INSERT INTO auth_approved_admin (email, active) VALUES ('admin@example.com', 1)")
        )
        db.session.commit()
        admin_client = self.app.test_client()
        with admin_client.session_transaction() as sess:
            sess["_user_id"] = str(admin_uid)
            sess["user_id"] = int(admin_uid)
            sess["is_admin"] = True
            sess["role"] = "admin"
            sess["email"] = "admin@example.com"
        # Initial /admin/tariffs hub shows Select Programme with no open workspace; selecting Property Management opens its 5-row workspace with human labels only
        hub_res = admin_client.get("/admin/tariffs")
        self.assertEqual(hub_res.status_code, 200)
        self.assertNotIn("admin-tariff-workspace", hub_res.get_data(as_text=True))

        tariffs_res = admin_client.get("/admin/tariffs?programme=billing")
        self.assertEqual(tariffs_res.status_code, 200)
        tariffs_html = tariffs_res.get_data(as_text=True)
        for active_label in (
            "Complimentary registration tokens",
            "Basic monthly tariff",
            "Comprehensive monthly tariff",
            "Commercial qualifying client count",
            "Commercial discount percentage",
            "Minimum token top-up",
        ):
            self.assertIn(active_label, tariffs_html)
        for hidden_key in (
            "pm_basic_monthly_tokens",
            "pm_basic_registration_fee",
            "pm_comprehensive_registration_fee",
            "pm_basic_complimentary_tokens",
            "pm_comprehensive_complimentary_tokens",
            "pm_commercial_additional_rate_pct",
        ):
            self.assertNotIn(hidden_key, tariffs_html)
        # Legacy DB rows were NOT physically deleted
        legacy_count = db.session.execute(
            text("""
                SELECT COUNT(*) FROM universal_token_tariff
                 WHERE program_slug = 'billing'
                   AND action_name IN (
                     'pm_basic_registration_fee',
                     'pm_comprehensive_registration_fee',
                     'pm_basic_complimentary_tokens',
                     'pm_comprehensive_complimentary_tokens'
                   )
            """)
        ).scalar()
        self.assertEqual(legacy_count, 4)
        # BudgetCash tariff & signup bonus preserved via BudgetCash workspace
        budget_ws = admin_client.get("/admin/tariffs?programme=budget").get_data(as_text=True)
        self.assertIn("BudgetCash", budget_ws)
        self.assertIn("Save transaction", budget_ws)

        # Updating PM monthly tariff via Admin POST propagates immediately to /billing/price in ZAR & BWP
        basic_tid = db.session.execute(
            text("SELECT id FROM universal_token_tariff WHERE program_slug = 'billing' AND action_name = 'pm_basic_monthly_tokens'")
        ).scalar()
        upd_res = admin_client.post("/admin/tariffs", data={"tariff_id": basic_tid, "base_token_cost": 60}, follow_redirects=False)
        self.assertEqual(upd_res.status_code, 302)
        bw_after = client.get("/billing/price?country_code=BW").get_data(as_text=True)
        self.assertIn("P60/month", bw_after)
        # Restore to 50
        admin_client.post("/admin/tariffs", data={"tariff_id": basic_tid, "base_token_cost": 50}, follow_redirects=False)

        # 5) Duplicate grant prevention
        uid = db.session.execute(
            text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (\'dup@example.com\', \'Dup\', \'h\', 1) RETURNING id')
        ).scalar()
        db.session.commit()
        g1, amt1 = grant_once_registration_complimentary_tokens(uid, "billing", session=db.session)
        db.session.commit()
        self.assertEqual((g1, amt1), (True, 50))
        g2, amt2 = grant_once_registration_complimentary_tokens(uid, "billing", session=db.session)
        db.session.commit()
        self.assertEqual((g2, amt2), (False, 0))
        bal = db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = :u"), {"u": uid}).scalar()
        self.assertEqual(bal, 50)

    def test_2_sa_and_botswana_registration_property_capture_utilities_manual_charges_and_isolation(self):
        from app.extensions import db
        from app.program_billing.pm_pricing import classify_manager_portfolio

        # --- Register Botswana user (BW / BWP) ---
        bw_client = self.app.test_client()
        self._register_pm_user(bw_client, name="Botswana Manager", email="bw.mgr@example.com", country_code="BW")
        bw_uid = db.session.execute(text('SELECT id FROM "user" WHERE lower(email) = \'bw.mgr@example.com\'')).scalar()
        bw_enr = db.session.execute(
            text("SELECT country_code, local_currency, status FROM user_enrollment WHERE user_id = :u"),
            {"u": bw_uid},
        ).mappings().first()
        self.assertEqual((bw_enr["country_code"], bw_enr["local_currency"], bw_enr["status"]), ("BW", "BWP", "active"))
        bw_bal = db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = :u"), {"u": bw_uid}).scalar()
        self.assertEqual(bw_bal, 50)

        # Bridge -> PM Dashboard -> Wallet preserves BW / BWP
        with patch("app.sace_activity.resolve_response", return_value=None):
            bridge_res = bw_client.get("/bridge")
        self.assertEqual(bridge_res.status_code, 200)
        self.assertIn("/billing/dashboard", bridge_res.get_data(as_text=True))
        dash_res = bw_client.get("/billing/dashboard")
        self.assertEqual(dash_res.status_code, 200)
        with self.app.test_request_context():
            wallet_url = url_for("payment_bp.wallet_topup", subject_slug="billing")
        w_bw = bw_client.get(wallet_url)
        self.assertEqual(w_bw.status_code, 200)
        w_bw_html = w_bw.get_data(as_text=True)
        self.assertIn("P50", w_bw_html)
        self.assertIn("BWP", w_bw_html)

        # Create Property form defaults Country to Botswana (BW) for Botswana user
        po_bw = bw_client.get("/billing/property-owner")
        self.assertEqual(po_bw.status_code, 200)
        po_doc = lxml_html.fromstring(po_bw.get_data(as_text=True))
        selected_country_opts = po_doc.xpath("//select[@id='property-country']/option[@selected]/@value")
        self.assertEqual(selected_country_opts, ["BW"])

        # Create Botswana property WITHOUT SA province/municipality (current schema: bil_property has no country_code yet)
        create_bw = bw_client.post(
            "/billing/property-owner",
            data={"country_code": "BW", "property_name": "Gaborone Plaza"},
            follow_redirects=False,
        )
        self.assertEqual(create_bw.status_code, 302)
        bw_pid = db.session.execute(
            text("SELECT id FROM bil_property WHERE manager_id = :u AND name = 'Gaborone Plaza'"),
            {"u": bw_uid},
        ).scalar()
        self.assertIsNotNone(bw_pid)
        bw_mid = db.session.execute(text("SELECT municipality_id FROM bil_property WHERE id = :p"), {"p": bw_pid}).scalar()
        self.assertIsNone(bw_mid)

        # Address capture still works cleanly
        addr_res = bw_client.post(
            f"/billing/property-owner/{bw_pid}/address",
            data={"address": "Plot 123, Gaborone, Botswana"},
            follow_redirects=False,
        )
        self.assertEqual(addr_res.status_code, 302)

        # Edit Property MUST NOT infer Botswana from session/enrollment before bil_property.country_code exists
        edit_bw_pre = bw_client.get(f"/billing/property-owner/{bw_pid}/edit")
        self.assertEqual(edit_bw_pre.status_code, 200)
        edit_doc = lxml_html.fromstring(edit_bw_pre.get_data(as_text=True))
        self.assertEqual(edit_doc.xpath("//select[@id='edit-country']/option[@selected]/@value"), [])

        # Utilities Hub for Botswana property: automated utilities blocked; manual utility charge form present!
        util_bw = bw_client.get(f"/billing/utilities?property_id={bw_pid}")
        self.assertEqual(util_bw.status_code, 200)
        util_bw_html = util_bw.get_data(as_text=True)
        self.assertIn("utilities-manual-charge-card", util_bw_html)
        self.assertNotIn("Metro Reconciliation", util_bw_html)

        # Server-side guard blocks eThekwini consumption_review on Botswana property
        cons_block = bw_client.get(f"/billing/utilities/{bw_pid}/consumption/2026-12")
        self.assertEqual(cons_block.status_code, 400)

        # Register an active tenant for Gaborone Plaza and post a Manual Utility Charge via Utilities Hub!
        bw_tid = db.session.execute(
            text("""
                INSERT INTO bil_tenant (name, email, phone, property_id, manager_id, rent_includes_metro)
                VALUES ('Thabo Molefe', 'thabo@example.com', '0711112222', :p, :u, 0)
                RETURNING id
            """),
            {"p": bw_pid, "u": bw_uid},
        ).scalar()
        db.session.commit()

        util_bw_with_tenant = bw_client.get(f"/billing/utilities?property_id={bw_pid}")
        self.assertEqual(util_bw_with_tenant.status_code, 200)
        u_doc = lxml_html.fromstring(util_bw_with_tenant.get_data(as_text=True))
        posting_key = u_doc.xpath(f"//input[@name='posting_key_{bw_tid}']/@value")[0]
        self.assertTrue(posting_key)

        post_charge = bw_client.post(
            f"/billing/utilities?property_id={bw_pid}",
            data={
                "property_id": str(bw_pid),
                "billing_month": "2026-12",
                "action": "post_manual_utility",
                "tenant_id": str(bw_tid),
                f"posting_key_{bw_tid}": posting_key,
                "txn_date": "2026-12-05",
                "description": "Water Charges",
                "amount": "350.00",
            },
            follow_redirects=False,
        )
        self.assertEqual(post_charge.status_code, 302)

        # Verify charge landed directly in bil_tenant_ledger (no parallel ledger) and stays Basic!
        ledger_rows = db.session.execute(
            text("SELECT description, kind, amount, ref FROM bil_tenant_ledger WHERE tenant_id = :t"),
            {"t": bw_tid},
        ).mappings().all()
        self.assertEqual(len(ledger_rows), 1)
        self.assertEqual(ledger_rows[0]["description"], "Water Charges")
        self.assertEqual(ledger_rows[0]["kind"], "charge")
        self.assertEqual(Decimal(str(ledger_rows[0]["amount"])), Decimal("350.00"))
        self.assertTrue(str(ledger_rows[0]["ref"]).startswith("D"))

        summary_bw = classify_manager_portfolio(bw_uid, session=db.session, currency_code="BWP")
        self.assertEqual(summary_bw["classification"], "basic")
        self.assertEqual(summary_bw["monthly_tariff"], Decimal("50.00"))
        self.assertEqual(summary_bw["monthly_tariff_local"], "P50")

        # --- Register South African user (ZA / ZAR) ---
        g.pop("_login_user", None)
        za_client = self.app.test_client()
        self._register_pm_user(za_client, name="SA Manager", email="za.mgr@example.com", country_code="ZA")
        za_uid = db.session.execute(text('SELECT id FROM "user" WHERE lower(email) = \'za.mgr@example.com\'')).scalar()
        za_enr = db.session.execute(
            text("SELECT country_code, local_currency FROM user_enrollment WHERE user_id = :u"),
            {"u": za_uid},
        ).mappings().first()
        self.assertEqual((za_enr["country_code"], za_enr["local_currency"]), ("ZA", "ZAR"))

        kzn_id = db.session.execute(text("SELECT id FROM ref_province WHERE short_code = 'KZN'")).scalar()
        eth_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'ETH'")).scalar()
        dc29_id = db.session.execute(text("SELECT id FROM ref_municipality WHERE official_code = 'DC29'")).scalar()

        # District municipality still rejected for SA property
        bad_dc = za_client.post(
            "/billing/property-owner",
            data={"country_code": "ZA", "province_id": kzn_id, "municipality_id": dc29_id, "property_name": "Bad DC"},
        )
        self.assertEqual(bad_dc.status_code, 400)

        # Valid eThekwini property succeeds & preserves full automated Utilities Hub menu
        ok_eth = za_client.post(
            "/billing/property-owner",
            data={"country_code": "ZA", "province_id": kzn_id, "municipality_id": eth_id, "property_name": "Durban North"},
            follow_redirects=False,
        )
        self.assertEqual(ok_eth.status_code, 302)
        eth_pid = db.session.execute(
            text("SELECT id FROM bil_property WHERE manager_id = :u AND name = 'Durban North'"),
            {"u": za_uid},
        ).scalar()
        util_eth = za_client.get(f"/billing/utilities?property_id={eth_pid}")
        self.assertEqual(util_eth.status_code, 200)
        util_eth_html = util_eth.get_data(as_text=True)
        self.assertIn("Reconciliation", util_eth_html)
        self.assertNotIn("utilities-manual-charge-card", util_eth_html)

        # Cross-manager isolation: SA manager cannot view or edit Botswana manager's property
        iso_edit = za_client.get(f"/billing/property-owner/{bw_pid}/edit")
        self.assertEqual(iso_edit.status_code, 404)
        iso_util = za_client.get(f"/billing/utilities?property_id={bw_pid}")
        self.assertIn(iso_util.status_code, (403, 404))

        # --- Schema-readiness test: simulate approved bil_property.country_code column in pg_temp ---
        db.session.execute(
            text("ALTER TABLE pg_temp.bil_property ADD COLUMN country_code VARCHAR(2) REFERENCES pg_temp.ref_country_currency(alpha2)")
        )
        db.session.commit()

        # SA manager can independently create a Botswana property alongside their SA eThekwini property!
        mix_bw = za_client.post(
            "/billing/property-owner",
            data={"country_code": "BW", "property_name": "Francistown Annex"},
            follow_redirects=False,
        )
        self.assertEqual(mix_bw.status_code, 302)
        mix_pid = db.session.execute(
            text("SELECT id FROM bil_property WHERE manager_id = :u AND name = 'Francistown Annex'"),
            {"u": za_uid},
        ).scalar()
        saved_row = db.session.execute(
            text("SELECT country_code, municipality_id FROM bil_property WHERE id = :p"),
            {"p": mix_pid},
        ).mappings().first()
        self.assertEqual(saved_row["country_code"], "BW")
        self.assertIsNone(saved_row["municipality_id"])

        # Persists Botswana independently of manager's ZA enrollment & ZA session!
        with za_client.session_transaction() as sess:
            sess["country_code"] = "ZA"
        edit_mix = za_client.get(f"/billing/property-owner/{mix_pid}/edit")
        self.assertEqual(edit_mix.status_code, 200)
        mix_doc = lxml_html.fromstring(edit_mix.get_data(as_text=True))
        self.assertEqual(mix_doc.xpath("//select[@id='edit-country']/option[@selected]/@value"), ["BW"])

        util_mix = za_client.get(f"/billing/utilities?property_id={mix_pid}")
        self.assertEqual(util_mix.status_code, 200)
        self.assertIn("Botswana", util_mix.get_data(as_text=True))
        self.assertIn("utilities-manual-charge-card", util_mix.get_data(as_text=True))


if __name__ == "__main__":
    unittest.main()
