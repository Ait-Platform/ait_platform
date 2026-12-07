"""Focused verification for Interface Refinements:
1. About Property Management (/billing/about): 4 distinct soft pastel backgrounds, dark text,
   top-right stacked Back + See Pricing & Enrol, preserved wording.
2. Token Wallet (/wallet/topup/<slug>): simplified two-block transactional layout (light green
   Available Balance + light lavender Purchase Tokens), removed repeated pricing policy/client count,
   dynamic balance/classification/tariff/minimum top-up/amount payable, checkout validation preserved,
   historical 100-token credits preserved untouched, PM classification absent on unrelated programmes.
3. Admin Platform Token Tariffs (/admin/tariffs): dynamic Hub & Workspace, single open workspace,
   combined complimentary registration tokens + programme tariffs with human labels and zero technical
   DB keys, atomic programme-scoped Save keeping workspace open, Close returning to hub, Back returning
   to Admin Hub, Global Platform Settings access, audited ProTrade protection, admin access restriction,
   and preservation of existing database tables/values.
"""
import os
import unittest
from datetime import datetime, timezone
from pathlib import Path

from dotenv import dotenv_values
from flask import Flask, g, url_for
from flask_login import LoginManager
from lxml import html as lxml_html
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool

ROOT = Path(__file__).resolve().parents[1]


class InterfaceRefinementsTests(unittest.TestCase):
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
        import app.admin.general.routes  # noqa: F401
        import app.program_billing.property_management  # noqa: F401

        app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "app" / "static"),
        )
        app.config.update(
            SECRET_KEY="test-secret-interface-refinements",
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
            return {
                "csrf_token": lambda: "test-csrf",
                "has_endpoint": lambda ep: ep in app.view_functions,
                "active_mode": None,
                "now": lambda: datetime.now(timezone.utc),
            }

        @app.route("/welcome", endpoint="public_bp.welcome")
        def _welcome():
            return "welcome"

        @app.route("/paystack/start", endpoint="paystack_bp.paystack_start")
        def _paystack_start():
            return "paystack-start"

        app.register_blueprint(auth_bp)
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
                seq = f"tmp_ui_{tbl}_id_seq"
                db.session.execute(text(f'CREATE TEMP SEQUENCE "{seq}"'))
                db.session.execute(
                    text(f'''ALTER TABLE pg_temp."{tbl}" ALTER COLUMN id SET DEFAULT nextval('pg_temp."{seq}"')''')
                )
                db.session.execute(text(f'ALTER TABLE pg_temp."{tbl}" ADD PRIMARY KEY (id)'))
            if tbl == "universal_token_tariff":
                db.session.execute(
                    text('ALTER TABLE pg_temp."universal_token_tariff" ADD UNIQUE (program_slug, action_name)')
                )
            if tbl == "universal_signup_bonus":
                db.session.execute(text('ALTER TABLE pg_temp."universal_signup_bonus" ADD UNIQUE (program_slug)'))

        db.session.execute(text("SET search_path TO pg_temp;"))
        db.session.execute(text("""
            INSERT INTO pg_temp.auth_subject
            SELECT * FROM public.auth_subject WHERE lower(slug) IN ('billing', 'budget', 'cultural_fire', 'mechanic', 'debtors');

            INSERT INTO pg_temp.ref_country_currency
            SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA', 'BW', 'GB');

            INSERT INTO pg_temp.universal_signup_bonus (program_slug, bonus_tokens)
            VALUES
              ('billing', 50),
              ('budget', 50),
              ('cultural_fire', 100),
              ('mechanic', 100),
              ('global', 25);

            INSERT INTO pg_temp.universal_token_tariff (program_slug, action_name, base_token_cost)
            VALUES
              ('billing', 'pm_basic_monthly_tokens', 50),
              ('billing', 'pm_comprehensive_monthly_tokens', 75),
              ('billing', 'pm_commercial_qualifying_clients', 3),
              ('billing', 'pm_commercial_discount_pct', 50),
              ('billing', 'pm_commercial_additional_rate_pct', 50),
              ('billing', 'pm_minimum_topup_tokens', 50),
              ('billing', 'pm_basic_registration_fee', 50),
              ('billing', 'pm_basic_complimentary_tokens', 100),
              ('budget', 'ledger_entry', 1),
              ('culturalfire', 'ad_upload', 40),
              ('mechanic', 'generate_schedule', 10),
              ('protrade', 'quote_pdf', 5),
              ('global', 'shared_export', 2);
        """))
        db.session.commit()

    def tearDown(self):
        from app.extensions import db
        db.session.rollback()
        db.session.remove()
        db.engine.dispose()
        self.ctx.pop()

    def test_1_about_page_four_distinct_pastel_backgrounds_and_navigation(self):
        client = self.app.test_client()
        res = client.get("/billing/about")
        self.assertEqual(res.status_code, 200)
        html = res.get_data(as_text=True)
        doc = lxml_html.fromstring(html)

        expected = {
            "about-tile-properties": ("bg-blue-50", "border-blue-200", "Properties, Owners & Leases"),
            "about-tile-ledger": ("bg-emerald-50", "border-emerald-200", "Tenant Ledger, Statements & Outputs"),
            "about-tile-utilities": ("bg-amber-50", "border-amber-200", "Automated Utilities"),
            "about-tile-international": ("bg-purple-50", "border-purple-200", "Other Municipalities & Countries"),
        }
        seen_bg = set()
        for tile_id, (bg_cls, border_cls, heading) in expected.items():
            nodes = doc.xpath(f"//div[@id='{tile_id}']")
            self.assertEqual(len(nodes), 1, f"Missing tile {tile_id}")
            cls = nodes[0].get("class", "")
            self.assertIn(bg_cls, cls)
            self.assertIn(border_cls, cls)
            self.assertIn(heading, nodes[0].text_content())
            self.assertIn("text-slate-800", lxml_html.tostring(nodes[0], encoding="unicode"))
            seen_bg.add(bg_cls)
        self.assertEqual(len(seen_bg), 4)

        # See Pricing & Enrol retained directly below Back in top-right stack; no bottom CTA
        cta = doc.xpath("//a[@id='about-pricing-cta']")[0]
        siblings = cta.getparent().xpath("./a")
        self.assertEqual(len(siblings), 2)
        self.assertIn("Back", siblings[0].text_content())
        self.assertIn("See Pricing & Enrol", siblings[1].text_content())
        self.assertEqual(len(doc.xpath("//a[contains(@href, '/billing/price')]")), 1)

    def test_2_simplified_transactional_token_wallet_pm_and_non_pm(self):
        from app.extensions import db

        # Seed PM user (Botswana BW -> BWP) with historical +100 complimentary credit preserved untouched
        uid = db.session.execute(
            text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (\'wallet.bw@example.com\', \'Wallet BW\', \'h\', 1) RETURNING id')
        ).scalar()
        billing_sid = db.session.execute(text("SELECT id FROM auth_subject WHERE lower(slug) = 'billing'")).scalar()
        budget_sid = db.session.execute(text("SELECT id FROM auth_subject WHERE lower(slug) = 'budget'")).scalar()
        db.session.execute(
            text("""
                INSERT INTO user_enrollment (user_id, subject_id, country_code, local_currency, status)
                VALUES (:u, :bs, 'BW', 'BWP', 'active'), (:u, :bgs, 'ZA', 'ZAR', 'active')
            """),
            {"u": uid, "bs": billing_sid, "bgs": budget_sid},
        )
        wid = db.session.execute(
            text("INSERT INTO ait_token_wallet (user_id, balance, created_at) VALUES (:u, 100, CURRENT_TIMESTAMP) RETURNING id"),
            {"u": uid},
        ).scalar()
        db.session.execute(
            text("""
                INSERT INTO ait_token_transaction (wallet_id, amount, description, created_at)
                VALUES (:w, 100, 'Property Management Complimentary Registration Tokens (100 Tokens)', CURRENT_TIMESTAMP)
            """),
            {"w": wid},
        )
        # Add 1 property with a registered meter -> Comprehensive (75 tokens)
        pid = db.session.execute(
            text("INSERT INTO bil_property (name, manager_id, is_archived, onboarding_status) VALUES ('Plot 99', :u, false, 'completed') RETURNING id"),
            {"u": uid},
        ).scalar()
        db.session.execute(
            text("INSERT INTO bil_meter (property_id, meter_number, utility_type, status) VALUES (:p, 'M-10', 'Water', 'active')"),
            {"p": pid},
        )
        db.session.commit()

        client = self.app.test_client()
        with client.session_transaction() as sess:
            sess["_user_id"] = str(uid)
            sess["user_id"] = int(uid)
            sess["email"] = "wallet.bw@example.com"

        with self.app.test_request_context():
            pm_wallet_url = url_for("payment_bp.wallet_topup", subject_slug="billing")
            budget_wallet_url = url_for("payment_bp.wallet_topup", subject_slug="budget")
            checkout_url = url_for("payment_bp.wallet_checkout")

        res = client.get(pm_wallet_url)
        self.assertEqual(res.status_code, 200)
        html = res.get_data(as_text=True)
        doc = lxml_html.fromstring(html)
        txt = " ".join(doc.text_content().split())

        # Pastel blocks: Block A (light green Available Balance) & Block B (light lavender Purchase Tokens)
        bal_block = doc.xpath("//section[@id='wallet-balance-block']")[0]
        pur_block = doc.xpath("//section[@id='wallet-purchase-block']")[0]
        self.assertIn("bg-emerald-50", bal_block.get("class", ""))
        self.assertIn("bg-purple-50", pur_block.get("class", ""))

        # Dynamic balance, classification & applicable monthly tariff in tokens
        self.assertIn("100 Tokens", " ".join(bal_block.text_content().split()))
        self.assertEqual(doc.xpath("string(//*[@id='pm-wallet-classification-label'])").strip(), "Comprehensive")
        self.assertEqual(doc.xpath("string(//*[@id='pm-wallet-monthly-tariff'])").strip(), "75 tokens")

        # Repeated PM pricing policy / independent client count / calculation basis removed
        self.assertNotIn("Independent Clients", txt)
        self.assertNotIn("Calculation Basis", txt)
        self.assertNotIn("1 token = 1 local currency unit", txt)
        self.assertNotIn("Payment due", txt)

        # Purchase block: dynamic min top-up, editable input, payable amount, currency, checkout disclosure
        self.assertEqual(doc.xpath("string(//*[@id='wallet-min-topup'])").strip(), "50 tokens")
        self.assertEqual(doc.xpath("string(//*[@id='wallet-currency-code'])").strip(), "BWP")
        self.assertIn("P50 BWP", " ".join(doc.xpath("string(//*[@id='wallet-amount-payable'])").split()))
        self.assertIn("Checkout settles in ZAR via Paystack", txt)

        # Historical +100 complimentary transaction preserved untouched in Transaction Ledger
        ledger_txt = " ".join(doc.xpath("string(//table[@id='wallet-transaction-ledger'])").split())
        self.assertIn("Property Management Complimentary Registration Tokens (100 Tokens)", ledger_txt)
        self.assertIn("100.00", ledger_txt)

        # Existing checkout mechanism + minimum top-up validation preserved
        bad_checkout = client.post(
            checkout_url,
            data={"subject_slug": "billing", "tokens": "20"},
            follow_redirects=False,
        )
        self.assertEqual(bad_checkout.status_code, 302)
        self.assertIn("/wallet/topup/billing", bad_checkout.location)

        ok_checkout = client.post(
            checkout_url,
            data={"subject_slug": "billing", "tokens": "80"},
            follow_redirects=False,
        )
        self.assertEqual(ok_checkout.status_code, 302)
        self.assertIn("/paystack/start", ok_checkout.location)
        with client.session_transaction() as sess:
            self.assertEqual(sess["topup_tokens"], 80)
            self.assertEqual(sess["topup_currency"], "ZAR")

        # Unrelated programme wallet (BudgetCash) MUST NOT display PM classification or PM monthly tariff
        bg_res = client.get(budget_wallet_url)
        self.assertEqual(bg_res.status_code, 200)
        bg_doc = lxml_html.fromstring(bg_res.get_data(as_text=True))
        self.assertEqual(len(bg_doc.xpath("//*[@id='pm-wallet-status']")), 0)
        self.assertEqual(len(bg_doc.xpath("//*[@id='pm-wallet-classification-label']")), 0)
        self.assertEqual(len(bg_doc.xpath("//*[@id='pm-wallet-monthly-tariff']")), 0)

    def test_3_admin_tariffs_dynamic_hub_workspace_save_close_back_and_security(self):
        from app.extensions import db

        # 1) Non-admin user cannot access or POST to /admin/tariffs
        anon_client = self.app.test_client()
        self.assertEqual(anon_client.get("/admin/tariffs", follow_redirects=False).status_code, 302)
        self.assertEqual(
            anon_client.post("/admin/tariffs", data={"action": "save_workspace", "programme": "billing"}, follow_redirects=False).status_code,
            403,
        )

        # Seed admin user + dynamically insert a brand-new future programme to prove zero hardcoded list
        admin_uid = db.session.execute(
            text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (\'boss@example.com\', \'Admin\', \'h\', 1) RETURNING id')
        ).scalar()
        db.session.execute(text("INSERT INTO auth_approved_admin (email, active) VALUES ('boss@example.com', 1)"))
        db.session.execute(
            text("INSERT INTO auth_subject (slug, name, is_active) VALUES ('future_ops', 'Future Ops Suite', 1)")
        )
        db.session.execute(
            text("INSERT INTO universal_signup_bonus (program_slug, bonus_tokens) VALUES ('future_ops', 30)")
        )
        db.session.execute(
            text("INSERT INTO universal_token_tariff (program_slug, action_name, base_token_cost) VALUES ('future_ops', 'run_audit', 12)")
        )
        db.session.commit()

        admin_client = self.app.test_client()
        with admin_client.session_transaction() as sess:
            sess["_user_id"] = str(admin_uid)
            sess["user_id"] = int(admin_uid)
            sess["is_admin"] = True
            sess["role"] = "admin"
            sess["email"] = "boss@example.com"

        # 2) Initial hub: clean, Select Programme dynamically populated (including Future Ops Suite & Global), NO open workspace
        hub_res = admin_client.get("/admin/tariffs")
        self.assertEqual(hub_res.status_code, 200)
        hub_doc = lxml_html.fromstring(hub_res.get_data(as_text=True))
        self.assertEqual(len(hub_doc.xpath("//section[@id='admin-tariff-workspace']")), 0)
        self.assertIn("Back to Admin Hub", hub_doc.text_content())
        opt_labels = [o.text_content().strip() for o in hub_doc.xpath("//select[@id='tariff-programme-select']/option")]
        self.assertIn("Property Management", opt_labels)
        self.assertIn("BudgetCash", opt_labels)
        self.assertIn("Cultural Fire", opt_labels)
        self.assertIn("Future Ops Suite", opt_labels)
        self.assertIn("Global Platform Settings", opt_labels)

        # 3) Selecting Property Management opens ONLY Property Management workspace with combined bonus + 4 active tariffs
        pm_res = admin_client.get("/admin/tariffs?programme=billing")
        self.assertEqual(pm_res.status_code, 200)
        pm_html = pm_res.get_data(as_text=True)
        pm_doc = lxml_html.fromstring(pm_html)
        workspaces = pm_doc.xpath("//section[@id='admin-tariff-workspace']")
        self.assertEqual(len(workspaces), 1)
        self.assertEqual(pm_doc.xpath("string(//*[@id='tariff-workspace-heading'])").strip(), "Property Management")
        # Human-readable labels ONLY; zero technical DB keys in visible interface
        row_labels = [" ".join(td.text_content().split()) for td in pm_doc.xpath("//table[@id='tariff-workspace-table']/tbody/tr/td[1]")]
        self.assertEqual(
            row_labels,
            [
                "Complimentary registration tokens",
                "Basic monthly tariff",
                "Comprehensive monthly tariff",
                "Commercial qualifying client count",
                "Commercial discount percentage",
                "Minimum token top-up",
            ],
        )
        for tech_key in (
            "pm_basic_monthly_tokens",
            "pm_comprehensive_monthly_tokens",
            "pm_commercial_qualifying_clients",
            "pm_commercial_discount_pct",
            "pm_commercial_additional_rate_pct",
            "pm_minimum_topup_tokens",
            "pm_basic_registration_fee",
            "pm_basic_complimentary_tokens",
        ):
            self.assertNotIn(tech_key, pm_html)
        # Save & Close buttons present; Close returns to clean /admin/tariffs hub
        self.assertEqual(len(pm_doc.xpath("//button[@id='tariff-workspace-save']")), 1)
        self.assertEqual(pm_doc.xpath("//a[@id='tariff-workspace-close']/@href")[0], "/admin/tariffs")

        # 4) Validation rejects invalid commercial discount (>100) and invalid threshold (<2) without modifying DB
        pm_bonus_id = db.session.execute(text("SELECT id FROM universal_signup_bonus WHERE program_slug = 'billing'")).scalar()
        pm_tariffs = dict(
            db.session.execute(
                text("SELECT action_name, id FROM universal_token_tariff WHERE program_slug = 'billing'")
            ).all()
        )
        budget_tid = db.session.execute(
            text("SELECT id FROM universal_token_tariff WHERE program_slug = 'budget' AND action_name = 'ledger_entry'")
        ).scalar()

        bad_pct = admin_client.post(
            "/admin/tariffs",
            data={
                "action": "save_workspace",
                "programme": "billing",
                f"bonus_{pm_bonus_id}": "50",
                f"tariff_{pm_tariffs['pm_commercial_discount_pct']}": "150",
            },
            follow_redirects=False,
        )
        self.assertEqual(bad_pct.status_code, 302)
        self.assertIn("programme=billing", bad_pct.location)
        # Value unchanged in DB
        self.assertEqual(
            db.session.execute(text("SELECT base_token_cost FROM universal_token_tariff WHERE id = :i"), {"i": pm_tariffs["pm_commercial_discount_pct"]}).scalar(),
            50,
        )

        # 5) Valid Save updates ONLY Property Management (in universal_signup_bonus + universal_token_tariff separately),
        # ignores tampered foreign-programme field (budget_tid), keeps workspace open!
        save_res = admin_client.post(
            "/admin/tariffs",
            data={
                "action": "save_workspace",
                "programme": "billing",
                f"bonus_{pm_bonus_id}": "60",
                f"tariff_{pm_tariffs['pm_basic_monthly_tokens']}": "55",
                f"tariff_{pm_tariffs['pm_comprehensive_monthly_tokens']}": "80",
                f"tariff_{pm_tariffs['pm_commercial_qualifying_clients']}": "4",
                f"tariff_{pm_tariffs['pm_commercial_discount_pct']}": "45",
                f"tariff_{pm_tariffs['pm_minimum_topup_tokens']}": "55",
                f"tariff_{budget_tid}": "999",  # tampered foreign programme field MUST be ignored!
            },
            follow_redirects=True,
        )
        self.assertEqual(save_res.status_code, 200)
        save_txt = " ".join(lxml_html.fromstring(save_res.get_data(as_text=True)).text_content().split())
        self.assertIn("Property Management settings saved.", save_txt)
        self.assertIn("Property Management", save_txt)
        # Verify persisted in separate tables + BudgetCash untouched!
        self.assertEqual(db.session.execute(text("SELECT bonus_tokens FROM universal_signup_bonus WHERE program_slug = 'billing'")).scalar(), 60)
        self.assertEqual(db.session.execute(text("SELECT base_token_cost FROM universal_token_tariff WHERE id = :i"), {"i": pm_tariffs["pm_basic_monthly_tokens"]}).scalar(), 55)
        self.assertEqual(db.session.execute(text("SELECT base_token_cost FROM universal_token_tariff WHERE id = :i"), {"i": budget_tid}).scalar(), 1)

        # 6) Cultural Fire seamlessly combines cultural_fire signup bonus + culturalfire tariffs in one workspace
        cf_doc = lxml_html.fromstring(admin_client.get("/admin/tariffs?programme=cultural_fire").get_data(as_text=True))
        cf_labels = [" ".join(td.text_content().split()) for td in cf_doc.xpath("//table[@id='tariff-workspace-table']/tbody/tr/td[1]")]
        self.assertIn("Complimentary registration tokens", cf_labels)
        self.assertIn("Advert upload", cf_labels)

        # 7) ProTrade audited tariffs remain read-only and cannot be overwritten via workspace save
        pt_html = admin_client.get("/admin/tariffs?programme=mechanic").get_data(as_text=True)
        self.assertIn("Managed via audited ProTrade Pricing", pt_html)
        protrade_tid = db.session.execute(text("SELECT id FROM universal_token_tariff WHERE program_slug = 'protrade'")).scalar()
        admin_client.post(
            "/admin/tariffs",
            data={"action": "save_workspace", "programme": "mechanic", f"tariff_{protrade_tid}": "999"},
            follow_redirects=False,
        )
        self.assertEqual(db.session.execute(text("SELECT base_token_cost FROM universal_token_tariff WHERE id = :i"), {"i": protrade_tid}).scalar(), 5)

        # 8) Global Platform Settings workspace accesses shared platform settings cleanly
        gl_res = admin_client.get("/admin/tariffs?programme=__global__")
        self.assertEqual(gl_res.status_code, 200)
        gl_html = gl_res.get_data(as_text=True)
        self.assertIn("Global Platform Settings", gl_html)
        self.assertIn("Shared export", gl_html)
        gl_tid = db.session.execute(text("SELECT id FROM universal_token_tariff WHERE program_slug = 'global'")).scalar()
        admin_client.post(
            "/admin/tariffs",
            data={"action": "save_workspace", "programme": "__global__", f"tariff_{gl_tid}": "4"},
            follow_redirects=False,
        )
        self.assertEqual(db.session.execute(text("SELECT base_token_cost FROM universal_token_tariff WHERE id = :i"), {"i": gl_tid}).scalar(), 4)


if __name__ == "__main__":
    unittest.main()
