"""Stage 2 focused verification for ProTrade Public Pages, Simplified Registration,
Central Admin Tariffs, Bridge Routing, and Wallet Integration.

Runs against guarded pg_temp tables on verified local PostgreSQL (ait_local_db):
zero mutations to permanent tables, zero schema migrations, zero production user changes.
"""
from __future__ import annotations

import os
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from dotenv import dotenv_values
from flask import Flask
from flask_login import LoginManager
from lxml import html as lxml_html
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool

ROOT = Path(__file__).resolve().parents[1]


class ProTradeStage2PublicTariffsWalletTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raw = os.environ.get("PM_LEASE_TEST_DATABASE_URL") or dotenv_values(ROOT / ".env").get("DATABASE_URL", "")
        if not raw:
            raise unittest.SkipTest("Verified local PostgreSQL configuration required")
        target = make_url(raw.replace("postgres://", "postgresql://", 1))
        if target.database != "ait_local_db" or target.host not in ("localhost", "127.0.0.1", "::1"):
            raise RuntimeError(f"Refusing to run against non-local database: {target.host}/{target.database}")
        cls.db_url = raw.replace("postgres://", "postgresql://", 1)

    def setUp(self):
        from app.admin import admin_bp
        from app.auth.routes import auth_bp
        from app.bridge.routes import bridge_bp
        from app.extensions import csrf, db
        from app.models.auth import User
        from app.modes.routes import modes_bp
        from app.payments.routes import payment_bp
        from app.program_mechanic import mechanic_bp

        self.app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "static"),
        )
        self.app.config.update(
            SECRET_KEY="pt-stage2-test-secret",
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
        self.app.register_blueprint(modes_bp)
        self.app.register_blueprint(admin_bp)

        self.ctx = self.app.app_context()
        self.ctx.push()
        sace_patch = patch("app.sace_activity.resolve_response", return_value=None)
        sace_patch.start()
        self.addCleanup(sace_patch.stop)
        self.addCleanup(db.engine.dispose)
        self.addCleanup(self.ctx.pop)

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
            "protrade_pricing_revision",
            "protrade_vat_rate",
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
                seq = f"tmp_pt2_{tbl}_id_seq"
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

        if not db.session.execute(text("SELECT to_regclass('pg_temp.protrade_vat_rate')")).scalar():
            db.session.execute(text("""
                CREATE TEMP TABLE protrade_vat_rate (
                    id serial PRIMARY KEY,
                    rate numeric(5,2) NOT NULL DEFAULT 15.00,
                    effective_date date NOT NULL DEFAULT CURRENT_DATE,
                    user_id integer,
                    reason text,
                    created_at timestamp DEFAULT CURRENT_TIMESTAMP
                )
            """))

        db.session.execute(text("SET search_path TO pg_temp;"))
        db.session.execute(text("""
            INSERT INTO pg_temp.auth_subject
            SELECT * FROM public.auth_subject WHERE lower(slug) IN ('billing', 'mechanic', 'budget');

            INSERT INTO pg_temp.ref_country_currency
            SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA', 'GB', 'IN', 'US');

            INSERT INTO pg_temp.universal_signup_bonus (program_slug, bonus_tokens)
            VALUES ('billing', 50);

            INSERT INTO pg_temp.universal_token_tariff (program_slug, action_name, base_token_cost) VALUES
                ('protrade', 'quote', 10),
                ('protrade', 'invoice', 10),
                ('protrade', 'soa', 10),
                ('protrade', 'boq_section', 25);
        """))

        from app.program_pricing import ensure_programme_tier_tariffs
        ensure_programme_tier_tariffs("billing", session=db.session)
        ensure_programme_tier_tariffs("mechanic", session=db.session)
        db.session.commit()

    def test_1_about_page_four_pastel_sections_without_obsolete_copy(self):
        client = self.app.test_client()
        res = client.get("/mechanic/about")
        self.assertEqual(res.status_code, 200)
        html_str = res.get_data(as_text=True)
        doc = lxml_html.fromstring(html_str)
        page_txt = " ".join(doc.text_content().split())

        # ProTrade branding + PM-aligned 4 pastel sections
        self.assertIn("ProTrade", page_txt)
        self.assertNotIn("ProTrade (Mechanic)", page_txt)
        for tile_id, expected_heading, pastel_cls in (
            ("pt-about-tile-business", "Business and Shop Management", "bg-blue-50"),
            ("pt-about-tile-pricing-quotes", "Trade-specific Price Lists and Quotations", "bg-emerald-50"),
            ("pt-about-tile-invoices-soa", "Invoices and Statements of Account", "bg-amber-50"),
            ("pt-about-tile-boq", "Multi-trade Bill of Quantities (BOQ)", "bg-purple-50"),
        ):
            nodes = doc.xpath(f"//*[@id='{tile_id}']")
            self.assertEqual(len(nodes), 1, f"Missing tile {tile_id}")
            self.assertIn(pastel_cls, nodes[0].attrib.get("class", ""))
            self.assertIn(expected_heading, " ".join(nodes[0].text_content().split()))

        # Obsolete vehicle-only and AI intake descriptions completely removed
        for obsolete in (
            "AI-Powered Intake",
            "license disk",
            "Repair Tracker",
            "from the moment a car pulls in",
            "VIN",
        ):
            self.assertNotIn(obsolete, page_txt)

    def test_2_pricing_page_dynamic_tariffs_pre_activation_disclosure_and_no_franchisee_leak(self):
        from app.extensions import db

        client = self.app.test_client()

        # Default ZA / ZAR
        res = client.get("/mechanic/price?country_code=ZA")
        self.assertEqual(res.status_code, 200)
        html_str = res.get_data(as_text=True)
        doc = lxml_html.fromstring(html_str)
        page_txt = " ".join(doc.text_content().split())

        # Free registration + dynamic 50 complimentary tokens (no once-off fee, no 100 tokens)
        self.assertIn("FREE REGISTRATION — 50 complimentary tokens", page_txt)
        self.assertNotIn("Once-Off Registration", page_txt)
        self.assertNotIn("100 Tokens", page_txt)

        # Two-card Basic (50) and Comprehensive (75) pricing
        self.assertEqual(doc.xpath("string(//*[@id='pt-basic-price'])").strip(), "R50/month")
        self.assertEqual(doc.xpath("string(//*[@id='pt-comprehensive-price'])").strip(), "R75/month")
        self.assertEqual(doc.xpath("string(//*[@id='pt-one-token-rate'])").strip(), "1 token = R1")

        # Pre-activation disclosure distinguishes proposed monthly pricing from current transaction charges
        notice = doc.xpath("//*[@id='pt-pre-activation-notice']")
        self.assertEqual(len(notice), 1)
        notice_txt = " ".join(notice[0].text_content().split())
        self.assertIn("proposed", notice_txt.lower())
        self.assertIn("not yet active", notice_txt.lower())
        self.assertIn("Quotation", notice_txt)
        self.assertIn("BOQ section", notice_txt)
        self.assertIn("25 tokens", notice_txt)

        # Zero Franchisee commercial discount rules disclosed publicly
        lower_txt = page_txt.lower()
        for forbidden in ("franchisee", "franchise", "50% discount", "commercial discount", "3 independent", "qualifying clients"):
            self.assertNotIn(forbidden, lower_txt)

        # Country switching renders 1:1 local currency (GB -> £) independent of subject_country_price
        gb_res = client.get("/mechanic/price?country_code=GB")
        self.assertEqual(gb_res.status_code, 200)
        gb_doc = lxml_html.fromstring(gb_res.get_data(as_text=True))
        self.assertEqual(gb_doc.xpath("string(//*[@id='pt-currency-display'])").strip(), "GBP")
        self.assertEqual(gb_doc.xpath("string(//*[@id='pt-basic-price'])").strip(), "£50/month")
        self.assertEqual(gb_doc.xpath("string(//*[@id='pt-comprehensive-price'])").strip(), "£75/month")
        self.assertEqual(gb_doc.xpath("string(//*[@id='pt-one-token-rate'])").strip(), "1 token = £1")
        self.assertIn("country_code=GB", gb_doc.xpath("//a[@id='register_btn']/@href")[0])

        # Updating central Admin tariffs dynamically updates public Pricing page immediately
        db.session.execute(
            text("UPDATE universal_token_tariff SET base_token_cost = 60 WHERE program_slug = 'mechanic' AND action_name = 'pt_basic_monthly_tokens'")
        )
        db.session.execute(
            text("UPDATE universal_token_tariff SET base_token_cost = 90 WHERE program_slug = 'mechanic' AND action_name = 'pt_comprehensive_monthly_tokens'")
        )
        db.session.execute(
            text("UPDATE universal_signup_bonus SET bonus_tokens = 40 WHERE program_slug = 'mechanic'")
        )
        db.session.commit()

        dyn_doc = lxml_html.fromstring(client.get("/mechanic/price?country_code=ZA").get_data(as_text=True))
        self.assertEqual(dyn_doc.xpath("string(//*[@id='pt-basic-price'])").strip(), "R60/month")
        self.assertEqual(dyn_doc.xpath("string(//*[@id='pt-comprehensive-price'])").strip(), "R90/month")
        self.assertIn("FREE REGISTRATION — 40 complimentary tokens", " ".join(dyn_doc.text_content().split()))

    def test_3_simplified_registration_country_persistence_once_only_bonus_and_bridge_routing(self):
        from app.extensions import db
        from app.program_pricing import grant_once_registration_complimentary_tokens

        client = self.app.test_client()

        # GET /register?subject=mechanic renders ProTrade subtitle + Country selector
        get_res = client.get("/register?subject=mechanic&country_code=GB")
        self.assertEqual(get_res.status_code, 200)
        reg_doc = lxml_html.fromstring(get_res.get_data(as_text=True))
        self.assertIn("ProTrade", reg_doc.text_content())
        self.assertEqual(len(reg_doc.xpath("//select[@id='country_code']")), 1)
        self.assertEqual(reg_doc.xpath("//select[@id='country_code']/option[@selected]/@value"), ["GB"])

        # POST simplified free registration -> persists country/currency, grants 50 tokens ONCE, routes via Bridge -> ProTrade
        post_res = client.post(
            "/register",
            data={
                "subject": "mechanic",
                "full_name": "Sipho Dlamini",
                "email": "sipho.pt@example.com",
                "password": "StrongPassword123",
                "country_code": "GB",
            },
            follow_redirects=False,
        )
        self.assertEqual(post_res.status_code, 302)
        self.assertIn("/register/decision", post_res.location)

        dec_res = client.get(post_res.location, follow_redirects=False)
        self.assertEqual(dec_res.status_code, 302)
        self.assertIn("/dashboard", dec_res.location)

        # Verify user, persisted enrollment country/currency, zero once-off fee, and exact 50 tokens granted
        uid = db.session.execute(
            text('SELECT id FROM "user" WHERE lower(email) = \'sipho.pt@example.com\'')
        ).scalar_one()
        enr = db.session.execute(
            text(
                """
                SELECT ue.status, ue.country_code, ue.local_currency,
                       ue.local_amount_cents, ue.zar_amount_cents, ue.price_version
                  FROM user_enrollment ue
                  JOIN auth_subject s ON s.id = ue.subject_id
                 WHERE ue.user_id = :uid AND lower(s.slug) = 'mechanic'
                """
            ),
            {"uid": uid},
        ).mappings().first()
        self.assertIsNotNone(enr)
        self.assertEqual(enr["status"], "active")
        self.assertEqual(enr["country_code"], "GB")
        self.assertEqual(enr["local_currency"], "GBP")
        self.assertEqual(enr["local_amount_cents"], 0)
        self.assertEqual(enr["zar_amount_cents"], 0)
        self.assertEqual(enr["price_version"], "pt-tariff")

        bal = db.session.execute(
            text("SELECT balance FROM ait_token_wallet WHERE user_id = :uid"),
            {"uid": uid},
        ).scalar_one()
        self.assertEqual(bal, 50)

        # Repeat complimentary grant attempt is strictly idempotent (no duplicate bonus)
        granted_again, amt_again = grant_once_registration_complimentary_tokens(uid, "mechanic", session=db.session)
        db.session.commit()
        self.assertFalse(granted_again)
        self.assertEqual(amt_again, 0)
        self.assertEqual(
            db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = :uid"), {"uid": uid}).scalar_one(),
            50,
        )

        # Bridge tile routes directly to ProTrade dashboard (/mechanic/dashboard)
        with patch("app.sace_activity.resolve_response", return_value=None):
            bridge_res = client.get("/bridge", follow_redirects=False)
        self.assertEqual(bridge_res.status_code, 200)
        bridge_doc = lxml_html.fromstring(bridge_res.get_data(as_text=True))
        pt_links = bridge_doc.xpath("//a[@href='/mechanic/dashboard']")
        self.assertTrue(len(pt_links) >= 1, "Bridge must route directly to /mechanic/dashboard")

        # Existing AIT user (with pre-existing balance 120) registering for ProTrade receives ZERO duplicate complimentary tokens
        from werkzeug.security import generate_password_hash
        existing_uid = db.session.execute(
            text(
                'INSERT INTO "user" (email, name, password_hash, is_active) '
                "VALUES ('existing.ait@example.com', 'Existing User', :h, 1) RETURNING id"
            ),
            {"h": generate_password_hash("ExistingPass123")},
        ).scalar_one()
        db.session.execute(
            text("INSERT INTO ait_token_wallet (user_id, balance) VALUES (:uid, 120)"),
            {"uid": existing_uid},
        )
        db.session.commit()

        existing_client = self.app.test_client()
        ex_res = existing_client.post(
            "/register",
            data={
                "subject": "mechanic",
                "full_name": "Existing User",
                "email": "existing.ait@example.com",
                "password": "ExistingPass123",
                "country_code": "IN",
            },
            follow_redirects=False,
        )
        self.assertEqual(ex_res.status_code, 302)
        self.assertIn("/dashboard", ex_res.location)
        # Wallet remains strictly 120 (no duplicate complimentary grant)
        self.assertEqual(
            db.session.execute(text("SELECT balance FROM ait_token_wallet WHERE user_id = :uid"), {"uid": existing_uid}).scalar_one(),
            120,
        )
        # Enrollment country & currency persisted accurately for existing user
        ex_enr = db.session.execute(
            text(
                """
                SELECT ue.country_code, ue.local_currency, ue.status
                  FROM user_enrollment ue
                  JOIN auth_subject s ON s.id = ue.subject_id
                 WHERE ue.user_id = :uid AND lower(s.slug) = 'mechanic'
                """
            ),
            {"uid": existing_uid},
        ).mappings().first()
        self.assertEqual((ex_enr["country_code"], ex_enr["local_currency"], ex_enr["status"]), ("IN", "INR", "active"))

    def test_4_admin_tariffs_protrade_workspace_crud_bounds_and_legacy_readonly_preservation(self):
        from app.extensions import db
        from app.program_mechanic.pt_pricing import pt_pricing_config
        from app.program_pricing import active_programme_pricing_slugs

        # While PT subscription activation is OFF, active_programme_pricing_slugs remains PM-only
        self.assertEqual(active_programme_pricing_slugs(), ("billing",))

        admin_uid = db.session.execute(
            text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (\'admin.pt@example.test\', \'Admin\', \'h\', 1) RETURNING id')
        ).scalar_one()
        db.session.execute(text("INSERT INTO auth_approved_admin (email, active) VALUES ('admin.pt@example.test', 1)"))
        db.session.commit()

        admin_client = self.app.test_client()
        with admin_client.session_transaction() as sess:
            sess["_user_id"] = str(admin_uid)
            sess["user_id"] = int(admin_uid)
            sess["is_admin"] = True
            sess["role"] = "admin"
            sess["email"] = "admin.pt@example.test"

        # Open ProTrade workspace (/admin/tariffs?programme=mechanic)
        res = admin_client.get("/admin/tariffs?programme=mechanic")
        self.assertEqual(res.status_code, 200)
        html_str = res.get_data(as_text=True)
        doc = lxml_html.fromstring(html_str)
        self.assertEqual(doc.xpath("string(//*[@id='tariff-workspace-heading'])").strip(), "ProTrade")

        row_labels = [" ".join(td.text_content().split()) for td in doc.xpath("//table[@id='tariff-workspace-table']/tbody/tr/td[1]")]
        self.assertEqual(
            row_labels[:6],
            [
                "Complimentary registration tokens",
                "Basic monthly tariff",
                "Comprehensive monthly tariff",
                "Franchisee qualifying clients",
                "Franchisee commercial discount",
                "Minimum token purchase",
            ],
        )
        # Legacy audited protrade transaction tariffs remain read-only below
        self.assertIn("Managed via audited ProTrade Pricing", html_str)
        for tech_key in (
            "pt_basic_monthly_tokens",
            "pt_comprehensive_monthly_tokens",
            "pt_commercial_qualifying_clients",
            "pt_commercial_discount_pct",
            "pt_minimum_topup_tokens",
        ):
            self.assertNotIn(tech_key, html_str)

        pt_bonus_id = db.session.execute(
            text("SELECT id FROM universal_signup_bonus WHERE program_slug = 'mechanic'")
        ).scalar_one()
        pt_tariffs = dict(
            db.session.execute(
                text("SELECT action_name, id FROM universal_token_tariff WHERE program_slug = 'mechanic'")
            ).all()
        )
        legacy_quote_id = db.session.execute(
            text("SELECT id FROM universal_token_tariff WHERE program_slug = 'protrade' AND action_name = 'quote'")
        ).scalar_one()

        # Bounds check rejects discount > 100 and qualifying clients < 2 without mutating DB
        bad_res = admin_client.post(
            "/admin/tariffs",
            data={
                "action": "save_workspace",
                "programme": "mechanic",
                f"bonus_{pt_bonus_id}": "50",
                f"tariff_{pt_tariffs['pt_commercial_discount_pct']}": "150",
            },
            follow_redirects=False,
        )
        self.assertEqual(bad_res.status_code, 302)
        self.assertEqual(pt_pricing_config(session=db.session).commercial_discount_pct, 50)

        # Valid save updates all 6 ProTrade settings cleanly and leaves PM and legacy protrade rows untouched
        ok_res = admin_client.post(
            "/admin/tariffs",
            data={
                "action": "save_workspace",
                "programme": "mechanic",
                f"bonus_{pt_bonus_id}": "45",
                f"tariff_{pt_tariffs['pt_basic_monthly_tokens']}": "55",
                f"tariff_{pt_tariffs['pt_comprehensive_monthly_tokens']}": "85",
                f"tariff_{pt_tariffs['pt_commercial_qualifying_clients']}": "4",
                f"tariff_{pt_tariffs['pt_commercial_discount_pct']}": "40",
                f"tariff_{pt_tariffs['pt_minimum_topup_tokens']}": "60",
                f"tariff_{legacy_quote_id}": "999",  # read-only audited row MUST NOT change
            },
            follow_redirects=True,
        )
        self.assertEqual(ok_res.status_code, 200)
        cfg = pt_pricing_config(session=db.session)
        self.assertEqual(cfg.complimentary_tokens, 45)
        self.assertEqual(cfg.basic_monthly_tokens, Decimal("55.00"))
        self.assertEqual(cfg.comprehensive_monthly_tokens, Decimal("85.00"))
        self.assertEqual(cfg.commercial_qualifying_clients, 4)
        self.assertEqual(cfg.commercial_discount_pct, 40)
        self.assertEqual(cfg.minimum_topup_tokens, 60)

        # Legacy protrade quote cost untouched (still 10) and PM basic tariff untouched (still 50)
        self.assertEqual(
            db.session.execute(text("SELECT base_token_cost FROM universal_token_tariff WHERE id = :i"), {"i": legacy_quote_id}).scalar_one(),
            10,
        )
        self.assertEqual(
            db.session.execute(
                text("SELECT base_token_cost FROM universal_token_tariff WHERE program_slug = 'billing' AND action_name = 'pm_basic_monthly_tokens'")
            ).scalar_one(),
            50,
        )

    def test_5_protrade_wallet_topup_local_currency_min_validation_and_global_ledger(self):
        from app.extensions import db

        uid = db.session.execute(
            text('INSERT INTO "user" (email, name, password_hash, is_active) VALUES (\'wallet.pt@example.test\', \'Wallet User\', \'h\', 1) RETURNING id')
        ).scalar_one()
        mech_sid = db.session.execute(
            text("SELECT id FROM auth_subject WHERE lower(slug) = 'mechanic' LIMIT 1")
        ).scalar_one()
        db.session.execute(
            text(
                "INSERT INTO user_enrollment (user_id, subject_id, status, country_code, local_currency, local_amount_cents, zar_amount_cents) "
                "VALUES (:uid, :sid, 'active', 'GB', 'GBP', 0, 0)"
            ),
            {"uid": uid, "sid": mech_sid},
        )
        wid = db.session.execute(
            text("INSERT INTO ait_token_wallet (user_id, balance) VALUES (:uid, 50) RETURNING id"),
            {"uid": uid},
        ).scalar_one()
        db.session.execute(
            text(
                "INSERT INTO ait_token_transaction (wallet_id, amount, description) "
                "VALUES (:wid, 50, 'ProTrade Complimentary Registration Tokens (50 Tokens)')"
            ),
            {"wid": wid},
        )
        db.session.commit()

        client = self.app.test_client()
        with client.session_transaction() as sess:
            sess["_user_id"] = str(uid)
            sess["user_id"] = int(uid)
            sess["email"] = "wallet.pt@example.test"

        # GET /payments/wallet/topup/mechanic uses global wallet, 1:1 GBP display, min 50 tokens, editable input & ledger
        res = client.get("/payments/wallet/topup/mechanic")
        self.assertEqual(res.status_code, 200)
        doc = lxml_html.fromstring(res.get_data(as_text=True))
        self.assertEqual(doc.xpath("string(//*[@id='wallet-min-topup'])").strip(), "50 tokens")
        self.assertEqual(doc.xpath("string(//*[@id='wallet-currency-code'])").strip(), "GBP")
        self.assertIn("£50", doc.xpath("string(//*[@id='wallet-amount-payable'])"))
        self.assertEqual(doc.xpath("//input[@id='billing-topup-tokens']/@min"), ["50"])
        self.assertIn("ProTrade Complimentary Registration Tokens", doc.text_content())

        # Submitting below minimum (e.g. 25 < 50) is blocked cleanly and redirected back to wallet top-up
        low_res = client.post(
            "/payments/wallet/checkout",
            data={"subject_slug": "mechanic", "tokens": "25", "zar_price_cents": "100"},
            follow_redirects=False,
        )
        self.assertEqual(low_res.status_code, 302)
        self.assertIn("/payments/wallet/topup/mechanic", low_res.location)

        # Submitting valid custom top-up (e.g. 80 >= 50) ignores tampered zar_price_cents and scales server-side
        ok_res = client.post(
            "/payments/wallet/checkout",
            data={"subject_slug": "mechanic", "tokens": "80", "zar_price_cents": "1"},
            follow_redirects=False,
        )
        self.assertEqual(ok_res.status_code, 302)
        self.assertIn("/paystack/start", ok_res.location)
        self.assertIn("subject=mechanic_topup", ok_res.location)
        with client.session_transaction() as sess:
            self.assertEqual(sess["topup_tokens"], 80)
            self.assertEqual(sess["topup_amount_cents"], 8000)
            self.assertEqual(sess["topup_currency"], "ZAR")


if __name__ == "__main__":
    unittest.main()
