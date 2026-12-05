"""Focused verification for PM Public Pages, Simplified Registration & Municipality Continuity.

Runs against guarded pg_temp tables on verified local PostgreSQL (ait_local_db):
zero mutations to permanent tables, zero schema migrations, zero production user changes.
"""
import os
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from dotenv import dotenv_values
from flask import Flask, g, url_for
from flask_login import LoginManager
from lxml import html as lxml_html
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import StaticPool
from werkzeug.exceptions import BadRequest

ROOT = Path(__file__).resolve().parents[1]


class PMPublicPagesAndRegistrationTests(unittest.TestCase):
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
        from app.extensions import csrf, db
        from app.auth.routes import auth_bp
        from app.bridge.routes import bridge_bp
        from app.modes.routes import modes_bp
        from app.payments.routes import payment_bp
        from app.program_billing.routes import billing_bp
        from app.models.auth import User

        self.app = Flask(
            __name__,
            template_folder=str(ROOT / "templates"),
            static_folder=str(ROOT / "static"),
        )
        self.app.config.update(
            SECRET_KEY="pm-public-pages-registration-test-secret",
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
        self.app.register_blueprint(billing_bp)
        self.app.register_blueprint(payment_bp)
        self.app.register_blueprint(bridge_bp)
        self.app.register_blueprint(modes_bp)

        self.ctx = self.app.app_context()
        self.ctx.push()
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
            "bil_platform_settings",
            "bil_property",
            "bil_owner_identity",
            "bil_property_ownership",
            "bil_meter",
            "bil_muni_account",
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

        db.session.execute(text("SET search_path TO pg_temp;"))
        db.session.execute(text("""
            INSERT INTO pg_temp.auth_subject
            SELECT * FROM public.auth_subject WHERE lower(slug) IN ('billing', 'budget');

            INSERT INTO pg_temp.ref_country_currency
            SELECT * FROM public.ref_country_currency WHERE upper(alpha2) IN ('ZA', 'GB', 'IN');
        """))
        from app.program_pricing import ensure_programme_tier_tariffs
        ensure_programme_tier_tariffs("billing", session=db.session)
        db.session.commit()

    def _register_pm_user(self, *, municipality: str, email: str, full_name: str, password: str = "ValidPass123!"):
        g.pop("_login_user", None)
        client = self.app.test_client()

        # 1) Public Pricing page
        p_res = client.get(f"/billing/price?municipality={municipality}")
        self.assertEqual(p_res.status_code, 200)
        p_html = p_res.get_data(as_text=True)
        self.assertIn("country_code=ZA", p_html)
        self.assertIn(f"municipality={municipality}", p_html)

        # 2) Registration GET
        r_get = client.get(
            f"/register?subject=billing&next=/billing/dashboard&country_code=ZA&municipality={municipality}"
        )
        self.assertEqual(r_get.status_code, 200)
        r_html = r_get.get_data(as_text=True)
        self.assertIn('name="country_code" value="ZA"', r_html)
        self.assertIn(f'name="municipality" value="{municipality}"', r_html)

        # 3) Validation retry preserves country_code and municipality
        r_bad = client.post(
            "/register",
            data={
                "subject": "billing",
                "role": "user",
                "next": "/billing/dashboard",
                "country_code": "ZA",
                "municipality": municipality,
                "full_name": full_name,
                "email": email,
                "password": "short",
            },
        )
        self.assertEqual(r_bad.status_code, 200)
        r_bad_html = r_bad.get_data(as_text=True)
        self.assertIn('name="country_code" value="ZA"', r_bad_html)
        self.assertIn(f'name="municipality" value="{municipality}"', r_bad_html)

        # 4) Registration POST -> decision -> Bridge
        r_post = client.post(
            "/register",
            data={
                "subject": "billing",
                "role": "user",
                "next": "/billing/dashboard",
                "country_code": "ZA",
                "municipality": municipality,
                "full_name": full_name,
                "email": email,
                "password": password,
            },
            follow_redirects=False,
        )
        self.assertEqual(r_post.status_code, 302)
        self.assertIn("/register/decision", r_post.location)
        self.assertIn("country_code=ZA", r_post.location)
        self.assertIn(f"municipality={municipality}", r_post.location)

        d_res = client.get(r_post.location, follow_redirects=False)
        self.assertEqual(d_res.status_code, 302)
        return client

    def test_1_about_page_wording_and_removed_outdated_claims(self):
        client = self.app.test_client()
        res = client.get("/billing/about")
        self.assertEqual(res.status_code, 200)
        body = res.get_data(as_text=True)
        doc = lxml_html.fromstring(body)
        text_content = " ".join(doc.text_content().split())

        # Exact required heading & introductory paragraphs
        self.assertIn("Why Choose Property Management?", text_content)
        self.assertIn(
            "AIT Property Management provides an integrated solution for property owners, landlords, rental agents and property managers throughout South Africa.",
            text_content,
        )
        self.assertIn(
            "Manage your properties, owners, tenants, lease agreements, rental accounts, payments and statements from one central platform.",
            text_content,
        )
        self.assertIn(
            "Automated municipal tariff calculations, reconciliation and METSOA are currently configured for eThekwini Municipality. Users in other municipalities can calculate utility charges independently and capture these amounts directly in their tenants' accounts.",
            text_content,
        )
        self.assertIn(
            "We welcome enquiries from other municipalities and countries. By providing sample municipal accounts and applicable tariff schedules, users can assist us in expanding our automated municipal billing coverage.",
            text_content,
        )

        # Retained CTA
        self.assertIn("See Pricing & Enroll", text_content)
        self.assertIn('href="/billing/price"', body)

        # Removed outdated/unsupported claims
        lower_text = text_content.lower()
        for forbidden in (
            "ai instantly extracts",
            "apex court",
            "prepaid meter trap",
            "prepaid meters are easily tampered",
            "system guarantees utilities",
            "with a single click",
        ):
            self.assertNotIn(forbidden, lower_text, f"Outdated claim still present: {forbidden}")

    def test_2_pricing_page_fixed_za_zar_municipality_dropdown_and_simplified_cards(self):
        client = self.app.test_client()
        res = client.get("/billing/price")
        self.assertEqual(res.status_code, 200)
        body = res.get_data(as_text=True)
        doc = lxml_html.fromstring(body)
        text_content = " ".join(doc.text_content().split())

        # Fixed South Africa & ZAR (not selectable country dropdown)
        self.assertEqual(doc.xpath("string(//*[@id='pm-fixed-country'])").strip(), "South Africa")
        self.assertEqual(doc.xpath("string(//*[@id='pm-fixed-currency'])").strip(), "ZAR")
        self.assertEqual(len(doc.xpath("//*[@id='uniform_country_selector']")), 0)

        # Municipality dropdown options
        option_labels = [opt.text_content().strip() for opt in doc.xpath("//*[@id='pm_municipality_selector']/option")]
        self.assertIn("eThekwini Municipality", option_labels)
        self.assertIn("Other Municipality", option_labels)

        # Registration offer displayed ONCE ONLY
        self.assertEqual(text_content.count("50 complimentary tokens"), 1)
        self.assertIn("FREE REGISTRATION — 50 complimentary tokens", text_content)

        # Three clean pricing cards
        self.assertIn("Tier 1 — Basic", text_content)
        self.assertIn("Without Utilities Management", text_content)
        self.assertIn("R50/month", text_content)

        self.assertIn("Tier 2 — Comprehensive", text_content)
        self.assertIn("With Utilities Management", text_content)
        self.assertIn("R75/month", text_content)

        self.assertIn("Tier 3 — Commercial", text_content)
        self.assertIn("Multiple independent clients", text_content)
        self.assertIn("Weighted monthly tariff", text_content)

        # Unified note & token rate
        self.assertIn(
            "All three tiers enjoy the same benefits provided by the Property Management programme. AIT automatically determines the applicable pricing tier based on usage.",
            text_content,
        )
        self.assertIn("1 token = R1", text_content)
        self.assertIn("Register & Get Started", text_content)

        # Removed once-off fees, currency conversion jargon, and duplicated info
        lower_text = text_content.lower()
        for removed in (
            "once-off",
            "exchange-rate",
            "country multiplier",
            "settlement conversion",
            "minimum wallet top-up",
            "per-statement",
        ):
            self.assertNotIn(removed, lower_text, f"Removed pricing text still present: {removed}")

        # Underlying international country & currency architecture remains intact
        from app.program_billing.pm_pricing import resolve_pm_local_currency
        from app.extensions import db
        gb_cur = resolve_pm_local_currency(country_code="GB", session=db.session)
        in_cur = resolve_pm_local_currency(country_code="IN", session=db.session)
        self.assertEqual((gb_cur["currency_code"], gb_cur["currency_symbol"]), ("GBP", "£"))
        self.assertEqual((in_cur["currency_code"], in_cur["currency_symbol"]), ("INR", "₹"))

    def test_3_simplified_registration_form_and_preservation_of_other_programmes(self):
        client = self.app.test_client()

        # PM registration form
        pm_res = client.get("/register?subject=billing&role=user&next=/billing/dashboard&country_code=ZA&municipality=ethekwini")
        self.assertEqual(pm_res.status_code, 200)
        pm_body = pm_res.get_data(as_text=True)
        pm_doc = lxml_html.fromstring(pm_body)
        pm_text = " ".join(pm_doc.text_content().split())

        self.assertIn("Register", pm_text)
        self.assertIn("Property Management", pm_text)
        self.assertNotIn("Billing • User", pm_text)
        self.assertEqual(len(pm_doc.xpath("//*[@id='pm-registration-pricing']")), 0)
        self.assertNotIn("complimentary tokens", pm_text.lower())
        self.assertNotIn("Comprehensive", pm_text)
        self.assertNotIn("Commercial", pm_text)
        # Retained short login guidance and password requirement
        self.assertIn("clicking the Login button", pm_text)
        self.assertIn("At least 8 characters.", pm_text)
        # Required inputs
        self.assertEqual(len(pm_doc.xpath("//input[@name='full_name']")), 1)
        self.assertEqual(len(pm_doc.xpath("//input[@name='email']")), 1)
        self.assertEqual(len(pm_doc.xpath("//input[@name='password']")), 1)
        self.assertEqual(pm_doc.xpath("string(//input[@name='country_code']/@value)"), "ZA")
        self.assertEqual(pm_doc.xpath("string(//input[@name='municipality']/@value)"), "ethekwini")

        # Other programme registration flow preserved untouched (e.g. BudgetCash)
        other_res = client.get("/register?subject=budget&role=user&next=/budget/dashboard")
        self.assertEqual(other_res.status_code, 200)
        other_body = other_res.get_data(as_text=True)
        other_doc = lxml_html.fromstring(other_body)
        other_text = " ".join(other_doc.text_content().split())
        self.assertIn("Budget • User", other_text)
        self.assertNotIn("Property Management", other_text)
        self.assertEqual(len(other_doc.xpath("//input[@name='municipality']")), 0)

    def test_4_registration_ethekwini_and_other_municipalities_once_off_tokens_and_continuity(self):
        from app.extensions import db
        from app.program_pricing import grant_once_registration_complimentary_tokens
        from app.program_billing.pm_municipality import get_user_registration_municipality

        for muni, email, name in (
            ("ethekwini", "ethekwini.mgr@example.com", "eThekwini Manager"),
            ("other", "other.mgr@example.com", "Other Municipality Manager"),
        ):
            self._register_pm_user(municipality=muni, email=email, full_name=name)

            row = db.session.execute(
                text("""
                    SELECT u.id AS user_id, ue.country_code, ue.local_currency, ue.status,
                           ue.local_amount_cents, ue.zar_amount_cents, ue.price_version,
                           w.balance AS wallet_balance
                      FROM "user" u
                      JOIN user_enrollment ue ON ue.user_id = u.id
                      JOIN auth_subject s ON s.id = ue.subject_id AND lower(s.slug) = 'billing'
                      LEFT JOIN ait_token_wallet w ON w.user_id = u.id
                     WHERE lower(u.email) = :e
                """),
                {"e": email},
            ).mappings().first()

            self.assertIsNotNone(row)
            self.assertEqual(row["country_code"], "ZA")
            self.assertEqual(row["local_currency"], "ZAR")
            self.assertEqual(row["status"], "active")
            self.assertEqual(row["local_amount_cents"], 0)
            self.assertEqual(row["zar_amount_cents"], 0)
            self.assertEqual(row["price_version"], f"pm-tariff:{muni}")
            self.assertEqual(row["wallet_balance"], 50)

            # Duplicate complimentary token allocation is prevented
            grant_once_registration_complimentary_tokens(row["user_id"], "billing", session=db.session)
            db.session.commit()
            bal_after = db.session.execute(
                text("SELECT balance FROM ait_token_wallet WHERE user_id = :u"),
                {"u": row["user_id"]},
            ).scalar()
            self.assertEqual(bal_after, 50)

            # Fresh subsequent session preserves ZA/ZAR and registration municipality
            self.assertEqual(
                get_user_registration_municipality(row["user_id"], session_dict={}, db_session=db.session),
                muni,
            )
            g.pop("_login_user", None)
            fresh = self.app.test_client()
            with patch("app.sace_activity.resolve_response", return_value=None):
                login_res = fresh.post("/login", data={"email": email, "password": "ValidPass123!"}, follow_redirects=False)
            self.assertEqual(login_res.status_code, 302)
            with self.app.test_request_context():
                wallet_url = url_for("payment_bp.wallet_topup", subject_slug="billing")
            w_res = fresh.get(wallet_url)
            self.assertEqual(w_res.status_code, 200)
            w_html = w_res.get_data(as_text=True)
            self.assertIn("R50 <span", w_html)
            self.assertIn(">ZAR</span>", w_html)

    def test_5_unsupported_municipality_protection_flexibility_and_manual_ledger_classification(self):
        from app.extensions import db
        from app.program_billing.pm_pricing import classify_manager_portfolio
        from app.program_billing.municipal_metsoa import build as metsoa_build
        from app.program_billing.utilities_reconciliation import reconcile as utilities_reconcile
        from app.program_billing.utilities_configuration import save as utilities_save

        # Register an 'Other Municipality' manager
        client = self._register_pm_user(
            municipality="other",
            email="capetown.mgr@example.com",
            full_name="Cape Town Manager",
        )
        uid = db.session.execute(
            text('SELECT id FROM "user" WHERE lower(email) = :e'),
            {"e": "capetown.mgr@example.com"},
        ).scalar()

        # Create two properties + tenant + manual utility ledger entries
        p1 = db.session.execute(
            text("""
                INSERT INTO bil_property (name, address, manager_id, is_archived, onboarding_status)
                VALUES ('Table View Flat', '10 Ocean Rd', :u, false, 'completed')
                RETURNING id
            """),
            {"u": uid},
        ).scalar()
        p2 = db.session.execute(
            text("""
                INSERT INTO bil_property (name, address, manager_id, is_archived, onboarding_status)
                VALUES ('Umhlanga Unit', '5 Lighthouse Rd', :u, false, 'completed')
                RETURNING id
            """),
            {"u": uid},
        ).scalar()
        owner_id = db.session.execute(
            text("""
                INSERT INTO bil_owner_identity (identity_type, display_name, identity_number, created_by)
                VALUES ('individual', 'Jane Owner', '8001015009087', :u)
                RETURNING id
            """),
            {"u": uid},
        ).scalar()
        db.session.execute(
            text("""
                INSERT INTO bil_property_ownership (property_id, owner_id, owner_name_snapshot, owner_type_snapshot, created_by)
                VALUES (:p1, :o, 'Jane Owner', 'individual', :u), (:p2, :o, 'Jane Owner', 'individual', :u)
            """),
            {"p1": p1, "p2": p2, "o": owner_id, "u": uid},
        )
        tenant_id = db.session.execute(
            text("INSERT INTO bil_tenant (property_id, name, is_active, rent_includes_metro) VALUES (:p1, 'Sam Tenant', true, 0) RETURNING id"),
            {"p1": p1},
        ).scalar()
        # Capture manual independently calculated utility charges directly in tenant ledger
        db.session.execute(
            text("""
                INSERT INTO bil_tenant_ledger (tenant_id, txn_date, kind, description, amount)
                VALUES (:t, '2026-12-01', 'charge', 'Water Charges', 320.00),
                       (:t, '2026-12-01', 'charge', 'Electricity Charges', 890.00),
                       (:t, '2026-12-01', 'charge', 'Other Utility Charges', 150.00)
            """),
            {"t": tenant_id},
        )
        db.session.commit()

        # 1) Manual utility charges in tenant ledger MUST NOT trigger Comprehensive classification
        summary = classify_manager_portfolio(uid, session=db.session, currency_code="ZAR")
        self.assertEqual(summary["classification"], "basic")
        self.assertEqual(summary["monthly_tariff"], Decimal("50.00"))
        self.assertEqual(summary["monthly_tariff_local"], "R50")

        # 2) Utilities Hub for Other Municipality property blocks eThekwini automated actions & guides to Ledger Hub
        uh_res = client.get(f"/billing/utilities?property_id={p1}")
        self.assertEqual(uh_res.status_code, 200)
        uh_html = uh_res.get_data(as_text=True)
        self.assertIn("utilities-unsupported-municipality-notice", uh_html)
        self.assertIn("Open Ledger Hub", uh_html)
        self.assertNotIn("Municipal Accounts", uh_html)

        # POSTing an automated utilities action (metsoa / accounts / readings) is blocked and redirected cleanly
        uh_post = client.post(
            "/billing/utilities",
            data={"property_id": str(p1), "billing_month": "2026-12", "action": "metsoa"},
            follow_redirects=False,
        )
        self.assertEqual(uh_post.status_code, 302)
        self.assertIn("/billing/utilities", uh_post.location)

        # Direct hits to eThekwini tariff / reconciliation / METSOA endpoints are refused (400)
        self.assertEqual(client.get(f"/metsoa/{p1}/2026-12").status_code, 400)
        self.assertEqual(client.get(f"/metsoa/{p1}/2026-12/pdf").status_code, 400)
        self.assertEqual(client.get(f"/billing/utilities/{p1}/consumption/2026-12").status_code, 400)

        with self.app.test_request_context():
            with patch("app.program_billing.metsoa_setup_safety.property_scope", return_value=p1):
                with self.assertRaises(BadRequest):
                    metsoa_build(p1, "2026-12")
                with self.assertRaises(BadRequest):
                    utilities_reconcile(p1, "2026-12")
                with self.assertRaises(BadRequest):
                    utilities_save(p1, {})

        # 3) Manager is NOT permanently locked to one municipality across all properties:
        # switching Property 2 (Umhlanga Unit) to eThekwini unlocks automated utilities for Property 2
        # while Property 1 (Table View Flat) remains protected as Other Municipality!
        switch_res = client.post(
            f"/billing/utilities?property_id={p2}",
            data={
                "property_id": str(p2),
                "billing_month": "2026-12",
                "action": "set_municipality",
                "municipality": "ethekwini",
            },
            follow_redirects=True,
        )
        self.assertEqual(switch_res.status_code, 200)
        p2_html = switch_res.get_data(as_text=True)
        self.assertNotIn("utilities-unsupported-municipality-notice", p2_html)
        self.assertIn("eThekwini Municipality", p2_html)

        # Property 1 is STILL Other Municipality & blocked from eThekwini METSOA
        self.assertEqual(client.get(f"/metsoa/{p1}/2026-12").status_code, 400)


if __name__ == "__main__":
    unittest.main()
