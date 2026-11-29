import os, sys, json, hashlib, socket, ipaddress, subprocess, argparse
from pathlib import Path
from decimal import Decimal
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from alembic.config import Config
from alembic.script import ScriptDirectory
from alembic.runtime.migration import MigrationContext

APPLY = False
EXPECTED_COMMIT = None
OWNER = "rcm_owner_cardinality_004"
HOST = "dpg-d4bkqsf5r7bs73989ia0-a"
TARGET = "rcm_commercial_payment_003"
PARENT = "rcm_policy_storage_001"
EXCLUDED = {"rcm_home_payment_002", "global_pricing_review_001"}

def require(condition, message):
    if not condition:
        raise SystemExit("STOP: " + message)

def ancestors(scripts, heads):
    found, pending = set(), list(heads)
    while pending:
        name = pending.pop()
        if name in found:
            continue
        revision = scripts.get_revision(name)
        require(revision is not None, "Unknown recorded revision: " + name)
        found.add(revision.revision)
        pending.extend(revision._all_down_revisions)
    return found

def report_paystack_mode(conn, schema="public"):
    """Read-only diagnostic using the same case/whitespace rules as the app.

    Never reveal credentials or silently choose among duplicate case variants.
    schema is supplied only by trusted callers (local tests use a temp schema).
    """
    table = conn.dialect.identifier_preparer.quote_schema(schema) + ".system_settings"
    rows = conn.execute(sa.text(
        "SELECT key,value FROM " + table +
        " WHERE lower(key)=lower(:key) ORDER BY key"),
        {"key": "paystack_mode_retire"}).mappings().all()
    modes = [(row["value"] or "").lower() for row in rows]
    if not rows:
        mode = "missing"
    elif len(rows) > 1:
        mode = "ambiguous"
    else:
        mode = modes[0] if modes[0] in ("live", "test", "sandbox") else "invalid"
    print("RCM Paystack matching setting names:", [row["key"] for row in rows])
    print("RCM Paystack mode:", mode)
    if mode == "ambiguous":
        print("Configuration review required: duplicate case-insensitive mode keys. No setting changed.")
    return mode

def run():
    require(EXPECTED_COMMIT is not None and len(EXPECTED_COMMIT) == 40 and all(c in "0123456789abcdef" for c in EXPECTED_COMMIT), "Supply the exact approved deployed commit SHA.")
    require(APPLY is False, "This block is read-only; APPLY must remain False.")
    require(os.environ.get("RENDER") == "true", "Run in the deployed Render service.")
    require(os.environ.get("RENDER_GIT_COMMIT", "").lower() == EXPECTED_COMMIT,
            "Render has not deployed the approved commit " + EXPECTED_COMMIT)
    root = Path.cwd()
    require((root / "AGENT.md").is_file() and (root / "migrations/versions").is_dir(),
            "Run from the deployed repository root.")
    if (root / ".git").exists():
        git_head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        require(git_head == EXPECTED_COMMIT, "Git HEAD differs from the deployed commit.")
    print("Deployed commit:", EXPECTED_COMMIT)

    cfg = Config()
    cfg.set_main_option("script_location", str(root / "migrations"))
    cfg.attributes["skip_app_metadata"] = True
    scripts = ScriptDirectory.from_config(cfg)
    owner_revision = scripts.get_revision(OWNER)
    require(owner_revision.down_revision == PARENT and not owner_revision.dependencies, "Unexpected owner migration dependency chain.")
    owner_source = owner_revision.module
    target = scripts.get_revision(TARGET)
    require(target.down_revision == PARENT and not target.dependencies,
            "Unexpected target dependency chain.")

    raw = os.environ.get("DATABASE_URL")
    require(bool(raw), "Assigned DATABASE_URL is missing.")
    if raw.startswith("postgres://"):
        raw = "postgresql://" + raw[len("postgres://"):]
    url = make_url(raw)
    require(url.get_backend_name() == "postgresql", "PostgreSQL is required.")
    require((url.host, url.database, url.port or 5432) ==
            (HOST, "ait_platform_db", 5432), "Configured connection identity mismatch.")
    engine = sa.create_engine(url, connect_args={"connect_timeout": 10},
                              poolclass=sa.pool.NullPool)
    try:
        with engine.connect() as conn:
            tx = conn.begin()
            try:
                conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                conn.exec_driver_sql("SET LOCAL lock_timeout='5s'")
                conn.exec_driver_sql("SET LOCAL statement_timeout='30s'")
                identity = conn.execute(sa.text("""
                    SELECT current_database() AS database, session_user AS login,
                      current_user AS effective_role, current_setting('role') AS active_role,
                      current_schema() AS schema, inet_server_addr()::text AS server_address,
                      inet_server_port() AS port, current_setting('server_version') AS version,
                      current_setting('transaction_read_only') AS read_only
                """)).mappings().one()
                expected = dict(database="ait_platform_db", login="aitplatformdb_retirement",
                    effective_role="ait_platform_db_user", active_role="ait_platform_db_user",
                    schema="public", port=5432, read_only="on")
                for key, value in expected.items():
                    require(identity[key] == value, "Identity mismatch: " + key)
                driver = conn.connection.driver_connection
                driver_host = (driver.info.host if hasattr(driver, "info")
                               else driver.get_dsn_parameters().get("host"))
                require(driver_host == HOST, "Actual driver hostname mismatch.")
                print("Configured/driver hostname:", HOST, driver_host)
                print("Verified database identity:", dict(identity))
                try:
                    dns = sorted({item[4][0] for item in socket.getaddrinfo(HOST, 5432)})
                    backend = str(ipaddress.ip_interface(identity["server_address"]).ip)
                    print("Informational only: DNS addresses =", dns, "; backend IP =", backend)
                except Exception:
                    print("Informational IP diagnostic unavailable; hostname guards still passed.")

                inspector = sa.inspect(conn)
                required = {
                    "alembic_version": {"version_num"},
                    "user": {"id"},
                    "retirement_organisation": {"id", "name", "owner_user_id"},
                    "Paystack_payment": {"id", "user_id", "email", "subject_slug", "amount_cents",
                        "currency", "status", "checkout_id", "gateway_reference",
                        "paid_at", "created_at"},
                    "system_settings": {"key", "value"},
                    "auth_subject": {"id", "slug", "is_active", "requires_price",
                        "allow_country_pricing", "commercial_mode", "billing_scope"},
                    "subject_country_price": {"id", "subject_id", "country_code",
                        "local_currency", "local_amount_cents", "zar_amount_cents",
                        "price_version", "is_active"},
                    "ref_country_currency": {"alpha2", "currency", "is_active"},
                }
                columns = {}
                for table, names in required.items():
                    require(inspector.has_table(table, schema="public"),
                            "Missing dependency table: " + table)
                    columns[table] = {c["name"]: c for c in inspector.get_columns(table, schema="public")}
                    require(names <= columns[table].keys(), "Missing dependency columns: " + table)

                for privilege in ("USAGE", "CREATE"):
                    require(conn.scalar(sa.text("SELECT has_schema_privilege(current_user,'public',:p)"),
                                        {"p": privilege}), "Missing schema privilege: " + privilege)
                for table in required:
                    relation = 'public."' + table + '"'
                    require(conn.scalar(sa.text("SELECT has_table_privilege(current_user,:t,'SELECT')"),
                                        {"t": relation}), "Missing SELECT privilege: " + table)
                for table, privileges in {
                    "alembic_version": ("INSERT", "UPDATE", "DELETE"),
                    "retirement_organisation": ("INSERT",),
                    "Paystack_payment": ("INSERT",),
                }.items():
                    for privilege in privileges:
                        require(conn.scalar(sa.text("SELECT has_table_privilege(current_user,:t,:p)"),
                            {"t": 'public."' + table + '"', "p": privilege}),
                            "Missing effective-role privilege: " + table + "/" + privilege)
                for table in ("user", "retirement_organisation"):
                    require(conn.scalar(sa.text("SELECT has_column_privilege(current_user,:t,'id','REFERENCES')"),
                        {"t": 'public."' + table + '"'}), "Missing REFERENCES privilege: " + table)
                    require(inspector.get_pk_constraint(table, schema="public")["constrained_columns"] == ["id"],
                            "Expected single-column identity primary key: " + table)
                    require(str(columns[table]["id"]["type"]).upper() == "INTEGER",
                            "Unexpected identity type: " + table)
                for table in ("retirement_organisation", "Paystack_payment"):
                    sequence = conn.scalar(sa.text("SELECT pg_get_serial_sequence(:t,'id')"),
                                           {"t": 'public."' + table + '"'})
                    require(bool(sequence), "Missing automatic ID sequence: " + table)
                    require(conn.scalar(sa.text("SELECT has_sequence_privilege(current_user,:s,'USAGE')"),
                                        {"s": sequence}), "Missing ID sequence USAGE: " + table)
                home = columns["retirement_organisation"]
                require(str(home["owner_user_id"]["type"]).upper() == "INTEGER"
                        and not home["owner_user_id"]["nullable"] and not home["name"]["nullable"],
                        "Home identity/owner schema requires review.")
                owner_fks = inspector.get_foreign_keys("retirement_organisation", schema="public")
                require(any(f["constrained_columns"] == ["owner_user_id"]
                            and f["referred_table"] == "user" and f["referred_columns"] == ["id"]
                            and f["referred_schema"] in (None, "public") for f in owner_fks),
                        "Missing home-owner identity foreign key.")
                unique_home = inspector.get_unique_constraints("retirement_organisation", schema="public")
                unique_home += [i for i in inspector.get_indexes("retirement_organisation", schema="public")
                                if i.get("unique")]
                candidates = owner_source.owner_uniques(conn)
                print("Exact production legacy owner unique objects:", json.dumps(candidates, sort_keys=True, default=str))
                candidate = owner_source.reviewed_candidate(conn)
                print("Only object proposed for removal:", candidate["constraint_name"] or candidate["index_name"])
                print("Owner foreign key, ID primary key and rows must remain unchanged.")
                receipt_keys = inspector.get_unique_constraints("Paystack_payment", schema="public")
                receipt_keys += [i for i in inspector.get_indexes("Paystack_payment", schema="public")
                    if i.get("unique") and not i.get("dialect_options", {}).get("postgresql_where")]
                require(any(k["column_names"] == ["checkout_id"] for k in receipt_keys),
                        "Missing unique receipt checkout_id protection.")
                require(str(columns["system_settings"]["value"]["type"]).upper() == "TEXT"
                        and not columns["system_settings"]["value"]["nullable"],
                        "Parent's TEXT policy storage is not physically present.")

                heads = tuple(MigrationContext.configure(conn,
                    opts={"version_table_schema": "public"}).get_current_heads())
                require(bool(heads), "No production Alembic heads.")
                print("Recorded production heads:", sorted(heads))
                applied = ancestors(scripts, heads)
                require(PARENT in applied, "Parent revision is not applied across recorded ancestry.")
                require("rcm_home_payment_002" not in applied,
                        "Superseded 002 already appears applied; inspect existing schema before proceeding.")
                require(TARGET not in applied, "003 already appears applied; do not replay.")
                require(OWNER not in applied, "Owner migration already applied; inspect state rather than replay.")
                first = [step.revision.revision for step in scripts._upgrade_revs(OWNER, heads)]
                intermediate_heads = (set(heads) - {PARENT}) | {OWNER}
                second = [step.revision.revision for step in scripts._upgrade_revs(TARGET, tuple(intermediate_heads))]
                plan = first + second
                require(first == [OWNER] and second == [TARGET] and not EXCLUDED.intersection(plan),
                        "Plan is not exactly owner 004 first, commercial 003 second.")
                for table in ("retirement_registration_order", "retirement_home_wallet", "retirement_home_credit"):
                    require(conn.scalar(sa.text("SELECT to_regclass(:t)"), {"t": "public." + table}) is None,
                            "Existing/partial payment relation: " + table)
                print("Current heads:", sorted(heads))
                print("Parent is an ancestor of:", sorted(h for h in heads if PARENT in ancestors(scripts, [h])))
                print("Exact proposed plan:", plan)
                print("Expected heads after separately approved upgrade:", sorted((set(heads) - {PARENT}) | {OWNER, TARGET}))
                print("Unrelated heads to preserve:", sorted(set(heads) - {PARENT}))

                subject = conn.execute(sa.text("""
                    SELECT id,slug,is_active,requires_price,allow_country_pricing,commercial_mode,billing_scope
                    FROM public.auth_subject WHERE id=46
                """)).mappings().one()
                require(subject["slug"] == "retire" and subject["is_active"] == 1,
                        "Subject 46 identity/availability mismatch.")
                print("RCM subject configuration (unchanged):", dict(subject))
                prices = conn.execute(sa.text("""
                    SELECT to_jsonb(p) FROM public.subject_country_price p
                    WHERE p.subject_id=46 ORDER BY p.id
                """)).scalars().all()
                require(len(prices) == 194, "Expected verified baseline of 194 subject-46 records; review changes.")
                bad = conn.execute(sa.text("""
                    SELECT p.country_code FROM public.subject_country_price p
                    LEFT JOIN public.ref_country_currency c ON c.alpha2=p.country_code
                    WHERE p.subject_id=46 AND p.is_active=true
                      AND COALESCE(to_jsonb(p)->>'product_code','programme')='programme'
                      AND (c.is_active IS DISTINCT FROM true OR p.local_currency IS DISTINCT FROM c.currency
                        OR p.local_amount_cents IS NULL OR p.local_amount_cents<=0
                        OR p.zar_amount_cents IS NULL OR p.zar_amount_cents<2000
                        OR p.price_version IS NULL OR p.price_version<=0)
                """)).scalars().all()
                require(not bad, "Invalid/under-R20 active RCM country prices: " + str(bad))
                active = conn.execute(sa.text("""
                    SELECT country_code,local_currency,local_amount_cents,zar_amount_cents,price_version
                    FROM public.subject_country_price p WHERE subject_id=46 AND is_active=true
                    AND COALESCE(to_jsonb(p)->>'product_code','programme')='programme'
                """)).mappings().all()
                require(len({p["country_code"] for p in active}) == len(active) and bool(active),
                        "Missing or ambiguous active programme country prices.")
                by_country = {p["country_code"]: p for p in active}
                for country, currency in (("ZA","ZAR"), ("GB","GBP"), ("IN","INR")):
                    require(country in by_country and by_country[country]["local_currency"] == currency,
                            "Missing expected active RCM country/currency: " + country)
                    print("Stored RCM price:", dict(by_country[country]))
                require(by_country["ZA"]["local_amount_cents"] == 15000
                        and by_country["ZA"]["zar_amount_cents"] == 15000,
                        "South African price differs from the verified R150 baseline.")
                print("RCM price records:", len(prices), "; active programme countries:", len(active))
                print("RCM prices SHA256:", hashlib.sha256(json.dumps(prices, sort_keys=True,
                    separators=(",",":"), default=str).encode()).hexdigest())

                policy_raw = conn.scalar(sa.text("""
                    SELECT value FROM public.system_settings WHERE key='rcm_token_pricing_v1'
                """))
                require(isinstance(policy_raw, str), "Saved RCM token policy is missing.")
                policy = json.loads(policy_raw)
                require(type(policy.get("version")) is int and policy["version"] == 4,
                        "Expected token policy version 4.")
                expected_values = dict(initial_tokens="110", minimum_monthly="20",
                    year_one="1", year_two="1.5", annual_increase="0.05")
                require(set(policy.get("values", {})) == set(expected_values),
                        "Unexpected token policy parameters.")
                for key, value in expected_values.items():
                    require(Decimal(str(policy["values"][key])) == Decimal(value),
                            "Token policy mismatch: " + key)
                require(isinstance(policy.get("history"), list), "Token policy history is malformed.")
                print("Verified token policy:", {"version":4, "values":expected_values,
                                                "history_entries":len(policy["history"])})
                print("Token policy raw SHA256:", hashlib.sha256(policy_raw.encode()).hexdigest())
                report_paystack_mode(conn)
                print("Existing homes:", conn.scalar(sa.text("SELECT count(*) FROM public.retirement_organisation")))
                print("Existing shared receipts:", conn.scalar(sa.text('SELECT count(*) FROM public."Paystack_payment"')))
                require(set(MigrationContext.configure(conn,
                    opts={"version_table_schema":"public"}).get_current_heads()) == set(heads),
                    "Migration revision snapshot changed.")
                require(conn.scalar(sa.text("SELECT current_setting('transaction_read_only')")) == "on",
                        "Read-only guard failed.")
                print("PASS: read-only owner-004 then commercial-003 preflight. No migration, price change or payment executed.")
                print("Execution of BOTH revisions still requires current recoverable backup and explicit authorisation.")
            finally:
                tx.rollback()
    finally:
        engine.dispose()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Read-only RCM owner/cardinality and commercial migration preflight.")
    parser.add_argument("--expected-commit", required=True)
    EXPECTED_COMMIT = parser.parse_args().expected_commit.lower()
    try:
        run()
    except SystemExit:
        raise
    except Exception as exc:
        print("STOP: read-only preflight failed (" + type(exc).__name__ +
              "). No migration executed; connection details and credentials suppressed.")
        sys.exit(1)
