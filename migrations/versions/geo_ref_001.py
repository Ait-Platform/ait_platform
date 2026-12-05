"""Global AIT geographical reference architecture: Country -> Province -> Municipality -> Property.

Establishes reusable geographical reference tables (`ref_province`, `ref_municipality`,
`ref_municipality_billing_config`) anchored to existing `ref_country_currency`, populates
all 9 South African provinces and all 257 active South African municipalities from the
authoritative National Treasury / Municipal Demarcation Board register, adds nullable
`bil_property.municipality_id` FK, and conservatively backfills existing properties with
reliable eThekwini billing evidence only.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa

revision = "geo_ref_001"
down_revision = None
branch_labels = ("geo_reference",)
depends_on = None


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        raise RuntimeError("Geographical reference migration requires PostgreSQL")

    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if inspector:
        if not inspector.has_table("ref_country_currency", schema=schema_name):
            raise RuntimeError("Required country reference table ref_country_currency is missing; no DDL applied")
        if not inspector.has_table("bil_property", schema=schema_name):
            raise RuntimeError("Required property table bil_property is missing; no DDL applied")

    # 1) Create reusable global ref_province table referencing existing ref_country_currency(alpha2)
    op.create_table(
        "ref_province",
        sa.Column("id", sa.Integer(), sa.Identity(), primary_key=True),
        sa.Column(
            "country_code",
            sa.String(2),
            sa.ForeignKey("ref_country_currency.alpha2", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("code", sa.String(16), nullable=False),
        sa.Column("short_code", sa.String(8), nullable=False),
        sa.Column("name", sa.String(120), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("country_code", "code", name="uq_ref_province_country_code"),
        sa.UniqueConstraint("country_code", "short_code", name="uq_ref_province_country_short_code"),
        sa.UniqueConstraint("country_code", "name", name="uq_ref_province_country_name"),
    )
    op.create_index("ix_ref_province_country_active", "ref_province", ["country_code", "is_active", "name"])

    # 2) Create reusable global ref_municipality table referencing ref_province(id) and optional parent district
    op.create_table(
        "ref_municipality",
        sa.Column("id", sa.Integer(), sa.Identity(), primary_key=True),
        sa.Column(
            "province_id",
            sa.Integer(),
            sa.ForeignKey("ref_province.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "parent_municipality_id",
            sa.Integer(),
            sa.ForeignKey("ref_municipality.id", ondelete="RESTRICT"),
            nullable=True,
        ),
        sa.Column("official_code", sa.String(24), nullable=False),
        sa.Column("name", sa.String(150), nullable=False),
        sa.Column("municipality_type", sa.String(24), nullable=False),
        sa.Column("category_code", sa.String(4), nullable=False),
        sa.Column("is_selectable_for_property", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("official_code", name="uq_ref_municipality_official_code"),
        sa.UniqueConstraint("province_id", "name", "municipality_type", name="uq_ref_municipality_prov_name_type"),
        sa.CheckConstraint(
            "municipality_type IN ('metropolitan', 'local', 'district')",
            name="ck_ref_municipality_type",
        ),
        sa.CheckConstraint(
            "category_code IN ('A', 'B', 'C')",
            name="ck_ref_municipality_category",
        ),
        sa.CheckConstraint(
            "municipality_type <> 'district' OR parent_municipality_id IS NULL",
            name="ck_ref_municipality_district_no_parent",
        ),
        sa.CheckConstraint(
            "municipality_type <> 'metropolitan' OR parent_municipality_id IS NULL",
            name="ck_ref_municipality_metro_no_parent",
        ),
    )
    op.create_index(
        "ix_ref_municipality_province_type_name",
        "ref_municipality",
        ["province_id", "municipality_type", "name"],
    )
    op.create_index("ix_ref_municipality_parent", "ref_municipality", ["parent_municipality_id"])

    # 3) Create ref_municipality_billing_config table (requires explicit billing_engine_key when automated enabled)
    op.create_table(
        "ref_municipality_billing_config",
        sa.Column("id", sa.Integer(), sa.Identity(), primary_key=True),
        sa.Column(
            "municipality_id",
            sa.Integer(),
            sa.ForeignKey("ref_municipality.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column("general_pm_available", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("automated_billing_supported", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("billing_engine_key", sa.String(64), nullable=True),
        sa.Column("tariff_system_label", sa.String(120), nullable=True),
        sa.Column("notes", sa.Text(), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("municipality_id", name="uq_ref_muni_billing_config_municipality"),
        sa.CheckConstraint(
            "NOT automated_billing_supported OR (billing_engine_key IS NOT NULL AND length(trim(billing_engine_key)) > 0)",
            name="ck_ref_muni_billing_engine_required",
        ),
    )

    # 4) Add nullable municipality_id foreign key to bil_property (country & province derived via relationship)
    existing_prop_cols = (
        {c["name"] for c in inspector.get_columns("bil_property", schema=schema_name)}
        if inspector
        else set()
    )
    if "municipality_id" not in existing_prop_cols:
        op.add_column(
            "bil_property",
            sa.Column(
                "municipality_id",
                sa.Integer(),
                sa.ForeignKey("ref_municipality.id", name="fk_bil_property_municipality_id", ondelete="RESTRICT"),
                nullable=True,
            ),
        )
        op.create_index("ix_bil_property_municipality_id", "bil_property", ["municipality_id"])

    # 5) Populate authoritative South African reference data (never overwrites existing ref_country_currency)
    if not offline:
        from app.geo_reference_data import (
            INITIAL_MUNICIPALITY_BILLING_CONFIGS,
            ZA_MUNICIPALITIES,
            ZA_PROVINCES,
        )

        # Ensure ZA exists in ref_country_currency without modifying existing row
        cc_cols = {c["name"] for c in inspector.get_columns("ref_country_currency", schema=schema_name)}
        if not bind.execute(sa.text("SELECT 1 FROM ref_country_currency WHERE alpha2 = 'ZA'")).first():
            cols = ["alpha2", "currency", "updated_at", "is_active"]
            vals = [":alpha2", ":currency", "CURRENT_TIMESTAMP", "true"]
            params = {"alpha2": "ZA", "currency": "ZAR"}
            if "name" in cc_cols:
                cols.append("name")
                vals.append(":name")
                params["name"] = "South Africa"
            if "fx_to_zar" in cc_cols:
                cols.append("fx_to_zar")
                vals.append("1.0")
            bind.execute(
                sa.text(
                    f"INSERT INTO ref_country_currency ({', '.join(cols)}) VALUES ({', '.join(vals)}) ON CONFLICT (alpha2) DO NOTHING"
                ),
                params,
            )

        # Seed all 9 South African provinces
        province_ids = {}
        for iso_code, short_code, name in ZA_PROVINCES:
            pid = bind.execute(
                sa.text("""
                    INSERT INTO ref_province (country_code, code, short_code, name, is_active)
                    VALUES ('ZA', :code, :short_code, :name, true)
                    ON CONFLICT (country_code, code) DO UPDATE SET name = EXCLUDED.name
                    RETURNING id
                """),
                {"code": iso_code, "short_code": short_code, "name": name},
            ).scalar_one()
            province_ids[iso_code] = int(pid)

        # Seed all 257 active South African municipalities (metros & districts first, then locals referencing districts)
        muni_ids = {}
        for official_code, name, mtype, cat_code, prov_iso, parent_code, selectable in ZA_MUNICIPALITIES:
            parent_id = muni_ids.get(parent_code) if parent_code else None
            mid = bind.execute(
                sa.text("""
                    INSERT INTO ref_municipality (
                        province_id, parent_municipality_id, official_code, name,
                        municipality_type, category_code, is_selectable_for_property, is_active
                    )
                    VALUES (:pid, :parent_id, :code, :name, :mtype, :cat, :selectable, true)
                    ON CONFLICT (official_code) DO UPDATE SET
                        province_id = EXCLUDED.province_id,
                        parent_municipality_id = EXCLUDED.parent_municipality_id,
                        name = EXCLUDED.name,
                        municipality_type = EXCLUDED.municipality_type,
                        category_code = EXCLUDED.category_code,
                        is_selectable_for_property = EXCLUDED.is_selectable_for_property
                    RETURNING id
                """),
                {
                    "pid": province_ids[prov_iso],
                    "parent_id": parent_id,
                    "code": official_code,
                    "name": name,
                    "mtype": mtype,
                    "cat": cat_code,
                    "selectable": bool(selectable),
                },
            ).scalar_one()
            muni_ids[official_code] = int(mid)

        # Seed municipality billing configuration rows (automated billing enabled ONLY for ETH)
        for official_code, mid in muni_ids.items():
            cfg = INITIAL_MUNICIPALITY_BILLING_CONFIGS.get(official_code)
            if cfg:
                bind.execute(
                    sa.text("""
                        INSERT INTO ref_municipality_billing_config (
                            municipality_id, general_pm_available, automated_billing_supported,
                            billing_engine_key, tariff_system_label, notes
                        )
                        VALUES (:mid, :gen, :auto, :engine, :label, :notes)
                        ON CONFLICT (municipality_id) DO NOTHING
                    """),
                    {
                        "mid": mid,
                        "gen": bool(cfg["general_pm_available"]),
                        "auto": bool(cfg["automated_billing_supported"]),
                        "engine": cfg["billing_engine_key"],
                        "label": cfg["tariff_system_label"],
                        "notes": cfg["notes"],
                    },
                )
            else:
                bind.execute(
                    sa.text("""
                        INSERT INTO ref_municipality_billing_config (
                            municipality_id, general_pm_available, automated_billing_supported,
                            billing_engine_key, tariff_system_label, notes
                        )
                        VALUES (:mid, true, false, NULL, NULL, NULL)
                        ON CONFLICT (municipality_id) DO NOTHING
                    """),
                    {"mid": mid},
                )

        # 6) Safe, conservative backfill of existing bil_property records:
        # Assign eThekwini (ETH) ONLY where reliable evidence of existing eThekwini municipal billing exists.
        # Leave properties without reliable municipal billing evidence unassigned (NULL) for manager confirmation.
        eth_id = muni_ids.get("ETH")
        if eth_id is not None:
            evidence_clauses = []
            if inspector.has_table("bil_muni_account", schema=schema_name):
                evidence_clauses.append(
                    "EXISTS (SELECT 1 FROM bil_muni_account a WHERE a.property_id = bil_property.id)"
                )
            if inspector.has_table("bil_meter", schema=schema_name):
                evidence_clauses.append(
                    "EXISTS (SELECT 1 FROM bil_meter m WHERE m.property_id = bil_property.id)"
                )
            if inspector.has_table("bil_municipal_payment", schema=schema_name):
                evidence_clauses.append(
                    "EXISTS (SELECT 1 FROM bil_municipal_payment mp WHERE mp.property_id = bil_property.id)"
                )
            if evidence_clauses:
                predicate = " OR ".join(evidence_clauses)
                bind.execute(
                    sa.text(
                        f"UPDATE bil_property SET municipality_id = :eth_id "
                        f"WHERE municipality_id IS NULL AND ({predicate})"
                    ),
                    {"eth_id": eth_id},
                )


def downgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        raise RuntimeError("Geographical reference migration requires PostgreSQL")

    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if offline or (
        inspector
        and inspector.has_table("bil_property", schema=schema_name)
        and "municipality_id" in {c["name"] for c in inspector.get_columns("bil_property", schema=schema_name)}
    ):
        op.drop_index("ix_bil_property_municipality_id", table_name="bil_property")
        op.drop_constraint("fk_bil_property_municipality_id", "bil_property", type_="foreignkey")
        op.drop_column("bil_property", "municipality_id")

    if offline or (inspector and inspector.has_table("ref_municipality_billing_config", schema=schema_name)):
        op.drop_table("ref_municipality_billing_config")

    if offline or (inspector and inspector.has_table("ref_municipality", schema=schema_name)):
        op.drop_index("ix_ref_municipality_parent", table_name="ref_municipality")
        op.drop_index("ix_ref_municipality_province_type_name", table_name="ref_municipality")
        op.drop_table("ref_municipality")

    if offline or (inspector and inspector.has_table("ref_province", schema=schema_name)):
        op.drop_index("ix_ref_province_country_active", table_name="ref_province")
        op.drop_table("ref_province")
