"""Extend bil_property with nullable country_code FK to ref_country_currency(alpha2).

Builds on geo_ref_001 (existing `geo_reference` branch) to persist per-property country
independently of user sessions or enrolments, enabling international properties in
countries where province/municipality reference data are not yet populated while
preserving South Africa's Country -> Province -> Municipality -> Property hierarchy.

Backfill rule:
- Populate `bil_property.country_code` strictly from `bil_property.municipality_id`
  via `ref_municipality -> ref_province.country_code`.
- Leave properties without reliable geographical information unassigned (`NULL`).
- Never infer property country from `user_enrollment` or session state.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa

revision = "geo_ref_002"
down_revision = "geo_ref_001"
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        raise RuntimeError("Geographical reference migration geo_ref_002 requires PostgreSQL")

    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if inspector:
        for required_tbl in ("ref_country_currency", "ref_province", "ref_municipality", "bil_property"):
            if not inspector.has_table(required_tbl, schema=schema_name):
                raise RuntimeError(f"Required table {required_tbl} is missing; no DDL applied")
        prop_cols = {c["name"] for c in inspector.get_columns("bil_property", schema=schema_name)}
        if "municipality_id" not in prop_cols:
            raise RuntimeError("Required column bil_property.municipality_id (from geo_ref_001) is missing; no DDL applied")
    else:
        prop_cols = set()

    if "country_code" not in prop_cols:
        op.add_column(
            "bil_property",
            sa.Column("country_code", sa.String(2), nullable=True),
        )

    existing_fks = {
        fk.get("name") for fk in inspector.get_foreign_keys("bil_property", schema=schema_name)
    } if inspector else set()
    if "fk_bil_property_country_code" not in existing_fks:
        op.create_foreign_key(
            "fk_bil_property_country_code",
            "bil_property",
            "ref_country_currency",
            ["country_code"],
            ["alpha2"],
            ondelete="RESTRICT",
        )

    existing_indexes = {
        idx.get("name") for idx in inspector.get_indexes("bil_property", schema=schema_name)
    } if inspector else set()
    if "ix_bil_property_country_code" not in existing_indexes:
        op.create_index("ix_bil_property_country_code", "bil_property", ["country_code"])

    # Conservative backfill strictly through existing municipality -> province -> country_code relationship.
    # Properties without a confirmed municipality remain NULL (never inferred from manager enrolment/session).
    if not offline:
        bind.execute(
            sa.text("""
                UPDATE bil_property AS bp
                   SET country_code = upper(p.country_code)
                  FROM ref_municipality AS m
                  JOIN ref_province AS p ON p.id = m.province_id
                 WHERE bp.municipality_id = m.id
                   AND bp.country_code IS NULL
            """)
        )


def downgrade():
    bind = op.get_bind()
    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if inspector and inspector.has_table("bil_property", schema=schema_name):
        existing_indexes = {idx.get("name") for idx in inspector.get_indexes("bil_property", schema=schema_name)}
        if "ix_bil_property_country_code" in existing_indexes:
            op.drop_index("ix_bil_property_country_code", table_name="bil_property")

        existing_fks = {fk.get("name") for fk in inspector.get_foreign_keys("bil_property", schema=schema_name)}
        if "fk_bil_property_country_code" in existing_fks:
            op.drop_constraint("fk_bil_property_country_code", "bil_property", type_="foreignkey")

        prop_cols = {c["name"] for c in inspector.get_columns("bil_property", schema=schema_name)}
        if "country_code" in prop_cols:
            op.drop_column("bil_property", "country_code")
    elif offline:
        op.drop_index("ix_bil_property_country_code", table_name="bil_property")
        op.drop_constraint("fk_bil_property_country_code", "bil_property", type_="foreignkey")
        op.drop_column("bil_property", "country_code")
