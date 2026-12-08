"""Introduce explicit independent business identity for ProTrade shops.

Additive, non-destructive PostgreSQL migration:
- Creates ``protrade_business`` owned strictly per ``user_id``.
- Adds nullable ``mech_shops.business_id`` FK referencing ``protrade_business.id``.
- Conservatively backfills 1 ``protrade_business`` row per existing ``mech_shops`` row
  (never auto-merging shops by name similarity).
- Preserves every existing shop, debtor, quote, invoice, SOA, and financial record.
"""
from alembic import op
import sqlalchemy as sa

revision = "protrade_business_identity_023"
down_revision = "protrade_output_email_022"
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql" or op.get_context().as_sql:
        raise RuntimeError("Run online on verified PostgreSQL")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '30s'")

    insp = sa.inspect(bind)
    if not insp.has_table("protrade_business"):
        op.create_table(
            "protrade_business",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column(
                "user_id",
                sa.Integer(),
                sa.ForeignKey("user.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column("business_name", sa.String(150), nullable=False),
            sa.Column("registration_number", sa.String(100), nullable=True),
            sa.Column("tax_number", sa.String(100), nullable=True),
            sa.Column("contact_email", sa.String(150), nullable=True),
            sa.Column("contact_phone", sa.String(50), nullable=True),
            sa.Column(
                "is_archived",
                sa.Boolean(),
                nullable=False,
                server_default=sa.text("false"),
            ),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            sa.CheckConstraint("length(trim(business_name)) > 0", name="ck_protrade_business_name"),
        )
        op.create_index(
            "ix_protrade_business_user_archived",
            "protrade_business",
            ["user_id", "is_archived"],
        )

    shop_cols = {c["name"] for c in insp.get_columns("mech_shops")}
    if "business_id" not in shop_cols:
        op.add_column(
            "mech_shops",
            sa.Column(
                "business_id",
                sa.Integer(),
                sa.ForeignKey("protrade_business.id", ondelete="RESTRICT"),
                nullable=True,
            ),
        )
        op.create_index(
            "ix_mech_shops_user_business",
            "mech_shops",
            ["user_id", "business_id"],
        )

    # Conservative 1-to-1 backfill: every existing shop without a business_id gets its own
    # independent protrade_business record. Never auto-group shops by similar names.
    rows = bind.execute(
        sa.text(
            """
            SELECT id, user_id, business_name, registration_number, tax_number, email, phone, created_at
              FROM mech_shops
             WHERE business_id IS NULL
             ORDER BY id ASC
            """
        )
    ).mappings().all()

    for row in rows:
        clean_name = str(row["business_name"] or "").strip() or f"Business #{int(row['id'])}"
        created = row["created_at"]
        biz_id = bind.execute(
            sa.text(
                """
                INSERT INTO protrade_business (
                    user_id, business_name, registration_number, tax_number,
                    contact_email, contact_phone, is_archived, created_at, updated_at
                )
                VALUES (
                    :uid, :name, :reg, :tax, :email, :phone, false,
                    COALESCE(:created, CURRENT_TIMESTAMP), CURRENT_TIMESTAMP
                )
                RETURNING id
                """
            ),
            {
                "uid": int(row["user_id"]),
                "name": clean_name[:150],
                "reg": row["registration_number"],
                "tax": row["tax_number"],
                "email": row["email"],
                "phone": row["phone"],
                "created": created,
            },
        ).scalar_one()
        bind.execute(
            sa.text("UPDATE mech_shops SET business_id = :bid WHERE id = :sid AND business_id IS NULL"),
            {"bid": int(biz_id), "sid": int(row["id"])},
        )


def downgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql" or op.get_context().as_sql:
        raise RuntimeError("Run online on verified PostgreSQL")
    insp = sa.inspect(bind)
    if insp.has_table("protrade_business"):
        grouped = bind.execute(
            sa.text(
                """
                SELECT business_id
                  FROM mech_shops
                 WHERE business_id IS NOT NULL
                 GROUP BY business_id
                HAVING COUNT(*) > 1
                 LIMIT 1
                """
            )
        ).first()
        if grouped is not None:
            raise RuntimeError(
                "Refusing downgrade: multiple shops are explicitly grouped under a shared "
                "protrade_business record. Unlink shared business groupings before downgrading."
            )
    shop_cols = {c["name"] for c in insp.get_columns("mech_shops")}
    if "business_id" in shop_cols:
        op.drop_index("ix_mech_shops_user_business", table_name="mech_shops")
        op.drop_column("mech_shops", "business_id")
    if insp.has_table("protrade_business"):
        op.drop_index("ix_protrade_business_user_archived", table_name="protrade_business")
        op.drop_table("protrade_business")
