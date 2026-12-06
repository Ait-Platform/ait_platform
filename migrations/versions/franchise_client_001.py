"""Add programme-independent Global Franchisee Client Management tables.

Branch: ``franchise_client_billing`` (independent of unrelated Alembic heads).

Creates:
  - ``franchise_client_code_seq``: immutable human-readable client account reference sequence.
  - ``franchise_client_account``: stable per-(Franchisee, Programme, Portfolio) client account
    master with DB-enforced ownership, programme, and currency composite target key.
  - ``franchise_client_transaction``: append-only, immutable Franchisee client ledger with
    exact ``NUMERIC(12, 2)`` amounts, DB-level monthly charge uniqueness per subscription
    period, payment duplicate-submission idempotency guard, and ``pm_soa_002``-aligned
    append-only reversal/replacement audit links.
  - ``franchise_billing_profile``: 1-to-1 Franchisee billing contact and banking details for
    Client Statements of Account without altering ``franchise_registration`` constraints.

Preserves all existing tables and financial records. Guarded downgrade refuses data loss if
any client accounts, transactions, or billing profiles exist.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa

revision = "franchise_client_001"
down_revision = None
branch_labels = ("franchise_client_billing",)
depends_on = None


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        raise RuntimeError("Migration franchise_client_001 requires PostgreSQL")

    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if not offline:
        bind.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
        bind.execute(sa.text("SET LOCAL statement_timeout = '30s'"))

    # Strict prerequisite check: verify all referenced parent tables exist before DDL
    if inspector:
        for req in (
            "user",
            "franchise_registration",
            "ait_program_subscription",
            "ait_program_subscription_period",
        ):
            if not inspector.has_table(req, schema=schema_name):
                raise RuntimeError(f"Required prerequisite table '{req}' is missing; no DDL applied.")

    op.execute("CREATE SEQUENCE IF NOT EXISTS franchise_client_code_seq START WITH 1")

    # 1. franchise_billing_profile (1-to-1 per franchise_registration)
    if not inspector or not inspector.has_table("franchise_billing_profile", schema=schema_name):
        op.create_table(
            "franchise_billing_profile",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column(
                "franchise_registration_id",
                sa.Integer(),
                sa.ForeignKey("franchise_registration.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column(
                "franchisee_user_id",
                sa.Integer(),
                sa.ForeignKey("user.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column("business_name", sa.String(160), nullable=True),
            sa.Column("contact_email", sa.String(254), nullable=True),
            sa.Column("contact_phone", sa.String(40), nullable=True),
            sa.Column("bank_name", sa.String(120), nullable=True),
            sa.Column("account_holder", sa.String(160), nullable=True),
            sa.Column("account_number", sa.String(64), nullable=True),
            sa.Column("branch_code", sa.String(32), nullable=True),
            sa.Column("account_type", sa.String(40), nullable=True),
            sa.Column("payment_reference_hint", sa.String(160), nullable=True),
            sa.Column(
                "updated_by",
                sa.Integer(),
                sa.ForeignKey("user.id", ondelete="RESTRICT"),
                nullable=True,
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
            sa.UniqueConstraint("franchise_registration_id", name="uq_fc_billing_profile_reg"),
            sa.UniqueConstraint("franchisee_user_id", name="uq_fc_billing_profile_user"),
        )

    # 2. franchise_client_account
    if not inspector or not inspector.has_table("franchise_client_account", schema=schema_name):
        op.create_table(
            "franchise_client_account",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column(
                "franchise_registration_id",
                sa.Integer(),
                sa.ForeignKey("franchise_registration.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column(
                "franchisee_user_id",
                sa.Integer(),
                sa.ForeignKey("user.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column("program_slug", sa.String(64), nullable=False),
            sa.Column("client_key", sa.String(255), nullable=False),
            sa.Column("account_code", sa.String(48), nullable=False),
            sa.Column("display_name", sa.String(200), nullable=False),
            sa.Column("contact_email", sa.String(254), nullable=True),
            sa.Column("contact_phone", sa.String(40), nullable=True),
            sa.Column("currency_code", sa.String(3), nullable=False),
            sa.Column("status", sa.String(24), nullable=False, server_default="active"),
            sa.Column(
                "first_seen_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            sa.Column("inactive_at", sa.DateTime(timezone=True), nullable=True),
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
            sa.UniqueConstraint(
                "franchisee_user_id",
                "program_slug",
                "client_key",
                name="uq_fc_account_owner_prog_key",
            ),
            sa.UniqueConstraint("account_code", name="uq_fc_account_code"),
            sa.UniqueConstraint(
                "id",
                "franchisee_user_id",
                "program_slug",
                "currency_code",
                name="uq_fc_account_isolation_currency",
            ),
            sa.CheckConstraint("status IN ('active', 'inactive')", name="ck_fc_account_status"),
            sa.CheckConstraint("currency_code ~ '^[A-Z]{3}$'", name="ck_fc_account_currency_iso"),
            sa.CheckConstraint("length(btrim(client_key)) > 0", name="ck_fc_account_client_key_nonempty"),
            sa.CheckConstraint("length(btrim(account_code)) > 0", name="ck_fc_account_code_nonempty"),
        )
        op.create_index(
            "ix_fc_account_franchisee_prog",
            "franchise_client_account",
            ["franchisee_user_id", "program_slug", "status"],
        )

    # 3. franchise_client_transaction (append-only, immutable financial ledger)
    if not inspector or not inspector.has_table("franchise_client_transaction", schema=schema_name):
        op.create_table(
            "franchise_client_transaction",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("client_account_id", sa.Integer(), nullable=False),
            sa.Column(
                "franchisee_user_id",
                sa.Integer(),
                sa.ForeignKey("user.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column("program_slug", sa.String(64), nullable=False),
            sa.Column("tx_date", sa.Date(), nullable=False),
            sa.Column("tx_type", sa.String(32), nullable=False),
            sa.Column("reference", sa.String(120), nullable=False),
            sa.Column("description", sa.String(300), nullable=False),
            sa.Column("currency_code", sa.String(3), nullable=False),
            sa.Column("debit_amount", sa.Numeric(12, 2), nullable=False, server_default="0.00"),
            sa.Column("credit_amount", sa.Numeric(12, 2), nullable=False, server_default="0.00"),
            sa.Column(
                "subscription_period_id",
                sa.Integer(),
                sa.ForeignKey("ait_program_subscription_period.id", ondelete="RESTRICT"),
                nullable=True,
            ),
            sa.Column("period_key", sa.String(32), nullable=True),
            sa.Column("period_start", sa.Date(), nullable=True),
            sa.Column("period_end", sa.Date(), nullable=True),
            sa.Column("tariff_classification", sa.String(32), nullable=True),
            sa.Column("pricing_snapshot_json", sa.Text(), nullable=True),
            sa.Column("payment_method", sa.String(24), nullable=True),
            sa.Column("payment_reference", sa.String(120), nullable=True),
            sa.Column("notes", sa.Text(), nullable=True),
            sa.Column("idempotency_key", sa.String(64), nullable=True),
            sa.Column("correction_of_id", sa.Integer(), nullable=True),
            sa.Column("correction_role", sa.String(16), nullable=True),
            sa.Column("correction_group", sa.String(32), nullable=True),
            sa.Column("correction_reason", sa.Text(), nullable=True),
            sa.Column(
                "created_by",
                sa.Integer(),
                sa.ForeignKey("user.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.text("CURRENT_TIMESTAMP"),
            ),
            # Composite FK enforcing ownership, programme, and currency consistency at DB level
            sa.ForeignKeyConstraint(
                ["client_account_id", "franchisee_user_id", "program_slug", "currency_code"],
                [
                    "franchise_client_account.id",
                    "franchise_client_account.franchisee_user_id",
                    "franchise_client_account.program_slug",
                    "franchise_client_account.currency_code",
                ],
                name="fk_fc_tx_account_isolation_currency",
                ondelete="RESTRICT",
            ),
            sa.UniqueConstraint("id", "client_account_id", name="uq_fc_tx_id_account"),
            sa.ForeignKeyConstraint(
                ["correction_of_id", "client_account_id"],
                ["franchise_client_transaction.id", "franchise_client_transaction.client_account_id"],
                name="fk_fc_tx_correction_same_account",
                ondelete="RESTRICT",
            ),
            sa.CheckConstraint(
                "tx_type IN ('monthly_charge', 'payment', 'adjustment', 'correction_reversal', 'correction_replacement')",
                name="ck_fc_tx_type",
            ),
            sa.CheckConstraint(
                "((debit_amount > 0 AND credit_amount = 0) OR (credit_amount > 0 AND debit_amount = 0))",
                name="ck_fc_tx_single_sided_positive",
            ),
            sa.CheckConstraint(
                "currency_code ~ '^[A-Z]{3}$'",
                name="ck_fc_tx_currency_iso",
            ),
            sa.CheckConstraint(
                "payment_method IS NULL OR payment_method IN ('eft', 'cash', 'card', 'other')",
                name="ck_fc_tx_payment_method",
            ),
            sa.CheckConstraint(
                "(tx_type <> 'monthly_charge') OR (subscription_period_id IS NOT NULL AND period_key IS NOT NULL AND debit_amount > 0)",
                name="ck_fc_tx_monthly_charge_fields",
            ),
            sa.CheckConstraint(
                "(tx_type <> 'payment') OR (credit_amount > 0 AND payment_method IS NOT NULL)",
                name="ck_fc_tx_payment_fields",
            ),
            sa.CheckConstraint(
                """
                (correction_of_id IS NULL AND correction_role IS NULL AND correction_group IS NULL AND correction_reason IS NULL)
                OR
                (correction_of_id IS NOT NULL AND correction_of_id <> id
                 AND correction_role IN ('reversal', 'replacement')
                 AND correction_group IS NOT NULL AND length(correction_group) = 32
                 AND correction_reason IS NOT NULL AND length(btrim(correction_reason)) BETWEEN 1 AND 2000
                 AND ((correction_role = 'reversal' AND tx_type = 'correction_reversal')
                   OR (correction_role = 'replacement' AND tx_type = 'correction_replacement')))
                """,
                name="ck_fc_tx_correction_audit",
            ),
        )

        # Partial unique indexes preventing duplicate monthly charges, double reversals, and duplicate payment submissions
        op.create_index(
            "uq_fc_tx_monthly_period_id",
            "franchise_client_transaction",
            ["client_account_id", "subscription_period_id"],
            unique=True,
            postgresql_where=sa.text("tx_type = 'monthly_charge' AND subscription_period_id IS NOT NULL"),
        )
        op.create_index(
            "uq_fc_tx_monthly_period_key",
            "franchise_client_transaction",
            ["client_account_id", "period_key"],
            unique=True,
            postgresql_where=sa.text("tx_type = 'monthly_charge' AND period_key IS NOT NULL"),
        )
        op.create_index(
            "uq_fc_tx_idempotency",
            "franchise_client_transaction",
            ["client_account_id", "idempotency_key"],
            unique=True,
            postgresql_where=sa.text("idempotency_key IS NOT NULL"),
        )
        op.create_index(
            "uq_fc_tx_correction_role",
            "franchise_client_transaction",
            ["correction_of_id", "correction_role"],
            unique=True,
            postgresql_where=sa.text("correction_of_id IS NOT NULL"),
        )
        op.create_index(
            "uq_fc_tx_correction_group",
            "franchise_client_transaction",
            ["correction_group", "correction_role"],
            unique=True,
            postgresql_where=sa.text("correction_group IS NOT NULL"),
        )
        op.create_index(
            "ix_fc_tx_account_date",
            "franchise_client_transaction",
            ["client_account_id", "tx_date", "id"],
        )
        op.create_index(
            "ix_fc_tx_franchisee_prog_date",
            "franchise_client_transaction",
            ["franchisee_user_id", "program_slug", "tx_date", "id"],
        )
        op.create_index(
            "ix_fc_tx_sub_period",
            "franchise_client_transaction",
            ["subscription_period_id"],
        )


def downgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        raise RuntimeError("Migration franchise_client_001 downgrade requires PostgreSQL")

    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if not offline:
        bind.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
        bind.execute(sa.text("SET LOCAL statement_timeout = '30s'"))

    # Guarded downgrade: refuse to drop if ANY client transactions, client accounts, or billing profiles exist
    if inspector:
        for protected in (
            "franchise_client_transaction",
            "franchise_client_account",
            "franchise_billing_profile",
        ):
            if inspector.has_table(protected, schema=schema_name):
                cnt = bind.execute(sa.text(f"SELECT COUNT(*) FROM {protected}")).scalar_one()
                if int(cnt) > 0:
                    raise RuntimeError(
                        f"Refusing destructive downgrade: '{protected}' contains {cnt} persisted record(s). "
                        "Preserve Franchisee financial records and client accounts."
                    )

    if not inspector or inspector.has_table("franchise_client_transaction", schema=schema_name):
        op.drop_table("franchise_client_transaction")
    if not inspector or inspector.has_table("franchise_client_account", schema=schema_name):
        op.drop_table("franchise_client_account")
    if not inspector or inspector.has_table("franchise_billing_profile", schema=schema_name):
        op.drop_table("franchise_billing_profile")
    op.execute("DROP SEQUENCE IF EXISTS franchise_client_code_seq")
