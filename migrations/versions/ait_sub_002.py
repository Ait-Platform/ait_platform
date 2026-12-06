"""Add programme-extensible internal subscription control tables.

Creates:
  - ``ait_program_subscription``: per-(user_id, program_slug) anniversary anchor,
    billing status (not_commenced / active / grace_period / suspended), first-client
    portfolio anchor, and latest paid/outstanding summary.
  - ``ait_program_subscription_period``: immutable per-cycle tariff & portfolio
    snapshot with DB-level duplicate protection and explicit paid vs unpaid
    consistency enforcement.

These are technical billing-control tables, NOT a duplicate customer-facing
financial ledger. ``ait_token_transaction`` remains the user's sole financial
ledger for AIT token transactions.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa

revision = "ait_sub_002"
down_revision = "ait_sub_001"
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        raise RuntimeError("Migration ait_sub_002 requires PostgreSQL")

    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if not offline:
        bind.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
        bind.execute(sa.text("SET LOCAL statement_timeout = '30s'"))

    if inspector:
        for req in ("user", "ait_token_wallet", "ait_token_transaction"):
            if not inspector.has_table(req, schema=schema_name):
                raise RuntimeError(f"Required table {req} is missing; no DDL applied")

    if not inspector or not inspector.has_table("ait_program_subscription", schema=schema_name):
        op.create_table(
            "ait_program_subscription",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column(
                "user_id",
                sa.Integer(),
                sa.ForeignKey("user.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column("program_slug", sa.String(64), nullable=False),
            sa.Column("status", sa.String(24), nullable=False, server_default="not_commenced"),
            sa.Column("commenced_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("commencement_date", sa.Date(), nullable=True),
            sa.Column("anniversary_day", sa.SmallInteger(), nullable=True),
            sa.Column("current_period_start", sa.Date(), nullable=True),
            sa.Column("current_period_end", sa.Date(), nullable=True),
            sa.Column("next_renewal_date", sa.Date(), nullable=True),
            sa.Column("grace_until", sa.Date(), nullable=True),
            sa.Column("suspended_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("anchor_client_key", sa.String(255), nullable=True),
            sa.Column("anchor_history_json", sa.Text(), nullable=True),
            sa.Column("last_paid_classification", sa.String(32), nullable=True),
            sa.Column("last_paid_tariff", sa.Numeric(12, 2), nullable=True),
            sa.Column("last_deduction_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column(
                "last_wallet_transaction_id",
                sa.Integer(),
                sa.ForeignKey("ait_token_transaction.id", ondelete="RESTRICT"),
                nullable=True,
            ),
            sa.Column("outstanding_tariff", sa.Numeric(12, 2), nullable=True),
            sa.Column("outstanding_period_key", sa.String(32), nullable=True),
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
            sa.UniqueConstraint("user_id", "program_slug", name="uq_ait_prog_sub_user_program"),
            sa.CheckConstraint(
                "status IN ('not_commenced', 'active', 'grace_period', 'suspended')",
                name="ck_ait_prog_sub_status",
            ),
            sa.CheckConstraint(
                "anniversary_day IS NULL OR (anniversary_day >= 1 AND anniversary_day <= 31)",
                name="ck_ait_prog_sub_anniversary_day",
            ),
        )
        op.create_index(
            "ix_ait_prog_sub_program_renewal",
            "ait_program_subscription",
            ["program_slug", "status", "next_renewal_date"],
        )

    if not inspector or not inspector.has_table("ait_program_subscription_period", schema=schema_name):
        op.create_table(
            "ait_program_subscription_period",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column(
                "subscription_id",
                sa.Integer(),
                sa.ForeignKey("ait_program_subscription.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column(
                "user_id",
                sa.Integer(),
                sa.ForeignKey("user.id", ondelete="RESTRICT"),
                nullable=False,
            ),
            sa.Column("program_slug", sa.String(64), nullable=False),
            sa.Column("period_key", sa.String(32), nullable=False),
            sa.Column("period_reference", sa.String(120), nullable=False),
            sa.Column("period_start", sa.Date(), nullable=False),
            sa.Column("period_end", sa.Date(), nullable=False),
            sa.Column("billing_trigger", sa.String(32), nullable=False),
            sa.Column("is_paid", sa.Boolean(), nullable=False, server_default=sa.text("FALSE")),
            sa.Column("status", sa.String(24), nullable=False),
            sa.Column("classification", sa.String(32), nullable=False),
            sa.Column("independent_client_count", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("tariff_tokens", sa.Numeric(12, 2), nullable=False),
            sa.Column("standard_total_tokens", sa.Numeric(12, 2), nullable=False),
            sa.Column("retained_margin_tokens", sa.Numeric(12, 2), nullable=False, server_default="0.00"),
            sa.Column("config_snapshot_json", sa.Text(), nullable=False),
            sa.Column("portfolio_snapshot_json", sa.Text(), nullable=False),
            sa.Column(
                "wallet_transaction_id",
                sa.Integer(),
                sa.ForeignKey("ait_token_transaction.id", ondelete="RESTRICT"),
                nullable=True,
            ),
            sa.Column("deducted_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("grace_until", sa.Date(), nullable=True),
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
            sa.UniqueConstraint("subscription_id", "period_key", name="uq_ait_sub_period_sub_key"),
            sa.UniqueConstraint("period_reference", name="uq_ait_sub_period_ref"),
            sa.UniqueConstraint("wallet_transaction_id", name="uq_ait_sub_period_wallet_tx"),
            sa.CheckConstraint(
                "billing_trigger IN ('commencement', 'renewal', 'restoration')",
                name="ck_ait_sub_period_trigger",
            ),
            sa.CheckConstraint(
                "(is_paid = TRUE AND status = 'paid' AND wallet_transaction_id IS NOT NULL AND deducted_at IS NOT NULL) "
                "OR (is_paid = FALSE AND status IN ('grace_period', 'suspended') AND wallet_transaction_id IS NULL)",
                name="ck_ait_sub_period_paid_consistency",
            ),
        )
        op.create_index(
            "ix_ait_sub_period_user_prog",
            "ait_program_subscription_period",
            ["user_id", "program_slug", "period_start"],
        )


def downgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        raise RuntimeError("Migration ait_sub_002 downgrade requires PostgreSQL")

    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if not offline:
        bind.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
        bind.execute(sa.text("SET LOCAL statement_timeout = '30s'"))

    if not inspector or inspector.has_table("ait_program_subscription_period", schema=schema_name):
        op.drop_table("ait_program_subscription_period")
    if not inspector or inspector.has_table("ait_program_subscription", schema=schema_name):
        op.drop_table("ait_program_subscription")
