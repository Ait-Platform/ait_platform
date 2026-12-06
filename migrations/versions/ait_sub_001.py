"""Widen AIT shared token wallet balance and transaction amount to NUMERIC(12,2).

Enables exact fractional token arithmetic (e.g. 37.50, 87.50, 112.50) across
the shared AIT Token Wallet while preserving all existing integer balances,
historical transactions, IDs, timestamps, descriptions, and foreign keys.

Also adds a composite index on ait_token_transaction(wallet_id, created_at, id)
for efficient date-range ledger output and opening-balance queries.

Downgrade is guarded: it refuses to truncate fractional token values if any
exist in ait_token_wallet or ait_token_transaction.
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa

revision = "ait_sub_001"
down_revision = None
branch_labels = ("ait_subscriptions",)
depends_on = None

# NUMERIC(12,2) accommodates values with |x| < 10^10 (up to 9,999,999,999.99)
MAX_NUMERIC_12_2_ABS = 9_999_999_999


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        raise RuntimeError("Migration ait_sub_001 requires PostgreSQL")

    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if not offline:
        bind.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
        bind.execute(sa.text("SET LOCAL statement_timeout = '30s'"))

    if inspector:
        for tbl in ("ait_token_wallet", "ait_token_transaction"):
            if not inspector.has_table(tbl, schema=schema_name):
                raise RuntimeError(f"Required table {tbl} is missing; no DDL applied")

        # Verify every existing value fits comfortably inside NUMERIC(12,2) before conversion
        max_wallet = bind.execute(
            sa.text("SELECT COALESCE(MAX(ABS(balance)), 0) FROM ait_token_wallet")
        ).scalar()
        max_txn = bind.execute(
            sa.text("SELECT COALESCE(MAX(ABS(amount)), 0) FROM ait_token_transaction")
        ).scalar()
        if max_wallet is not None and max_wallet > MAX_NUMERIC_12_2_ABS:
            raise RuntimeError(
                f"Existing ait_token_wallet.balance ({max_wallet}) exceeds NUMERIC(12,2) range; aborting"
            )
        if max_txn is not None and max_txn > MAX_NUMERIC_12_2_ABS:
            raise RuntimeError(
                f"Existing ait_token_transaction.amount ({max_txn}) exceeds NUMERIC(12,2) range; aborting"
            )

        wallet_type = bind.execute(
            sa.text("""
                SELECT data_type FROM information_schema.columns
                 WHERE table_schema = :s AND table_name = 'ait_token_wallet' AND column_name = 'balance'
            """),
            {"s": schema_name},
        ).scalar()
        txn_type = bind.execute(
            sa.text("""
                SELECT data_type FROM information_schema.columns
                 WHERE table_schema = :s AND table_name = 'ait_token_transaction' AND column_name = 'amount'
            """),
            {"s": schema_name},
        ).scalar()
    else:
        wallet_type = "integer"
        txn_type = "integer"

    if str(wallet_type or "").lower() not in ("numeric", "decimal"):
        op.execute(
            sa.text(
                "ALTER TABLE ait_token_wallet "
                "ALTER COLUMN balance TYPE NUMERIC(12,2) USING balance::NUMERIC(12,2)"
            )
        )
    op.execute(sa.text("ALTER TABLE ait_token_wallet ALTER COLUMN balance SET DEFAULT 0.00"))

    if str(txn_type or "").lower() not in ("numeric", "decimal"):
        op.execute(
            sa.text(
                "ALTER TABLE ait_token_transaction "
                "ALTER COLUMN amount TYPE NUMERIC(12,2) USING amount::NUMERIC(12,2)"
            )
        )

    existing_indexes = {
        idx.get("name") for idx in inspector.get_indexes("ait_token_transaction", schema=schema_name)
    } if inspector else set()
    if "ix_ait_token_transaction_wallet_created" not in existing_indexes:
        op.create_index(
            "ix_ait_token_transaction_wallet_created",
            "ait_token_transaction",
            ["wallet_id", "created_at", "id"],
        )


def downgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        raise RuntimeError("Migration ait_sub_001 downgrade requires PostgreSQL")

    offline = op.get_context().as_sql
    schema_name = "public" if offline else bind.exec_driver_sql("SELECT current_schema()").scalar_one()
    inspector = None if offline else sa.inspect(bind)

    if not offline:
        bind.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
        bind.execute(sa.text("SET LOCAL statement_timeout = '30s'"))

        # Guarded downgrade: refuse to truncate fractional balances or transactions
        has_fractional = bind.execute(
            sa.text("""
                SELECT EXISTS (
                    SELECT 1 FROM ait_token_wallet WHERE balance <> trunc(balance)
                ) OR EXISTS (
                    SELECT 1 FROM ait_token_transaction WHERE amount <> trunc(amount)
                )
            """)
        ).scalar()
        if has_fractional:
            raise RuntimeError(
                "Cannot downgrade ait_sub_001: fractional token values exist in "
                "ait_token_wallet or ait_token_transaction. Preserve financial precision."
            )

        # Also ensure existing integer values fit in 32-bit INTEGER before narrowing
        exceeds_int = bind.execute(
            sa.text("""
                SELECT EXISTS (
                    SELECT 1 FROM ait_token_wallet WHERE ABS(balance) > 2147483647
                ) OR EXISTS (
                    SELECT 1 FROM ait_token_transaction WHERE ABS(amount) > 2147483647
                )
            """)
        ).scalar()
        if exceeds_int:
            raise RuntimeError(
                "Cannot downgrade ait_sub_001: token values exceed INTEGER range."
            )

    existing_indexes = {
        idx.get("name") for idx in inspector.get_indexes("ait_token_transaction", schema=schema_name)
    } if inspector else {"ix_ait_token_transaction_wallet_created"}
    if "ix_ait_token_transaction_wallet_created" in existing_indexes:
        op.drop_index("ix_ait_token_transaction_wallet_created", table_name="ait_token_transaction")

    op.execute(sa.text("ALTER TABLE ait_token_wallet ALTER COLUMN balance SET DEFAULT 0"))
    op.execute(
        sa.text(
            "ALTER TABLE ait_token_wallet "
            "ALTER COLUMN balance TYPE INTEGER USING balance::INTEGER"
        )
    )
    op.execute(
        sa.text(
            "ALTER TABLE ait_token_transaction "
            "ALTER COLUMN amount TYPE INTEGER USING amount::INTEGER"
        )
    )
