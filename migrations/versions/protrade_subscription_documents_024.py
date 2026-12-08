"""Permit subscription-covered ProTrade documents (tokens = 0, token_transaction_id = NULL).

Additive, non-destructive PostgreSQL migration:
- Allows ``protrade_document.token_transaction_id`` to be NULL for subscription-covered
  documents while retaining its UNIQUE constraint for non-NULL paid wallet transactions.
- Updates ``ck_protrade_document_charge`` so every row must satisfy EITHER:
    * Transaction-paid: ``tokens > 0 AND token_transaction_id IS NOT NULL``
    * Subscription-covered: ``tokens = 0 AND token_transaction_id IS NULL``
- Preserves all historical paid documents, wallet transactions, immutable snapshots,
  PDF records, and the ``protrade_document_immutable`` trigger untouched.
- Guarded downgrade refuses rollback if any subscription-covered document exists.
"""
from alembic import op
import sqlalchemy as sa

revision = "protrade_subscription_documents_024"
down_revision = "protrade_business_identity_023"
branch_labels = None
depends_on = None

NEW_CHARGE_CHECK = (
    "kind IN ('quote','invoice','soa','boq_section') AND ("
    "(tokens > 0 AND token_transaction_id IS NOT NULL) OR "
    "(tokens = 0 AND token_transaction_id IS NULL))"
)
LEGACY_CHARGE_CHECK = "tokens > 0 AND kind IN ('quote','invoice','soa','boq_section')"


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql" or op.get_context().as_sql:
        raise RuntimeError("Run online on verified PostgreSQL")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '30s'")

    insp = sa.inspect(bind)
    if not insp.has_table("protrade_document"):
        raise RuntimeError("protrade_document table must exist before applying protrade_subscription_documents_024")

    # 1. Permit NULL token_transaction_id for subscription-covered documents.
    op.alter_column(
        "protrade_document",
        "token_transaction_id",
        existing_type=sa.Integer(),
        nullable=True,
    )

    # 2. Replace charge check constraint without mutating any existing immutable document rows.
    existing_checks = {c["name"] for c in insp.get_check_constraints("protrade_document")}
    if "ck_protrade_document_charge" in existing_checks:
        op.drop_constraint("ck_protrade_document_charge", "protrade_document", type_="check")
    op.create_check_constraint(
        "ck_protrade_document_charge",
        "protrade_document",
        NEW_CHARGE_CHECK,
    )


def downgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql" or op.get_context().as_sql:
        raise RuntimeError("Run online on verified PostgreSQL")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '30s'")

    insp = sa.inspect(bind)
    if not insp.has_table("protrade_document"):
        return

    has_sub_docs = bind.execute(
        sa.text(
            """
            SELECT 1
              FROM protrade_document
             WHERE tokens = 0 OR token_transaction_id IS NULL
             LIMIT 1
            """
        )
    ).first()
    if has_sub_docs is not None:
        raise RuntimeError(
            "Refusing downgrade: subscription-covered protrade_document records "
            "(tokens = 0 or token_transaction_id IS NULL) exist. Preserve document history."
        )

    existing_checks = {c["name"] for c in insp.get_check_constraints("protrade_document")}
    if "ck_protrade_document_charge" in existing_checks:
        op.drop_constraint("ck_protrade_document_charge", "protrade_document", type_="check")
    op.create_check_constraint(
        "ck_protrade_document_charge",
        "protrade_document",
        LEGACY_CHARGE_CHECK,
    )
    op.alter_column(
        "protrade_document",
        "token_transaction_id",
        existing_type=sa.Integer(),
        nullable=False,
    )
