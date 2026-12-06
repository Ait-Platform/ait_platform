"""Programme-independent Global Franchisee Client Management SQLAlchemy models.

Strictly separates the three AIT financial relationships:
1. AIT Token Wallet (``ait_token_wallet`` / ``ait_token_transaction``) — Franchisee <-> AIT
2. Franchisee Client Account (``franchise_client_account`` / ``franchise_client_transaction``) — Client <-> Franchisee
3. Programme Debtor Account (e.g. ``bil_tenant_ledger`` for PM) — Tenant/Customer <-> Client

Banking details in ``FranchiseBillingProfile`` are redacted from ``__repr__`` and never logged.
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from app.extensions import db


class FranchiseBillingProfile(db.Model):
    __tablename__ = "franchise_billing_profile"

    id = db.Column(db.Integer, primary_key=True)
    franchise_registration_id = db.Column(
        db.Integer,
        db.ForeignKey("franchise_registration.id", ondelete="RESTRICT"),
        nullable=False,
        unique=True,
    )
    franchisee_user_id = db.Column(
        db.Integer,
        db.ForeignKey("user.id", ondelete="RESTRICT"),
        nullable=False,
        unique=True,
    )
    business_name = db.Column(db.String(160), nullable=True)
    contact_email = db.Column(db.String(254), nullable=True)
    contact_phone = db.Column(db.String(40), nullable=True)
    bank_name = db.Column(db.String(120), nullable=True)
    account_holder = db.Column(db.String(160), nullable=True)
    account_number = db.Column(db.String(64), nullable=True)
    branch_code = db.Column(db.String(32), nullable=True)
    account_type = db.Column(db.String(40), nullable=True)
    payment_reference_hint = db.Column(db.String(160), nullable=True)
    updated_by = db.Column(db.Integer, db.ForeignKey("user.id", ondelete="RESTRICT"), nullable=True)
    created_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    updated_at = db.Column(
        db.DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )

    def __repr__(self) -> str:
        # Never expose banking details in logs or tracebacks
        return (
            f"<FranchiseBillingProfile id={self.id} "
            f"franchisee_user_id={self.franchisee_user_id} "
            f"has_bank={bool(self.bank_name and self.account_number)}>"
        )


class FranchiseClientAccount(db.Model):
    __tablename__ = "franchise_client_account"

    id = db.Column(db.Integer, primary_key=True)
    franchise_registration_id = db.Column(
        db.Integer,
        db.ForeignKey("franchise_registration.id", ondelete="RESTRICT"),
        nullable=False,
    )
    franchisee_user_id = db.Column(
        db.Integer,
        db.ForeignKey("user.id", ondelete="RESTRICT"),
        nullable=False,
    )
    program_slug = db.Column(db.String(64), nullable=False)
    client_key = db.Column(db.String(255), nullable=False)
    account_code = db.Column(db.String(48), nullable=False, unique=True)
    display_name = db.Column(db.String(200), nullable=False)
    contact_email = db.Column(db.String(254), nullable=True)
    contact_phone = db.Column(db.String(40), nullable=True)
    currency_code = db.Column(db.String(3), nullable=False)
    status = db.Column(db.String(24), nullable=False, default="active")
    first_seen_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    inactive_at = db.Column(db.DateTime(timezone=True), nullable=True)
    created_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    updated_at = db.Column(
        db.DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        db.UniqueConstraint("franchisee_user_id", "program_slug", "client_key", name="uq_fc_account_owner_prog_key"),
        db.UniqueConstraint(
            "id",
            "franchisee_user_id",
            "program_slug",
            "currency_code",
            name="uq_fc_account_isolation_currency",
        ),
    )


class FranchiseClientTransaction(db.Model):
    __tablename__ = "franchise_client_transaction"

    id = db.Column(db.Integer, primary_key=True)
    client_account_id = db.Column(db.Integer, nullable=False)
    franchisee_user_id = db.Column(
        db.Integer,
        db.ForeignKey("user.id", ondelete="RESTRICT"),
        nullable=False,
    )
    program_slug = db.Column(db.String(64), nullable=False)
    tx_date = db.Column(db.Date, nullable=False)
    tx_type = db.Column(db.String(32), nullable=False)
    reference = db.Column(db.String(120), nullable=False)
    description = db.Column(db.String(300), nullable=False)
    currency_code = db.Column(db.String(3), nullable=False)
    debit_amount = db.Column(db.Numeric(12, 2, asdecimal=True), nullable=False, default=Decimal("0.00"))
    credit_amount = db.Column(db.Numeric(12, 2, asdecimal=True), nullable=False, default=Decimal("0.00"))

    subscription_period_id = db.Column(
        db.Integer,
        db.ForeignKey("ait_program_subscription_period.id", ondelete="RESTRICT"),
        nullable=True,
    )
    period_key = db.Column(db.String(32), nullable=True)
    period_start = db.Column(db.Date, nullable=True)
    period_end = db.Column(db.Date, nullable=True)
    tariff_classification = db.Column(db.String(32), nullable=True)
    pricing_snapshot_json = db.Column(db.Text, nullable=True)

    payment_method = db.Column(db.String(24), nullable=True)
    payment_reference = db.Column(db.String(120), nullable=True)
    notes = db.Column(db.Text, nullable=True)
    idempotency_key = db.Column(db.String(64), nullable=True)

    correction_of_id = db.Column(db.Integer, nullable=True)
    correction_role = db.Column(db.String(16), nullable=True)
    correction_group = db.Column(db.String(32), nullable=True)
    correction_reason = db.Column(db.Text, nullable=True)

    created_by = db.Column(db.Integer, db.ForeignKey("user.id", ondelete="RESTRICT"), nullable=False)
    created_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        db.ForeignKeyConstraint(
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
        db.UniqueConstraint("id", "client_account_id", name="uq_fc_tx_id_account"),
        db.ForeignKeyConstraint(
            ["correction_of_id", "client_account_id"],
            ["franchise_client_transaction.id", "franchise_client_transaction.client_account_id"],
            name="fk_fc_tx_correction_same_account",
            ondelete="RESTRICT",
        ),
    )
