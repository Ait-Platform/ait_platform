"""Programme-extensible internal subscription control models.

Activated exclusively for Property Management ('billing') at this stage.
``ait_token_transaction`` remains the sole user-facing financial ledger.
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from app.extensions import db


class AitProgramSubscription(db.Model):
    __tablename__ = "ait_program_subscription"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id", ondelete="RESTRICT"), nullable=False)
    program_slug = db.Column(db.String(64), nullable=False)
    status = db.Column(db.String(24), nullable=False, default="not_commenced")

    commenced_at = db.Column(db.DateTime(timezone=True), nullable=True)
    commencement_date = db.Column(db.Date, nullable=True)
    anniversary_day = db.Column(db.SmallInteger, nullable=True)

    current_period_start = db.Column(db.Date, nullable=True)
    current_period_end = db.Column(db.Date, nullable=True)
    next_renewal_date = db.Column(db.Date, nullable=True)
    grace_until = db.Column(db.Date, nullable=True)
    suspended_at = db.Column(db.DateTime(timezone=True), nullable=True)

    anchor_client_key = db.Column(db.String(255), nullable=True)
    anchor_history_json = db.Column(db.Text, nullable=True)

    last_paid_classification = db.Column(db.String(32), nullable=True)
    last_paid_tariff = db.Column(db.Numeric(12, 2, asdecimal=True), nullable=True)
    last_deduction_at = db.Column(db.DateTime(timezone=True), nullable=True)
    last_wallet_transaction_id = db.Column(
        db.Integer,
        db.ForeignKey("ait_token_transaction.id", ondelete="RESTRICT"),
        nullable=True,
    )

    outstanding_tariff = db.Column(db.Numeric(12, 2, asdecimal=True), nullable=True)
    outstanding_period_key = db.Column(db.String(32), nullable=True)

    created_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    updated_at = db.Column(
        db.DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        db.UniqueConstraint("user_id", "program_slug", name="uq_ait_prog_sub_user_program"),
    )


class AitProgramSubscriptionPeriod(db.Model):
    __tablename__ = "ait_program_subscription_period"

    id = db.Column(db.Integer, primary_key=True)
    subscription_id = db.Column(
        db.Integer,
        db.ForeignKey("ait_program_subscription.id", ondelete="RESTRICT"),
        nullable=False,
    )
    user_id = db.Column(db.Integer, db.ForeignKey("user.id", ondelete="RESTRICT"), nullable=False)
    program_slug = db.Column(db.String(64), nullable=False)

    period_key = db.Column(db.String(32), nullable=False)
    period_reference = db.Column(db.String(120), nullable=False, unique=True)
    period_start = db.Column(db.Date, nullable=False)
    period_end = db.Column(db.Date, nullable=False)
    billing_trigger = db.Column(db.String(32), nullable=False)

    is_paid = db.Column(db.Boolean, nullable=False, default=False)
    status = db.Column(db.String(24), nullable=False)
    classification = db.Column(db.String(32), nullable=False)
    independent_client_count = db.Column(db.Integer, nullable=False, default=1)

    tariff_tokens = db.Column(db.Numeric(12, 2, asdecimal=True), nullable=False)
    standard_total_tokens = db.Column(db.Numeric(12, 2, asdecimal=True), nullable=False)
    retained_margin_tokens = db.Column(db.Numeric(12, 2, asdecimal=True), nullable=False, default=Decimal("0.00"))

    config_snapshot_json = db.Column(db.Text, nullable=False)
    portfolio_snapshot_json = db.Column(db.Text, nullable=False)

    wallet_transaction_id = db.Column(
        db.Integer,
        db.ForeignKey("ait_token_transaction.id", ondelete="RESTRICT"),
        nullable=True,
        unique=True,
    )
    deducted_at = db.Column(db.DateTime(timezone=True), nullable=True)
    grace_until = db.Column(db.Date, nullable=True)

    created_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(timezone.utc))
    updated_at = db.Column(
        db.DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        db.UniqueConstraint("subscription_id", "period_key", name="uq_ait_sub_period_sub_key"),
    )
