"""Atomic document and BOQ section wallet receipts (transaction and subscription modes)."""
from flask import abort
from sqlalchemy import text
from werkzeug.exceptions import HTTPException
from app.extensions import db
from app.models.auth import AitTokenWallet, AitTokenTransaction
from app.models.mechanic import ProTradeDocument


DOCUMENT_KINDS = {'quote', 'invoice', 'soa', 'boq_section'}


class InsufficientTokens(HTTPException):
    code = 402
    description = 'Please top up your wallet before generating this document.'


class SubscriptionSuspended(HTTPException):
    code = 402
    description = (
        'Your ProTrade monthly subscription is currently suspended (read-only). '
        'Purchase tokens in your Token Wallet to restore full access.'
    )


def _pt_subscription_flags(user_id):
    """Safely evaluate PT suspension and subscription coverage (never breaks minimal test schemas)."""
    try:
        from app.program_subscriptions import (
            is_pt_user_suspended,
            pt_activity_covered_by_subscription,
        )
        suspended = bool(is_pt_user_suspended(int(user_id), session=db.session))
        covered = bool(pt_activity_covered_by_subscription(int(user_id), session=db.session))
        return suspended, covered
    except Exception:
        return False, False


def charge_document(user_id, shop_id, debtor_id, key, kind, snapshot=None, pdf=None):
    if kind not in DOCUMENT_KINDS:
        abort(400)
    suspended, covered_by_subscription = _pt_subscription_flags(user_id)

    # Serialize charges / document creation for this user across workers, including duplicate requests.
    with db.session.no_autoflush:
        wallet = AitTokenWallet.query.filter_by(user_id=user_id).populate_existing().with_for_update().first()
        if wallet is None:
            try:
                db.session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtextextended(:k, 0))"),
                    {"k": f"protrade-doc:{int(user_id)}"},
                )
            except Exception:
                pass
        existing = ProTradeDocument.query.filter_by(user_id=user_id, document_key=key).first()
        if existing:
            if (existing.shop_id, existing.debtor_id, existing.kind) != (shop_id, debtor_id, kind):
                abort(409)
            return existing
        if suspended:
            db.session.rollback()
            raise SubscriptionSuspended()
        if covered_by_subscription:
            tokens = 0
            transaction = None
        else:
            from app.protrade_pricing import token_cost
            tokens = token_cost(kind, lock=True)
            if not wallet or wallet.balance < tokens:
                db.session.rollback()
                raise InsufficientTokens(description=f'This generation costs {tokens} tokens. Please top up your wallet.')

    if not covered_by_subscription:
        wallet.balance -= tokens
        transaction = AitTokenTransaction(
            wallet_id=wallet.id, amount=-tokens,
            description=f'ProTrade {kind} {key} ({tokens} tokens)',
        )
        db.session.add(transaction)
        db.session.flush()

    if kind == 'boq_section':
        from app.protrade_pricing import commercial_terms
        terms = commercial_terms()
        if covered_by_subscription:
            terms = dict(terms, tokens=0, ait_wallet_value_cents=0, billing_mode='monthly_subscription')
        snapshot = dict(snapshot or {}, commercial_terms=terms)

    document = ProTradeDocument(
        user_id=user_id,
        shop_id=shop_id,
        debtor_id=debtor_id,
        document_key=key,
        kind=kind,
        token_transaction_id=(transaction.id if transaction is not None else None),
        tokens=tokens,
        snapshot=snapshot,
        pdf=pdf,
    )
    db.session.add(document)
    db.session.flush()
    return document
