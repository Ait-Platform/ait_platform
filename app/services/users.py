# app/services/users.py
from sqlalchemy import text as sa_text
from app.extensions import db



def _ensure_or_create_user_from_session(ctx: dict, *, award_signup_tokens: bool = True) -> int:
    """
    Make sure there's a user row for the staged registration context.
    Returns the user_id.
    Identity-only RCM signup opts out of the existing welcome-token award.
    """
    email = (ctx.get("email") or "").strip().lower()
    if not email:
        raise ValueError("Missing email in registration context")

    # derive a simple display name if not provided
    name = (ctx.get("full_name") or ctx.get("name") or
            email.split("@", 1)[0].replace(".", " ").replace("_", " ").title()).strip()

    pw_hash = ctx.get("password_hash") or ctx.get("pw_hash") or ""
    if not pw_hash:
        raise ValueError("Missing password hash in registration context")

    # already exists?
    row = db.session.execute(
        sa_text('SELECT id FROM "user" WHERE email = :e'),
        {"e": email},
    ).first()
    if row:
        return int(row.id)

    # ✅ INSERT into `name`, not `full_name`
    db.session.execute(
        sa_text("""
            INSERT INTO "user" (email, name, password_hash, is_active)
            VALUES (:email, :name, :pw_hash, 1)
        """),
        {"email": email, "name": name, "pw_hash": pw_hash},
    )

    db.session.flush()

    new_id = int(db.session.execute(
        sa_text('SELECT id FROM "user" WHERE email = :e'),
        {"e": email},
    ).scalar())

    # Create AitTokenWallet with welcome tokens for new users:
    # - Property Management ('billing'): centrally configured complimentary tokens (default 50), granted once.
    # - ProTrade ('mechanic'): centrally configured complimentary tokens (default 50), granted once.
    # - BudgetCash ('budget'): centrally configured SignupBonus (default 50).
    # - Other non-SACE/UIP subjects: legacy 100-token trial bonus.
    # Exclude SACE Endorsement and UIP users from receiving tokens/wallets.
    subject = (ctx.get("subject") or "").strip().lower()
    if award_signup_tokens and not subject.startswith("sace") and subject != "uip":
        if subject in ("billing", "metro_billing"):
            from app.program_pricing import grant_once_registration_complimentary_tokens
            grant_once_registration_complimentary_tokens(new_id, "billing", session=db.session)
            db.session.flush()
        elif subject == "mechanic":
            from app.program_pricing import grant_once_registration_complimentary_tokens
            grant_once_registration_complimentary_tokens(new_id, "mechanic", session=db.session)
            db.session.flush()
        else:
            if subject == "budget":
                tokens = 50
                try:
                    import app.models.billing as billing_mod
                    sb_cls = getattr(billing_mod, 'SignupBonus', None)
                    if sb_cls:
                        sb = sb_cls.query.filter_by(program_slug='budget').first()
                        if sb and sb.bonus_tokens is not None:
                            tokens = sb.bonus_tokens
                except Exception:
                    pass
                desc = "BudgetCash Welcome Bonus"
            else:
                tokens = 100
                desc = "Registration Trial Bonus"
            db.session.execute(
                sa_text("""
                    INSERT INTO ait_token_wallet (user_id, balance, created_at)
                    VALUES (:user_id, :tokens, CURRENT_TIMESTAMP)
                """),
                {"user_id": new_id, "tokens": tokens}
            )
            db.session.flush()

            wallet_id = int(db.session.execute(
                sa_text('SELECT id FROM ait_token_wallet WHERE user_id = :u'),
                {"u": new_id}
            ).scalar())

            db.session.execute(
                sa_text("""
                    INSERT INTO ait_token_transaction (wallet_id, amount, description, created_at)
                    VALUES (:wallet_id, :tokens, :desc, CURRENT_TIMESTAMP)
                """),
                {"wallet_id": wallet_id, "tokens": tokens, "desc": desc}
            )
            db.session.flush()

    db.session.commit()

    # Global AIT administrator activity notification (fail-safe; never blocks registration)
    try:
        from app.admin.user_activity_notifications import record_user_registration
        reg_cc = (
            (ctx.get("country_code") or "").strip().upper()
            or ((ctx.get("quote") or {}).get("country_code") or "").strip().upper()
            or None
        )
        record_user_registration(
            new_id,
            user_name=name,
            country_code=reg_cc,
            programme_slug=subject or None,
            session=db.session,
        )
    except Exception:
        pass

    return new_id
