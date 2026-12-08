# app/auth/pricing_helpers.py

from flask import current_app
from sqlalchemy import text

from app.extensions import db
from app.models.auth import AuthSubject


def activate_pm_enrollment(
    enrollment_id: int,
    country_code: str | None = None,
    local_currency: str | None = None,
) -> None:
    """Activate a Property Management enrollment while preserving selected country and currency.

    Resolves currency strictly from ref_country_currency when country_code is supplied.
    Never silently defaults country_code to 'ZA' or local_currency to 'ZAR'.
    Preserves legitimate pricing-version information without storing municipality data
    on user_enrollment.
    """
    cc = (country_code or "").strip().upper() or None
    if cc and (len(cc) != 2 or not cc.isalpha()):
        cc = None

    cur = (local_currency or "").strip().upper() or None
    if cur and (len(cur) != 3 or not cur.isalpha()):
        cur = None

    if cc and not cur:
        from app.program_billing.pm_pricing import resolve_pm_local_currency
        cur = resolve_pm_local_currency(country_code=cc, session=db.session)["currency_code"]

    prior_row = db.session.execute(
        text(
            "SELECT user_id, subject_id, status, country_code "
            "FROM user_enrollment WHERE id = :eid LIMIT 1"
        ),
        {"eid": enrollment_id},
    ).first()

    db.session.execute(
        text(
            """
            UPDATE user_enrollment
               SET country_code        = COALESCE(:cc, country_code),
                   local_currency      = COALESCE(:cur, local_currency),
                   local_amount_cents  = COALESCE(local_amount_cents, 0),
                   zar_amount_cents    = COALESCE(zar_amount_cents, 0),
                   price_version       = COALESCE(price_version, 'pm-tariff'),
                   price_locked_at     = COALESCE(price_locked_at, CURRENT_TIMESTAMP),
                   status              = 'active'
             WHERE id = :eid
            """
        ),
        {"eid": enrollment_id, "cc": cc, "cur": cur},
    )
    db.session.commit()

    if prior_row and (prior_row.status or "").lower() not in ("active", "paid"):
        try:
            from app.admin.user_activity_notifications import record_programme_enrolment
            record_programme_enrolment(
                int(prior_row.user_id),
                subject_id=int(prior_row.subject_id),
                enrollment_id=int(enrollment_id),
                country_code=cc or prior_row.country_code,
                session=db.session,
            )
        except Exception:
            pass


def activate_pt_enrollment(
    enrollment_id: int,
    country_code: str | None = None,
    local_currency: str | None = None,
) -> None:
    """Activate a ProTrade enrollment while preserving selected country and currency.

    Mirrors ``activate_pm_enrollment``:
    - Resolves currency strictly from ``ref_country_currency`` when ``country_code`` is supplied.
    - Never silently defaults ``country_code`` to 'ZA' or ``local_currency`` to 'ZAR'.
    - Sets zero once-off registration fees and marks enrollment active.
    """
    cc = (country_code or "").strip().upper() or None
    if cc and (len(cc) != 2 or not cc.isalpha()):
        cc = None

    cur = (local_currency or "").strip().upper() or None
    if cur and (len(cur) != 3 or not cur.isalpha()):
        cur = None

    if cc and not cur:
        from app.program_mechanic.pt_pricing import resolve_pt_local_currency
        cur = resolve_pt_local_currency(country_code=cc, session=db.session)["currency_code"]

    prior_row = db.session.execute(
        text(
            "SELECT user_id, subject_id, status, country_code "
            "FROM user_enrollment WHERE id = :eid LIMIT 1"
        ),
        {"eid": enrollment_id},
    ).first()

    db.session.execute(
        text(
            """
            UPDATE user_enrollment
               SET country_code        = COALESCE(:cc, country_code),
                   local_currency      = COALESCE(:cur, local_currency),
                   local_amount_cents  = COALESCE(local_amount_cents, 0),
                   zar_amount_cents    = COALESCE(zar_amount_cents, 0),
                   price_version       = COALESCE(price_version, 'pt-tariff'),
                   price_locked_at     = COALESCE(price_locked_at, CURRENT_TIMESTAMP),
                   status              = 'active'
             WHERE id = :eid
            """
        ),
        {"eid": enrollment_id, "cc": cc, "cur": cur},
    )
    db.session.commit()

    if prior_row and (prior_row.status or "").lower() not in ("active", "paid"):
        try:
            from app.admin.user_activity_notifications import record_programme_enrolment
            record_programme_enrolment(
                int(prior_row.user_id),
                subject_id=int(prior_row.subject_id),
                enrollment_id=int(enrollment_id),
                country_code=cc or prior_row.country_code,
                session=db.session,
            )
        except Exception:
            pass


def mark_loss_enrollment_free(enrollment_id: int) -> None:
    """
    Mark a LOSS enrollment as free (ad campaign).
    Keeps pricing columns consistent but zeroed.
    """
    prior_row = db.session.execute(
        text(
            "SELECT user_id, subject_id, status, country_code "
            "FROM user_enrollment WHERE id = :eid LIMIT 1"
        ),
        {"eid": enrollment_id},
    ).first()

    db.session.execute(
        text(
            """
            UPDATE user_enrollment
               SET country_code        = COALESCE(country_code, 'ZA'),
                   local_currency      = COALESCE(local_currency, 'ZAR'),
                   local_amount_cents  = COALESCE(local_amount_cents, 0),
                   zar_amount_cents    = COALESCE(zar_amount_cents, 0),
                   price_version       = COALESCE(price_version, '2025-11'),
                   price_locked_at     = COALESCE(price_locked_at, CURRENT_TIMESTAMP),
                   status              = 'active'
             WHERE id = :eid
            """
        ),
        {"eid": enrollment_id},
    )
    db.session.commit()

    if prior_row and (prior_row.status or "").lower() not in ("active", "paid"):
        try:
            from app.admin.user_activity_notifications import record_programme_enrolment
            record_programme_enrolment(
                int(prior_row.user_id),
                subject_id=int(prior_row.subject_id),
                enrollment_id=int(enrollment_id),
                country_code=prior_row.country_code,
                session=db.session,
            )
        except Exception:
            pass


def get_sms_base_price_cents(default_cents: int = 150000) -> int:
    """
    Return the current base price (in cents) for the SMS subject.
    Falls back to `default_cents` (R1500) if nothing configured.
    """
    from app.payments.country_prices import enabled_product_quote
    central = enabled_product_quote('sms','registration')
    if central:
        return central['zar_amount_cents']
    subj = AuthSubject.query.filter_by(slug="sms").first()
    if not subj:
        current_app.logger.warning(
            "get_sms_base_price_cents: SMS subject not found; using default."
        )
        return default_cents

    row = db.session.execute(
        text(
            """
            SELECT amount_cents
              FROM auth_pricing
             WHERE subject_id = :sid
               AND role = 'user'
               AND plan = 'enrollment'
               AND is_active = 1          -- works in SQLite + Postgres
             ORDER BY active_from DESC, id DESC
             LIMIT 1
            """
        ),
        {"sid": subj.id},
    ).scalar()

    if row is None:
        current_app.logger.info(
            "get_sms_base_price_cents: no active auth_pricing row; using default."
        )
        return default_cents

    try:
        return int(row)
    except Exception:
        current_app.logger.exception(
            "get_sms_base_price_cents: bad amount_cents=%r; using default.", row
        )
        return default_cents
