"""Property Management geographical & municipal billing policy (database-backed).

Derives municipality and automated billing eligibility directly from the selected
property's saved geographical relationship:
    bil_property.municipality_id -> ref_municipality -> ref_province -> ref_country_currency
    and ref_municipality_billing_config.

Automated municipal billing (eThekwini tariff calculations, reconciliation, METSOA)
requires BOTH:
1. `ref_municipality_billing_config.automated_billing_supported = true` in PostgreSQL, AND
2. `ref_municipality_billing_config.billing_engine_key` present in `VERIFIED_BILLING_ENGINES`.

Pre-migration production compatibility:
If `geo_ref_001` has not yet been applied to the active database, this module fails
safely to legacy behaviour so existing eThekwini properties remain operational until
the migration is executed.
"""
from __future__ import annotations

from typing import Optional

from flask import abort

from app.geo_service import (
    DEFAULT_COUNTRY_CODE,
    DEFAULT_COUNTRY_NAME,
    VERIFIED_BILLING_ENGINES,
    full_geo_ready,
    get_property_geography,
    get_property_municipality,
)

PM_LAUNCH_COUNTRY_CODE = DEFAULT_COUNTRY_CODE
PM_LAUNCH_COUNTRY_NAME = DEFAULT_COUNTRY_NAME
PM_LAUNCH_CURRENCY_CODE = "ZAR"

UNSUPPORTED_MUNICIPALITY_MESSAGE = (
    "Automated municipal billing is not yet available for this municipality. "
    "Utility charges calculated independently may be captured in the Ledger Hub."
)

UNSUPPORTED_COUNTRY_MESSAGE = (
    "Automated municipal billing is not yet available for this country or municipality. "
    "Utility charges calculated independently may be posted directly to the tenant ledger."
)

UNASSIGNED_MUNICIPALITY_MESSAGE = (
    "This property does not yet have a confirmed municipality. "
    "Confirm its location under Property & Owner to determine automated billing eligibility, "
    "or capture utility charges calculated independently in the Ledger Hub."
)


def get_property_municipality_context(property_id: int, *, db_session=None) -> dict:
    """Resolve saved geographical & automated-billing context for a specific property."""
    if db_session is None:
        from app.extensions import db
        db_session = db.session

    if not full_geo_ready(db_session):
        # Zero-downtime compatibility prior to geo_ref_001 migration execution.
        return {
            "geo_ready": False,
            "assigned": True,
            "municipality": None,
            "country_code": DEFAULT_COUNTRY_CODE,
            "country_name": DEFAULT_COUNTRY_NAME,
            "automated_billing_supported": True,
            "display_label": "eThekwini Municipality",
            "message": None,
        }

    geo = get_property_geography(int(property_id), db_session=db_session)
    muni = geo.get("municipality")
    if muni:
        supported = bool(muni.get("verified_automated_billing"))
        label = f"{muni['name']}, {muni['province_name']}"
        return {
            "geo_ready": True,
            "assigned": True,
            "municipality": muni,
            "country_code": geo.get("country_code"),
            "country_name": geo.get("country_name"),
            "automated_billing_supported": supported,
            "display_label": label,
            "message": None if supported else UNSUPPORTED_MUNICIPALITY_MESSAGE,
        }

    if geo.get("has_country"):
        return {
            "geo_ready": True,
            "assigned": True,
            "municipality": None,
            "country_code": geo.get("country_code"),
            "country_name": geo.get("country_name"),
            "automated_billing_supported": False,
            "display_label": geo.get("country_name") or geo.get("country_code"),
            "message": UNSUPPORTED_COUNTRY_MESSAGE,
        }

    return {
        "geo_ready": True,
        "assigned": False,
        "municipality": None,
        "country_code": None,
        "country_name": None,
        "automated_billing_supported": False,
        "display_label": "Unassigned",
        "message": UNASSIGNED_MUNICIPALITY_MESSAGE,
    }


def property_supports_automated_utilities(
    property_id: int,
    *,
    user_id: Optional[int] = None,  # retained for call-site compatibility
    db_session=None,
) -> bool:
    ctx = get_property_municipality_context(property_id, db_session=db_session)
    return bool(ctx["automated_billing_supported"])


def require_supported_municipality(
    property_id: int,
    *,
    user_id: Optional[int] = None,  # retained for call-site compatibility
    db_session=None,
) -> dict:
    """Block eThekwini tariff calculations, reconciliation, setup and METSOA on unsupported municipalities."""
    ctx = get_property_municipality_context(property_id, db_session=db_session)
    if not ctx["automated_billing_supported"]:
        abort(400, description=ctx["message"] or UNSUPPORTED_MUNICIPALITY_MESSAGE)
    return ctx
