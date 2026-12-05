"""Global reusable AIT geographical reference service (Country -> Province -> Municipality).

All queries use savepoint-safe schema inspection so application code remains 100%
compatible with production even before the `geo_ref_001` migration is applied.
"""
from __future__ import annotations

from typing import Dict, List, Optional

from sqlalchemy import text

# Verified automated municipal billing engines implemented in AIT application code.
# Enabling `automated_billing_supported = true` in the database alone NEVER enables
# automated billing unless `billing_engine_key` matches a verified engine in this set.
VERIFIED_BILLING_ENGINES = frozenset({"ethekwini_za_v1"})

DEFAULT_COUNTRY_CODE = "ZA"
DEFAULT_COUNTRY_NAME = "South Africa"


def _session(db_session=None):
    if db_session is not None:
        return db_session
    from app.extensions import db
    return db.session


def _table_exists(table_name: str, db_session=None) -> bool:
    sess = _session(db_session)
    try:
        with sess.begin_nested():
            return sess.execute(text("SELECT to_regclass(:t)"), {"t": table_name}).scalar() is not None
    except Exception:
        return False


def _column_exists(table_name: str, column_name: str, db_session=None) -> bool:
    sess = _session(db_session)
    try:
        with sess.begin_nested():
            return bool(
                sess.execute(
                    text("""
                        SELECT EXISTS(
                            SELECT 1 FROM pg_attribute
                             WHERE attrelid = to_regclass(:t)
                               AND attname = :c
                               AND NOT attisdropped
                        )
                    """),
                    {"t": table_name, "c": column_name},
                ).scalar()
            )
    except Exception:
        return False


def geo_schema_ready(db_session=None) -> bool:
    """Return True when ref_province, ref_municipality, ref_municipality_billing_config exist."""
    sess = _session(db_session)
    return (
        _table_exists("ref_province", sess)
        and _table_exists("ref_municipality", sess)
        and _table_exists("ref_municipality_billing_config", sess)
    )


def property_municipality_column_exists(db_session=None) -> bool:
    """Return True when bil_property.municipality_id exists in the active schema."""
    return _column_exists("bil_property", "municipality_id", _session(db_session))


def full_geo_ready(db_session=None) -> bool:
    sess = _session(db_session)
    return geo_schema_ready(sess) and property_municipality_column_exists(sess)


def list_provinces(country_code: str = DEFAULT_COUNTRY_CODE, db_session=None) -> List[dict]:
    sess = _session(db_session)
    if not geo_schema_ready(sess):
        return []
    cc = (country_code or DEFAULT_COUNTRY_CODE).strip().upper()
    with sess.begin_nested():
        rows = sess.execute(
            text("""
                SELECT id, country_code, code, short_code, name
                  FROM ref_province
                 WHERE upper(country_code) = :cc AND is_active = true
                 ORDER BY name ASC
            """),
            {"cc": cc},
        ).mappings().all()
    return [dict(r) for r in rows]


def list_selectable_municipalities_by_province(
    country_code: str = DEFAULT_COUNTRY_CODE,
    db_session=None,
) -> Dict[int, List[dict]]:
    """Return active property-selectable (Metropolitan & Local) municipalities grouped by province_id.

    District municipalities (Category C) are structural parents only and are excluded
    from property selection so they are never presented as interchangeable with Local
    municipalities.
    """
    sess = _session(db_session)
    if not geo_schema_ready(sess):
        return {}
    cc = (country_code or DEFAULT_COUNTRY_CODE).strip().upper()
    with sess.begin_nested():
        rows = sess.execute(
            text("""
                SELECT m.id,
                       m.province_id,
                       m.official_code,
                       m.name,
                       m.municipality_type,
                       m.category_code,
                       p.name AS province_name,
                       p.short_code AS province_short_code,
                       p.country_code,
                       d.id AS district_id,
                       d.official_code AS district_code,
                       d.name AS district_name,
                       COALESCE(cfg.general_pm_available, true) AS general_pm_available,
                       COALESCE(cfg.automated_billing_supported, false) AS automated_billing_supported,
                       cfg.billing_engine_key
                  FROM ref_municipality m
                  JOIN ref_province p ON p.id = m.province_id
                  LEFT JOIN ref_municipality d ON d.id = m.parent_municipality_id
                  LEFT JOIN ref_municipality_billing_config cfg ON cfg.municipality_id = m.id
                 WHERE upper(p.country_code) = :cc
                   AND p.is_active = true
                   AND m.is_active = true
                   AND m.is_selectable_for_property = true
                   AND m.municipality_type IN ('metropolitan', 'local')
                 ORDER BY p.name ASC,
                          CASE m.municipality_type WHEN 'metropolitan' THEN 0 ELSE 1 END,
                          m.name ASC
            """),
            {"cc": cc},
        ).mappings().all()
    grouped: Dict[int, List[dict]] = {}
    for r in rows:
        item = dict(r)
        item["verified_automated_billing"] = municipality_record_supports_automated_billing(item)
        item["display_label"] = format_municipality_option_label(item)
        grouped.setdefault(int(item["province_id"]), []).append(item)
    return grouped


def format_municipality_option_label(record: dict) -> str:
    name = (record.get("name") or "").strip()
    mtype = (record.get("municipality_type") or "").strip().lower()
    district = (record.get("district_name") or "").strip()
    if mtype == "metropolitan":
        return f"{name} (Metropolitan)"
    if mtype == "local" and district:
        return f"{name} — {district} District"
    return name


def municipality_record_supports_automated_billing(record: Optional[dict]) -> bool:
    """Return True ONLY when DB config enables automated billing AND engine is verified in code."""
    if not record:
        return False
    if not record.get("automated_billing_supported"):
        return False
    engine_key = (record.get("billing_engine_key") or "").strip()
    return bool(engine_key and engine_key in VERIFIED_BILLING_ENGINES)


def get_municipality_details(municipality_id: Optional[int], db_session=None) -> Optional[dict]:
    if not municipality_id:
        return None
    sess = _session(db_session)
    if not geo_schema_ready(sess):
        return None
    with sess.begin_nested():
        row = sess.execute(
            text("""
                SELECT m.id,
                       m.province_id,
                       m.official_code,
                       m.name,
                       m.municipality_type,
                       m.category_code,
                       m.is_selectable_for_property,
                       m.is_active,
                       p.code AS province_code,
                       p.short_code AS province_short_code,
                       p.name AS province_name,
                       p.country_code,
                       COALESCE(c.name, 'South Africa') AS country_name,
                       COALESCE(c.currency, 'ZAR') AS currency_code,
                       d.id AS district_id,
                       d.official_code AS district_code,
                       d.name AS district_name,
                       COALESCE(cfg.general_pm_available, true) AS general_pm_available,
                       COALESCE(cfg.automated_billing_supported, false) AS automated_billing_supported,
                       cfg.billing_engine_key,
                       cfg.tariff_system_label
                  FROM ref_municipality m
                  JOIN ref_province p ON p.id = m.province_id
                  LEFT JOIN ref_country_currency c ON upper(c.alpha2) = upper(p.country_code)
                  LEFT JOIN ref_municipality d ON d.id = m.parent_municipality_id
                  LEFT JOIN ref_municipality_billing_config cfg ON cfg.municipality_id = m.id
                 WHERE m.id = :mid
                 LIMIT 1
            """),
            {"mid": int(municipality_id)},
        ).mappings().first()
    if not row:
        return None
    item = dict(row)
    item["verified_automated_billing"] = municipality_record_supports_automated_billing(item)
    return item


def get_property_municipality(property_id: int, db_session=None) -> Optional[dict]:
    """Derive Country -> Province -> Municipality -> Billing Config directly from bil_property.municipality_id."""
    sess = _session(db_session)
    if not full_geo_ready(sess):
        return None
    with sess.begin_nested():
        mid = sess.execute(
            text("SELECT municipality_id FROM bil_property WHERE id = :pid"),
            {"pid": int(property_id)},
        ).scalar()
    if not mid:
        return None
    return get_municipality_details(int(mid), db_session=sess)


def get_municipalities_for_properties(property_ids: List[int], db_session=None) -> Dict[int, dict]:
    """Batch-fetch geographical details for a manager's property list."""
    if not property_ids:
        return {}
    sess = _session(db_session)
    if not full_geo_ready(sess):
        return {}
    with sess.begin_nested():
        rows = sess.execute(
            text("""
                SELECT bp.id AS property_id,
                       m.id AS municipality_id,
                       m.official_code,
                       m.name AS municipality_name,
                       m.municipality_type,
                       m.category_code,
                       p.id AS province_id,
                       p.name AS province_name,
                       p.short_code AS province_short_code,
                       p.country_code,
                       d.name AS district_name,
                       COALESCE(cfg.automated_billing_supported, false) AS automated_billing_supported,
                       cfg.billing_engine_key
                  FROM bil_property bp
                  JOIN ref_municipality m ON m.id = bp.municipality_id
                  JOIN ref_province p ON p.id = m.province_id
                  LEFT JOIN ref_municipality d ON d.id = m.parent_municipality_id
                  LEFT JOIN ref_municipality_billing_config cfg ON cfg.municipality_id = m.id
                 WHERE bp.id = ANY(:pids)
            """),
            {"pids": [int(p) for p in property_ids]},
        ).mappings().all()
    result: Dict[int, dict] = {}
    for r in rows:
        item = dict(r)
        item["verified_automated_billing"] = municipality_record_supports_automated_billing(item)
        result[int(item["property_id"])] = item
    return result


def validate_property_municipality_id(
    raw_municipality_id,
    *,
    raw_province_id=None,
    country_code: str = DEFAULT_COUNTRY_CODE,
    db_session=None,
) -> dict:
    """Validate that a submitted municipality_id is an active, property-selectable Metro/Local municipality."""
    sess = _session(db_session)
    try:
        mid = int(str(raw_municipality_id or "").strip())
    except (TypeError, ValueError):
        raise ValueError("Select a province and municipality.")
    if mid <= 0:
        raise ValueError("Select a province and municipality.")

    details = get_municipality_details(mid, db_session=sess)
    if not details or not details.get("is_active"):
        raise ValueError("Selected municipality is not available.")
    if (details.get("country_code") or "").upper() != (country_code or DEFAULT_COUNTRY_CODE).strip().upper():
        raise ValueError("Selected municipality does not belong to South Africa.")
    if not details.get("is_selectable_for_property") or details.get("municipality_type") not in ("metropolitan", "local"):
        raise ValueError("Select a metropolitan or local municipality for this property (district municipalities cannot be assigned directly).")

    if raw_province_id not in (None, ""):
        try:
            pid = int(str(raw_province_id).strip())
        except (TypeError, ValueError):
            raise ValueError("Select a valid province.")
        if int(details["province_id"]) != pid:
            raise ValueError("Selected municipality does not belong to the selected province.")

    return details
