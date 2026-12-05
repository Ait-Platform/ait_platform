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


def property_country_column_exists(db_session=None) -> bool:
    """Return True when bil_property.country_code exists in the active schema."""
    return _column_exists("bil_property", "country_code", _session(db_session))


def full_geo_ready(db_session=None) -> bool:
    sess = _session(db_session)
    return geo_schema_ready(sess) and property_municipality_column_exists(sess)


def list_active_countries(db_session=None) -> List[dict]:
    """Return active countries and currencies from ref_country_currency ordered by name."""
    sess = _session(db_session)
    if not _table_exists("ref_country_currency", sess):
        return []
    try:
        with sess.begin_nested():
            rows = sess.execute(
                text("""
                    SELECT upper(alpha2) AS alpha2,
                           COALESCE(NULLIF(btrim(name), ''), upper(alpha2)) AS name,
                           upper(currency) AS currency
                      FROM ref_country_currency
                     WHERE COALESCE(is_active, true) = true
                       AND alpha2 IS NOT NULL
                       AND btrim(alpha2) <> ''
                     ORDER BY name ASC, alpha2 ASC
                """)
            ).mappings().all()
        return [
            {
                "alpha2": str(r["alpha2"]).strip().upper(),
                "name": str(r["name"]).strip(),
                "currency": str(r["currency"]).strip().upper() if r["currency"] else "",
            }
            for r in rows
        ]
    except Exception:
        return []


def get_country_info(country_code: Optional[str], db_session=None) -> Optional[dict]:
    """Look up a single country row from ref_country_currency."""
    cc = (country_code or "").strip().upper()
    if len(cc) != 2 or not cc.isalpha():
        return None
    sess = _session(db_session)
    if not _table_exists("ref_country_currency", sess):
        return None
    try:
        with sess.begin_nested():
            row = sess.execute(
                text("""
                    SELECT upper(alpha2) AS alpha2,
                           COALESCE(NULLIF(btrim(name), ''), upper(alpha2)) AS name,
                           upper(currency) AS currency,
                           COALESCE(is_active, true) AS is_active
                      FROM ref_country_currency
                     WHERE upper(alpha2) = :cc
                     LIMIT 1
                """),
                {"cc": cc},
            ).mappings().first()
        if not row:
            return None
        return {
            "alpha2": str(row["alpha2"]).strip().upper(),
            "name": str(row["name"]).strip(),
            "currency": str(row["currency"]).strip().upper() if row["currency"] else "",
            "is_active": bool(row["is_active"]),
        }
    except Exception:
        return None


def validate_property_country_code(raw_country_code, *, db_session=None) -> dict:
    """Validate a submitted ISO alpha-2 country code against ref_country_currency."""
    cc = (str(raw_country_code or "")).strip().upper()
    if len(cc) != 2 or not cc.isalpha():
        raise ValueError("Select a valid country.")
    info = get_country_info(cc, db_session=db_session)
    if not info or not info.get("is_active"):
        raise ValueError("Selected country is not available.")
    return info


def list_provinces_by_country(db_session=None) -> Dict[str, List[dict]]:
    """Return active provinces grouped by uppercase country_code."""
    sess = _session(db_session)
    if not geo_schema_ready(sess):
        return {}
    with sess.begin_nested():
        rows = sess.execute(
            text("""
                SELECT id, upper(country_code) AS country_code, code, short_code, name
                  FROM ref_province
                 WHERE is_active = true
                 ORDER BY country_code ASC, name ASC
            """)
        ).mappings().all()
    grouped: Dict[str, List[dict]] = {}
    for r in rows:
        item = dict(r)
        grouped.setdefault(str(item["country_code"]).upper(), []).append(item)
    return grouped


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


def get_property_geography(property_id: int, db_session=None) -> dict:
    """Resolve saved geographical hierarchy strictly from the property's own DB record.

    NEVER infers a property's country from the manager's current session or enrollment.
    - When `bil_property.municipality_id` is set, derives Country -> Province -> Municipality -> Billing Config.
    - Otherwise, when `bil_property.country_code` exists and is populated, returns that saved country
      with province/municipality unassigned.
    - Otherwise returns an unassigned geographical record.
    """
    sess = _session(db_session)
    muni = get_property_municipality(int(property_id), db_session=sess)
    if muni:
        return {
            "has_country": True,
            "assigned_municipality": True,
            "country_code": str(muni["country_code"]).upper(),
            "country_name": muni.get("country_name") or str(muni["country_code"]).upper(),
            "currency_code": muni.get("currency_code") or "",
            "province_id": int(muni["province_id"]),
            "province_name": muni["province_name"],
            "municipality_id": int(muni["id"]),
            "municipality_name": muni["name"],
            "official_code": muni["official_code"],
            "municipality": muni,
            "verified_automated_billing": bool(muni.get("verified_automated_billing")),
        }

    saved_cc = None
    if property_country_column_exists(sess):
        with sess.begin_nested():
            raw_cc = sess.execute(
                text("SELECT country_code FROM bil_property WHERE id = :pid"),
                {"pid": int(property_id)},
            ).scalar()
        if raw_cc and str(raw_cc).strip():
            saved_cc = str(raw_cc).strip().upper()

    if saved_cc:
        cinfo = get_country_info(saved_cc, db_session=sess)
        return {
            "has_country": True,
            "assigned_municipality": False,
            "country_code": saved_cc,
            "country_name": (cinfo or {}).get("name") or saved_cc,
            "currency_code": (cinfo or {}).get("currency") or "",
            "province_id": None,
            "province_name": None,
            "municipality_id": None,
            "municipality_name": None,
            "official_code": None,
            "municipality": None,
            "verified_automated_billing": False,
        }

    return {
        "has_country": False,
        "assigned_municipality": False,
        "country_code": None,
        "country_name": None,
        "currency_code": "",
        "province_id": None,
        "province_name": None,
        "municipality_id": None,
        "municipality_name": None,
        "official_code": None,
        "municipality": None,
        "verified_automated_billing": False,
    }


def get_municipalities_for_properties(property_ids: List[int], db_session=None) -> Dict[int, dict]:
    """Batch-fetch saved geographical details for a manager's property list.

    Includes both municipality-assigned properties (derived Country -> Province -> Municipality)
    and country-only international properties when `bil_property.country_code` exists.
    Never infers country from manager session or enrollment.
    """
    if not property_ids:
        return {}
    sess = _session(db_session)
    if not full_geo_ready(sess):
        return {}
    pids = [int(p) for p in property_ids]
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
                       upper(p.country_code) AS country_code,
                       COALESCE(c.name, upper(p.country_code)) AS country_name,
                       d.name AS district_name,
                       COALESCE(cfg.automated_billing_supported, false) AS automated_billing_supported,
                       cfg.billing_engine_key
                  FROM bil_property bp
                  JOIN ref_municipality m ON m.id = bp.municipality_id
                  JOIN ref_province p ON p.id = m.province_id
                  LEFT JOIN ref_country_currency c ON upper(c.alpha2) = upper(p.country_code)
                  LEFT JOIN ref_municipality d ON d.id = m.parent_municipality_id
                  LEFT JOIN ref_municipality_billing_config cfg ON cfg.municipality_id = m.id
                 WHERE bp.id = ANY(:pids)
            """),
            {"pids": pids},
        ).mappings().all()
    result: Dict[int, dict] = {}
    for r in rows:
        item = dict(r)
        item["assigned_municipality"] = True
        item["verified_automated_billing"] = municipality_record_supports_automated_billing(item)
        result[int(item["property_id"])] = item

    remaining = [pid for pid in pids if pid not in result]
    if remaining and property_country_column_exists(sess):
        with sess.begin_nested():
            crows = sess.execute(
                text("""
                    SELECT bp.id AS property_id,
                           upper(bp.country_code) AS country_code,
                           COALESCE(c.name, upper(bp.country_code)) AS country_name
                      FROM bil_property bp
                      LEFT JOIN ref_country_currency c ON upper(c.alpha2) = upper(bp.country_code)
                     WHERE bp.id = ANY(:pids)
                       AND bp.country_code IS NOT NULL
                       AND btrim(bp.country_code) <> ''
                """),
                {"pids": remaining},
            ).mappings().all()
        for r in crows:
            result[int(r["property_id"])] = {
                "property_id": int(r["property_id"]),
                "municipality_id": None,
                "official_code": None,
                "municipality_name": None,
                "municipality_type": None,
                "category_code": None,
                "province_id": None,
                "province_name": None,
                "province_short_code": None,
                "country_code": str(r["country_code"]).upper(),
                "country_name": str(r["country_name"]),
                "district_name": None,
                "automated_billing_supported": False,
                "billing_engine_key": None,
                "assigned_municipality": False,
                "verified_automated_billing": False,
            }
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
    expected_cc = (country_code or DEFAULT_COUNTRY_CODE).strip().upper()
    if (details.get("country_code") or "").upper() != expected_cc:
        raise ValueError(f"Selected municipality does not belong to the selected country ({expected_cc}).")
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
