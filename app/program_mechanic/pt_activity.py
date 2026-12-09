"""ProTrade (PT) Monthly Activity Measurement, Franchisee Activity Register, and Admin Monitoring.

Design principles:
- Strictly read-only management & commercial analysis — NEVER deducts tokens or mutates financial records.
- Groups activity around independent businesses (``protrade_business``, ``pt-biz:<id>``), with
  clickable per-business shop & trade drill-downs.
- Accurately separates:
    * Draft quotations (``protrade_boq_quotes.is_draft IS TRUE`` for non-BOQ trades, or
      ``mech_job_cards.is_draft IS TRUE AND status = 'Quote'``) vs Completed quotations.
    * Completed multi-trade BOQs (``protrade_boq_quotes`` with ``lower(trade) = 'boq'`` where all
      sections covering all items have generated ``boq_section`` receipts — or finalised with
      generated section receipts) vs Draft/in-progress BOQs vs Individual BOQ sections.
    * Single-trade construction quotations stored in ``protrade_boq_quotes`` (``trade != 'boq'``)
      are NEVER counted as multi-trade BOQs.
    * Repeated Preview, Print, Download, and Email actions (``protrade_output_email``) NEVER
      inflate completed document counts.
- Preserves historical transaction-based token consumption (``SUM(protrade_document.tokens)``)
  for audit transparency.
- Distinguishes projected monthly charges from actual completed deductions and immutable
  ``ait_program_subscription_period`` paid snapshots.
- Reuses shared commercial classification (``classify_pt_operator_portfolio``) without
  duplicating pricing logic.
"""
from __future__ import annotations

import calendar
import io
import json
import re
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Set, Tuple

from sqlalchemy import text

from app.extensions import db
from app.program_pricing import format_tokens, q2
from app.program_subscriptions import billing_now, billing_today, billing_tz


def _table_exists(name: str, session) -> bool:
    try:
        with session.begin_nested():
            return session.execute(text("SELECT to_regclass(:n)"), {"n": name}).scalar() is not None
    except Exception:
        return False


def _table_columns(name: str, session) -> Set[str]:
    try:
        with session.begin_nested():
            rows = session.execute(
                text("""
                    SELECT attname
                      FROM pg_attribute
                     WHERE attrelid = to_regclass(:n)
                       AND attnum > 0
                       AND NOT attisdropped
                """),
                {"n": name},
            ).scalars().all()
            return set(rows)
    except Exception:
        return set()


def parse_pt_reporting_month(raw: Optional[str]) -> Tuple[str, date, date]:
    clean = str(raw or "").strip()
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", clean):
        clean = billing_today().strftime("%Y-%m")
    year, month = int(clean[:4]), int(clean[5:7])
    last_day = calendar.monthrange(year, month)[1]
    return clean, date(year, month, 1), date(year, month, last_day)


def _to_sast_date(val: Any) -> Optional[date]:
    if val is None:
        return None
    if isinstance(val, datetime):
        dt = val if val.tzinfo is not None else val.replace(tzinfo=timezone.utc)
        return dt.astimezone(billing_tz()).date()
    if isinstance(val, date):
        return val
    return None


def _pt_trade_label(raw_trade: Optional[str]) -> str:
    clean = str(raw_trade or "mechanic").strip().lower()
    if clean == "boq":
        return "BOQ"
    return clean.replace("_", " ").title()


def _parse_json_list(val: Any) -> list:
    if isinstance(val, list):
        return val
    if isinstance(val, str) and val.strip():
        try:
            parsed = json.loads(val)
            return parsed if isinstance(parsed, list) else []
        except Exception:
            return []
    return []


def _boq_sections_complete(quote_row: dict, generated_section_ids: Set[str]) -> bool:
    """Return True iff a multi-trade BOQ (`trade == 'boq'`) is genuinely completed.

    Matches ``app.protrade_sections.require_paid_sections``:
    - Every item in ``quote.items`` must be assigned to a section in ``quote.boq_sections``,
      AND every section must have a generated ``protrade_document`` (``kind = 'boq_section'``)
      receipt.
    - Fallback for legacy/minimal rows where ``boq_sections`` is empty: requires
      ``is_draft IS FALSE`` AND at least one generated ``boq_section`` receipt.
    """
    sections = _parse_json_list(quote_row.get("boq_sections"))
    items = _parse_json_list(quote_row.get("items"))
    is_draft = quote_row.get("is_draft")

    if sections:
        assigned: List[str] = []
        for sec in sections:
            if not isinstance(sec, dict):
                return False
            sid = str(sec.get("id") or "").strip()
            if not sid or sid not in generated_section_ids:
                return False
            sec_items = sec.get("items") or []
            assigned.extend(str(x) for x in sec_items)
        if not assigned:
            return False
        if items:
            expected_item_ids = sorted(
                str(line.get("source_item_id"))
                for line in items
                if isinstance(line, dict) and line.get("source_item_id") is not None
            )
            if expected_item_ids and sorted(assigned) != expected_item_ids:
                return False
        return True

    # Legacy/minimal BOQ without structured boq_sections metadata: must be finalised (not draft) with >=1 section receipt
    if is_draft is True:
        return False
    return bool(generated_section_ids)


def _load_paid_period_snapshots_for_month(
    user_id: int,
    month_start: date,
    month_end: date,
    session,
) -> Dict[str, Any]:
    """Read immutable paid-period snapshots for `mechanic` in `[month_start, month_end]`."""
    out: Dict[str, Any] = {
        "paid_periods_count": 0,
        "actual_ait_deducted": Decimal("0.00"),
        "actual_ait_deducted_2dp": "0.00",
        "snapshot_standard_total": Decimal("0.00"),
        "snapshot_standard_total_2dp": "0.00",
        "snapshot_margin_total": Decimal("0.00"),
        "snapshot_margin_total_2dp": "0.00",
        "per_client_snapshot": {},
        "periods": [],
    }
    if not _table_exists("ait_program_subscription_period", session):
        return out
    try:
        with session.begin_nested():
            rows = session.execute(
                text("""
                    SELECT id, period_key, period_reference, period_start, period_end,
                           classification, tariff_tokens, standard_total_tokens,
                           retained_margin_tokens, portfolio_snapshot_json, deducted_at
                      FROM ait_program_subscription_period
                     WHERE user_id = :uid
                       AND program_slug = 'mechanic'
                       AND is_paid = TRUE
                       AND status = 'paid'
                       AND period_start >= :mstart
                       AND period_start <= :mend
                     ORDER BY period_start ASC, id ASC
                """),
                {"uid": int(user_id), "mstart": month_start, "mend": month_end},
            ).mappings().all()
    except Exception:
        return out

    ait_tot = Decimal("0.00")
    std_tot = Decimal("0.00")
    mgn_tot = Decimal("0.00")
    per_client: Dict[str, Dict[str, Decimal]] = {}
    periods_list: List[dict] = []

    for r in rows:
        t_tok = q2(r["tariff_tokens"] or Decimal("0.00"))
        s_tok = q2(r["standard_total_tokens"] or Decimal("0.00"))
        m_tok = q2(r["retained_margin_tokens"] or Decimal("0.00"))
        ait_tot = q2(ait_tot + t_tok)
        std_tot = q2(std_tot + s_tok)
        mgn_tot = q2(mgn_tot + m_tok)

        snap = {}
        try:
            snap = json.loads(r["portfolio_snapshot_json"] or "{}")
        except Exception:
            snap = {}
        for c in snap.get("clients") or []:
            ck = str(c.get("client_key") or "").strip()
            if not ck:
                continue
            prev = per_client.setdefault(
                ck,
                {
                    "standard_tariff": Decimal("0.00"),
                    "ait_charge": Decimal("0.00"),
                    "potential_margin": Decimal("0.00"),
                },
            )
            prev["standard_tariff"] = q2(prev["standard_tariff"] + q2(c.get("full_client_tariff") or Decimal("0.00")))
            prev["ait_charge"] = q2(prev["ait_charge"] + q2(c.get("ait_charge") or Decimal("0.00")))
            prev["potential_margin"] = q2(
                prev["potential_margin"] + q2(c.get("potential_franchisee_margin") or Decimal("0.00"))
            )

        periods_list.append({
            "id": int(r["id"]),
            "period_key": r["period_key"],
            "period_reference": r["period_reference"],
            "period_start": r["period_start"],
            "period_end": r["period_end"],
            "classification": r["classification"],
            "tariff_tokens": t_tok,
            "tariff_tokens_2dp": f"{t_tok:.2f}",
            "standard_total_tokens": s_tok,
            "standard_total_tokens_2dp": f"{s_tok:.2f}",
            "retained_margin_tokens": m_tok,
            "retained_margin_tokens_2dp": f"{m_tok:.2f}",
            "deducted_at": r["deducted_at"],
        })

    out.update({
        "paid_periods_count": len(rows),
        "actual_ait_deducted": ait_tot,
        "actual_ait_deducted_2dp": f"{ait_tot:.2f}",
        "snapshot_standard_total": std_tot,
        "snapshot_standard_total_2dp": f"{std_tot:.2f}",
        "snapshot_margin_total": mgn_tot,
        "snapshot_margin_total_2dp": f"{mgn_tot:.2f}",
        "per_client_snapshot": per_client,
        "periods": periods_list,
    })
    return out


def _measure_shop_monthly_counts(
    user_id: int,
    shop_ids: List[int],
    shop_trades: Dict[int, str],
    month_start: date,
    month_end: date,
    session,
) -> Dict[int, Dict[str, int]]:
    """Compute exact read-only monthly document counts per shop_id for `user_id`.

    Strictly distinguishes drafts, completed documents, multi-trade BOQs, individual
    BOQ sections, and single-trade construction quotes, and ignores repeated outputs.
    """
    uid = int(user_id)
    counts: Dict[int, Dict[str, int]] = {
        int(sid): {
            "quotations": 0,
            "draft_quotations": 0,
            "invoices": 0,
            "soas": 0,
            "boqs": 0,
            "draft_boqs": 0,
            "boq_sections": 0,
            "historical_tokens_used": 0,
        }
        for sid in shop_ids
    }
    if not shop_ids:
        return counts

    # 1. Load ProTradeBoqQuote rows for this user & shops (to check is_draft & multi-trade BOQ structure)
    boq_quotes_by_id: Dict[int, dict] = {}
    if _table_exists("protrade_boq_quotes", session):
        bq_cols = _table_columns("protrade_boq_quotes", session)
        sel_draft = "is_draft" if "is_draft" in bq_cols else "FALSE::boolean AS is_draft"
        sel_secs = "boq_sections" if "boq_sections" in bq_cols else "'[]'::json AS boq_sections"
        sel_items = "items" if "items" in bq_cols else "'[]'::json AS items"
        try:
            with session.begin_nested():
                bq_rows = session.execute(
                    text(f"""
                        SELECT id, shop_id, trade, {sel_draft}, {sel_secs}, {sel_items}, created_at
                          FROM protrade_boq_quotes
                         WHERE user_id = :uid
                           AND shop_id = ANY(:sids)
                    """),
                    {"uid": uid, "sids": [int(s) for s in shop_ids]},
                ).mappings().all()
            for r in bq_rows:
                boq_quotes_by_id[int(r["id"])] = dict(r)
        except Exception:
            boq_quotes_by_id = {}

    # 2. Load MechJobCard rows for this user's shops (to check is_draft on mechanic quotations)
    job_cards_by_id: Dict[int, dict] = {}
    if _table_exists("mech_job_cards", session):
        jc_cols = _table_columns("mech_job_cards", session)
        sel_draft = "is_draft" if "is_draft" in jc_cols else "FALSE::boolean AS is_draft"
        sel_status = "status" if "status" in jc_cols else "'Quote'::text AS status"
        try:
            with session.begin_nested():
                jc_rows = session.execute(
                    text(f"""
                        SELECT id, shop_id, {sel_draft}, {sel_status}, created_at
                          FROM mech_job_cards
                         WHERE shop_id = ANY(:sids)
                    """),
                    {"sids": [int(s) for s in shop_ids]},
                ).mappings().all()
            for r in jc_rows:
                job_cards_by_id[int(r["id"])] = dict(r)
        except Exception:
            job_cards_by_id = {}

    # 3. Load ALL ProTradeDocument receipts for this user & shops
    #    (we need all-time boq_section receipts to know whether a BOQ's sections are complete,
    #    then attribute the completed BOQ to the SAST month of MAX(section_receipt.created_at)!)
    docs: List[dict] = []
    if _table_exists("protrade_document", session):
        try:
            with session.begin_nested():
                doc_rows = session.execute(
                    text("""
                        SELECT id, shop_id, document_key, kind, tokens, created_at
                          FROM protrade_document
                         WHERE user_id = :uid
                           AND shop_id = ANY(:sids)
                         ORDER BY id ASC
                    """),
                    {"uid": uid, "sids": [int(s) for s in shop_ids]},
                ).mappings().all()
            docs = [dict(r) for r in doc_rows]
        except Exception:
            docs = []

    # Track generated BOQ sections across all time per quote_id: {quote_id: (shop_id, {sec_id: created_date})}
    boq_section_receipts: Dict[int, Dict[str, Any]] = {}
    seen_draft_quote_ids: Set[Tuple[str, int]] = set()

    for d in docs:
        sid = int(d["shop_id"])
        if sid not in counts:
            continue
        doc_date = _to_sast_date(d.get("created_at"))
        in_month = bool(doc_date is not None and month_start <= doc_date <= month_end)
        kind = str(d.get("kind") or "").strip().lower()
        key = str(d.get("document_key") or "").strip()
        toks = int(d.get("tokens") or 0)

        if in_month:
            counts[sid]["historical_tokens_used"] += toks

        if kind == "quote":
            if not in_month:
                continue
            # Check whether this quote receipt belongs to an open draft or a BOQ shop
            is_open_draft = False
            is_boq_trade = False
            if key.startswith("boq-quote:"):
                raw_qid = key.split(":", 1)[1].strip()
                if raw_qid.isdigit():
                    qid = int(raw_qid)
                    qrow = boq_quotes_by_id.get(qid)
                    if qrow is not None:
                        if str(qrow.get("trade") or "").strip().lower() == "boq":
                            is_boq_trade = True
                        elif qrow.get("is_draft") is True:
                            is_open_draft = True
                            seen_draft_quote_ids.add(("boq_quote", qid))
            elif key.startswith("mechanic-quote:"):
                raw_jid = key.split(":", 1)[1].strip()
                if raw_jid.isdigit():
                    jid = int(raw_jid)
                    jrow = job_cards_by_id.get(jid)
                    if jrow is not None and jrow.get("is_draft") is True and str(jrow.get("status") or "") == "Quote":
                        is_open_draft = True
                        seen_draft_quote_ids.add(("mech_job", jid))

            if is_boq_trade:
                continue
            if is_open_draft:
                counts[sid]["draft_quotations"] += 1
            else:
                counts[sid]["quotations"] += 1

        elif kind == "invoice":
            if in_month:
                counts[sid]["invoices"] += 1

        elif kind == "soa":
            if in_month:
                counts[sid]["soas"] += 1

        elif kind == "boq_section":
            if in_month:
                counts[sid]["boq_sections"] += 1
            # Key format: boq-section:<quote_id>:<section_id>
            parts = key.split(":")
            if len(parts) >= 3 and parts[0] == "boq-section" and parts[1].isdigit():
                qid = int(parts[1])
                sec_id = parts[2].strip()
                entry = boq_section_receipts.setdefault(
                    qid,
                    {"shop_id": sid, "section_ids": set(), "max_date": None},
                )
                entry["section_ids"].add(sec_id)
                if doc_date is not None:
                    if entry["max_date"] is None or doc_date > entry["max_date"]:
                        entry["max_date"] = doc_date

    # 4. Count open drafts that may not yet have a protrade_document row (in reporting month)
    for qid, qrow in boq_quotes_by_id.items():
        sid = int(qrow["shop_id"])
        if sid not in counts:
            continue
        q_trade = str(qrow.get("trade") or "").strip().lower()
        q_date = _to_sast_date(qrow.get("created_at"))
        in_month = bool(q_date is not None and month_start <= q_date <= month_end)
        if q_trade != "boq":
            # Ordinary single-trade quote: NEVER counted as a multi-trade BOQ!
            if qrow.get("is_draft") is True and in_month and ("boq_quote", qid) not in seen_draft_quote_ids:
                counts[sid]["draft_quotations"] += 1
                seen_draft_quote_ids.add(("boq_quote", qid))
            continue

        # Multi-trade BOQ (`lower(trade) == 'boq'` ONLY)
        sec_info = boq_section_receipts.get(qid)
        gen_sec_ids = set(sec_info["section_ids"]) if sec_info else set()
        if _boq_sections_complete(qrow, gen_sec_ids):
            completion_date = (sec_info["max_date"] if sec_info and sec_info.get("max_date") else q_date)
            if completion_date is not None and month_start <= completion_date <= month_end:
                counts[sid]["boqs"] += 1
        else:
            # Draft / incomplete multi-trade BOQ
            activity_date = (sec_info["max_date"] if sec_info and sec_info.get("max_date") else q_date)
            if activity_date is not None and month_start <= activity_date <= month_end:
                counts[sid]["draft_boqs"] += 1

    # Also handle minimal/synthetic schemas where boq_section receipts exist without a protrade_boq_quotes row
    for qid, sec_info in boq_section_receipts.items():
        if qid in boq_quotes_by_id:
            continue
        sid = int(sec_info["shop_id"])
        if sid not in counts:
            continue
        if str(shop_trades.get(sid) or "").strip().lower() != "boq":
            continue
        mdate = sec_info.get("max_date")
        if mdate is not None and month_start <= mdate <= month_end:
            counts[sid]["boqs"] += 1

    for jid, jrow in job_cards_by_id.items():
        sid = int(jrow["shop_id"])
        if sid not in counts:
            continue
        if jrow.get("is_draft") is True and str(jrow.get("status") or "") == "Quote":
            j_date = _to_sast_date(jrow.get("created_at"))
            if j_date is not None and month_start <= j_date <= month_end and ("mech_job", jid) not in seen_draft_quote_ids:
                counts[sid]["draft_quotations"] += 1
                seen_draft_quote_ids.add(("mech_job", jid))

    return counts


def measure_pt_monthly_activity(
    user_id: int,
    reporting_month: Optional[str] = None,
    *,
    session=None,
) -> Dict[str, Any]:
    """Build the redesigned business-grouped ProTrade Monthly Activity Register for ONE user.

    Strictly read-only — never triggers token deductions or alters financial records.
    """
    from app.program_mechanic.pt_pricing import classify_pt_operator_portfolio

    sess = session or db.session
    month_str, month_start, month_end = parse_pt_reporting_month(reporting_month)
    portfolio = classify_pt_operator_portfolio(int(user_id), session=sess)
    clients = list(portfolio.get("clients") or [])

    # Build shop metadata map across all active businesses owned by user_id
    all_shop_ids: List[int] = []
    shop_meta: Dict[int, Dict[str, Any]] = {}
    if _table_exists("mech_shops", sess):
        try:
            with sess.begin_nested():
                s_rows = sess.execute(
                    text("SELECT id, business_name, trade FROM mech_shops WHERE user_id = :uid ORDER BY id ASC"),
                    {"uid": int(user_id)},
                ).mappings().all()
            for sr in s_rows:
                sid = int(sr["id"])
                shop_meta[sid] = {
                    "shop_id": sid,
                    "shop_name": str(sr["business_name"] or f"Shop #{sid}").strip(),
                    "trade": str(sr["trade"] or "mechanic").strip().lower(),
                    "trade_label": _pt_trade_label(sr["trade"]),
                }
        except Exception:
            shop_meta = {}

    for c in clients:
        for sid in c.get("shop_ids") or []:
            all_shop_ids.append(int(sid))

    shop_trades = {sid: shop_meta.get(sid, {}).get("trade", "mechanic") for sid in all_shop_ids}
    shop_counts = _measure_shop_monthly_counts(
        int(user_id),
        all_shop_ids,
        shop_trades,
        month_start,
        month_end,
        sess,
    )
    paid_snap = _load_paid_period_snapshots_for_month(int(user_id), month_start, month_end, sess)

    rows_out: List[dict] = []
    tot_shops = 0
    tot_quotes = 0
    tot_draft_quotes = 0
    tot_invoices = 0
    tot_soas = 0
    tot_boqs = 0
    tot_draft_boqs = 0
    tot_boq_sections = 0
    tot_hist_tokens = 0
    tot_std = Decimal("0.00")
    tot_ait = Decimal("0.00")
    tot_margin = Decimal("0.00")

    for c in clients:
        sids = [int(s) for s in (c.get("shop_ids") or [])]
        shop_breakdown = []
        b_quotes = b_dquotes = b_inv = b_soas = b_boqs = b_dboqs = b_bsecs = b_htok = 0

        for sid in sids:
            sc = shop_counts.get(sid) or {}
            sm = shop_meta.get(sid) or {
                "shop_id": sid,
                "shop_name": f"Shop #{sid}",
                "trade": "mechanic",
                "trade_label": "Mechanic",
            }
            q_cnt = int(sc.get("quotations", 0))
            dq_cnt = int(sc.get("draft_quotations", 0))
            i_cnt = int(sc.get("invoices", 0))
            s_cnt = int(sc.get("soas", 0))
            boq_cnt = int(sc.get("boqs", 0))
            dboq_cnt = int(sc.get("draft_boqs", 0))
            bsec_cnt = int(sc.get("boq_sections", 0))
            htok = int(sc.get("historical_tokens_used", 0))

            b_quotes += q_cnt
            b_dquotes += dq_cnt
            b_inv += i_cnt
            b_soas += s_cnt
            b_boqs += boq_cnt
            b_dboqs += dboq_cnt
            b_bsecs += bsec_cnt
            b_htok += htok

            shop_breakdown.append({
                "shop_id": sid,
                "shop_name": sm["shop_name"],
                "trade": sm["trade"],
                "trade_label": sm["trade_label"],
                "quotations": q_cnt,
                "draft_quotations": dq_cnt,
                "invoices": i_cnt,
                "soas": s_cnt,
                "boqs": boq_cnt,
                "draft_boqs": dboq_cnt,
                "boq_sections": bsec_cnt,
                "historical_tokens_used": htok,
            })

        std_t = q2(c["standard_tariff"])
        ait_t = q2(c["ait_charge"])
        mgn_t = q2(c["potential_franchisee_margin"])
        trades = list(c.get("trades") or [])
        trades_disp = ", ".join(_pt_trade_label(t) for t in trades)

        tot_shops += len(sids)
        tot_quotes += b_quotes
        tot_draft_quotes += b_dquotes
        tot_invoices += b_inv
        tot_soas += b_soas
        tot_boqs += b_boqs
        tot_draft_boqs += b_dboqs
        tot_boq_sections += b_bsecs
        tot_hist_tokens += b_htok
        tot_std = q2(tot_std + std_t)
        tot_ait = q2(tot_ait + ait_t)
        tot_margin = q2(tot_margin + mgn_t)

        snap_client = paid_snap["per_client_snapshot"].get(c["client_key"])
        rows_out.append({
            "client_key": c["client_key"],
            "business_id": c.get("business_id"),
            "business_name": c["label"],
            "client_name": c["label"],
            "classification": c["tier"],
            "classification_label": c["tier_label"],
            "classification_reason": (
                "Active BOQ functionality enabled" if c.get("has_active_boq") else "Standard trade shops (no active BOQ)"
            ),
            "shop_ids": sids,
            "shop_count": len(sids),
            "shop_names": list(c.get("shop_names") or []),
            "trades": trades,
            "trades_display": trades_disp,
            "has_active_boq": bool(c.get("has_active_boq", False)),
            "quotations": b_quotes,
            "draft_quotations": b_dquotes,
            "invoices": b_inv,
            "soas": b_soas,
            "boqs": b_boqs,
            "draft_boqs": b_dboqs,
            "boq_sections": b_bsecs,
            "historical_tokens_used": b_htok,
            "standard_client_tariff": std_t,
            "standard_client_tariff_2dp": f"{std_t:.2f}",
            "discount_pct": int(c.get("discount_pct", 0)),
            "ait_charge": ait_t,
            "ait_charge_2dp": f"{ait_t:.2f}",
            "potential_margin": mgn_t,
            "potential_margin_2dp": f"{mgn_t:.2f}",
            "snapshot_ait_charge": snap_client["ait_charge"] if snap_client else None,
            "snapshot_ait_charge_2dp": f"{snap_client['ait_charge']:.2f}" if snap_client else None,
            "shop_breakdown": shop_breakdown,
        })

    return {
        "program_slug": "mechanic",
        "program_label": "ProTrade",
        "mode": "pt_monthly_business",
        "reporting_month": month_str,
        "month_start": month_start,
        "month_end": month_end,
        "summary": portfolio,
        "paid_snapshot": paid_snap,
        "rows": rows_out,
        "totals": {
            "client_count": len(rows_out),
            "business_count": len(rows_out),
            "shop_count": tot_shops,
            "quotations": tot_quotes,
            "draft_quotations": tot_draft_quotes,
            "invoices": tot_invoices,
            "soas": tot_soas,
            "boqs": tot_boqs,
            "draft_boqs": tot_draft_boqs,
            "boq_sections": tot_boq_sections,
            "historical_tokens_used": tot_hist_tokens,
            "standard_client_tariff": tot_std,
            "standard_client_tariff_2dp": f"{tot_std:.2f}",
            "ait_charge": tot_ait,
            "ait_charge_2dp": f"{tot_ait:.2f}",
            "potential_margin": tot_margin,
            "potential_margin_2dp": f"{tot_margin:.2f}",
        },
    }


def _pt_franchise_status_label(portfolio: dict) -> str:
    fr = portfolio.get("franchise") or {}
    if portfolio.get("is_eligible_franchisee"):
        fnum = fr.get("franchisee_number")
        return f"Active PT Franchisee ({fnum})" if fnum else "Active PT Franchisee"
    if fr.get("is_suspended"):
        return "Suspended Franchisee"
    if fr.get("is_active_franchisee") and not fr.get("programme_franchise_enabled"):
        return "Franchisee (PT Disabled)"
    return "Ordinary User"


def _list_registered_pt_user_ids(session) -> List[int]:
    """Find all registered ProTrade users (enrolled in mechanic or owning PT shops/businesses/subscriptions)."""
    uids: Set[int] = set()
    if _table_exists("user_enrollment", session) and _table_exists("auth_subject", session):
        try:
            with session.begin_nested():
                rows = session.execute(
                    text("""
                        SELECT DISTINCT ue.user_id
                          FROM user_enrollment ue
                          JOIN auth_subject s ON s.id = ue.subject_id
                         WHERE lower(s.slug) = 'mechanic'
                           AND ue.user_id IS NOT NULL
                    """)
                ).scalars().all()
            uids.update(int(x) for x in rows if x is not None)
        except Exception:
            pass
    if _table_exists("mech_shops", session):
        try:
            with session.begin_nested():
                rows = session.execute(
                    text("SELECT DISTINCT user_id FROM mech_shops WHERE user_id IS NOT NULL")
                ).scalars().all()
            uids.update(int(x) for x in rows if x is not None)
        except Exception:
            pass
    if _table_exists("protrade_business", session):
        try:
            with session.begin_nested():
                rows = session.execute(
                    text("SELECT DISTINCT user_id FROM protrade_business WHERE user_id IS NOT NULL")
                ).scalars().all()
            uids.update(int(x) for x in rows if x is not None)
        except Exception:
            pass
    if _table_exists("ait_program_subscription", session):
        try:
            with session.begin_nested():
                rows = session.execute(
                    text("SELECT DISTINCT user_id FROM ait_program_subscription WHERE program_slug = 'mechanic'")
                ).scalars().all()
            uids.update(int(x) for x in rows if x is not None)
        except Exception:
            pass
    return sorted(uids)


def build_pt_admin_activity_register(
    reporting_month: Optional[str] = None,
    *,
    session=None,
) -> Dict[str, Any]:
    """Build platform-wide Admin ProTrade Activity Register for `reporting_month` (read-only)."""
    from app.program_mechanic.pt_pricing import pt_pricing_config
    from app.program_subscriptions import get_pt_subscription_state

    sess = session or db.session
    month_str, month_start, month_end = parse_pt_reporting_month(reporting_month)
    cfg = pt_pricing_config(session=sess)

    user_ids = _list_registered_pt_user_ids(sess)
    users_by_id: Dict[int, dict] = {}
    if user_ids and _table_exists("user", sess):
        with sess.begin_nested():
            u_rows = sess.execute(
                text('SELECT id, name, email FROM "user" WHERE id = ANY(:uids)'),
                {"uids": user_ids},
            ).mappings().all()
        for ur in u_rows:
            users_by_id[int(ur["id"])] = dict(ur)

    rows_out: List[dict] = []
    tot_businesses = 0
    tot_shops = 0
    tot_basic = 0
    tot_comp = 0
    tot_quotes = 0
    tot_invoices = 0
    tot_soas = 0
    tot_boqs = 0
    tot_boq_sections = 0
    tot_hist_tokens = 0
    tot_std = Decimal("0.00")
    tot_disc = Decimal("0.00")
    tot_ait = Decimal("0.00")
    tot_actual_paid = Decimal("0.00")

    for uid in user_ids:
        u = users_by_id.get(uid)
        if not u:
            continue
        act = measure_pt_monthly_activity(uid, reporting_month=month_str, session=sess)
        portfolio = act["summary"]
        t = act["totals"]
        snap = act["paid_snapshot"]
        sub_state = get_pt_subscription_state(uid, evaluate_due=False, session=sess)

        trades_set: List[str] = []
        for brow in act["rows"]:
            for tr in brow.get("trades") or []:
                lbl = _pt_trade_label(tr)
                if lbl not in trades_set:
                    trades_set.append(lbl)

        std_t = q2(portfolio["combined_standard_tariff"])
        disc_t = q2(portfolio["total_discount"])
        ait_t = q2(portfolio["total_monthly_tokens"])
        actual_paid = q2(snap["actual_ait_deducted"])

        basic_c = int(portfolio["basic_client_count"])
        comp_c = int(portfolio["comprehensive_client_count"])
        biz_c = int(portfolio["independent_client_count"])
        shop_c = int(portfolio["total_shop_count"])

        tot_businesses += biz_c
        tot_shops += shop_c
        tot_basic += basic_c
        tot_comp += comp_c
        tot_quotes += int(t["quotations"])
        tot_invoices += int(t["invoices"])
        tot_soas += int(t["soas"])
        tot_boqs += int(t["boqs"])
        tot_boq_sections += int(t["boq_sections"])
        tot_hist_tokens += int(t["historical_tokens_used"])
        tot_std = q2(tot_std + std_t)
        tot_disc = q2(tot_disc + disc_t)
        tot_ait = q2(tot_ait + ait_t)
        tot_actual_paid = q2(tot_actual_paid + actual_paid)

        fr = portfolio.get("franchise") or {}
        rows_out.append({
            "user_id": uid,
            "user_name": (u.get("name") or "").strip() or (u.get("email") or f"User #{uid}"),
            "user_email": u.get("email") or "",
            "is_franchise_eligible": bool(portfolio.get("is_eligible_franchisee", False)),
            "is_active_franchisee": bool(fr.get("is_active_franchisee", False)),
            "is_suspended_franchisee": bool(fr.get("is_suspended", False)),
            "franchisee_number": fr.get("franchisee_number"),
            "franchise_status_label": _pt_franchise_status_label(portfolio),
            "classification": portfolio["classification"],
            "classification_label": portfolio["classification_label"],
            "independent_business_count": biz_c,
            "shop_count": shop_c,
            "trades_display": ", ".join(trades_set) if trades_set else "—",
            "basic_client_count": basic_c,
            "comprehensive_client_count": comp_c,
            "quotations": int(t["quotations"]),
            "draft_quotations": int(t["draft_quotations"]),
            "invoices": int(t["invoices"]),
            "soas": int(t["soas"]),
            "boqs": int(t["boqs"]),
            "draft_boqs": int(t["draft_boqs"]),
            "boq_sections": int(t["boq_sections"]),
            "historical_tokens_used": int(t["historical_tokens_used"]),
            "standard_total": std_t,
            "standard_total_2dp": f"{std_t:.2f}",
            "standard_total_display": format_tokens(std_t),
            "qualifies_for_commercial": bool(portfolio.get("qualifies_for_commercial", False)),
            "applied_discount_pct": int(portfolio.get("commercial_discount_pct", 0)),
            "discount_total": disc_t,
            "discount_total_2dp": f"{disc_t:.2f}",
            "discount_total_display": format_tokens(disc_t),
            "monthly_tariff": ait_t,
            "monthly_tariff_2dp": f"{ait_t:.2f}",
            "monthly_tariff_display": format_tokens(ait_t),
            "actual_paid_deduction_month": actual_paid,
            "actual_paid_deduction_month_2dp": f"{actual_paid:.2f}",
            "paid_periods_month": int(snap["paid_periods_count"]),
            "available_balance": sub_state["available_balance"],
            "available_balance_display": sub_state["available_balance_display"],
            "commencement_date": sub_state.get("commencement_date"),
            "last_deduction_at": sub_state.get("last_deduction_at"),
            "next_renewal_date": sub_state.get("next_renewal_date"),
            "subscription_status": sub_state["status"],
            "subscription_status_label": sub_state["status_label"],
            "shortfall": sub_state["shortfall"],
            "shortfall_display": sub_state["shortfall_display"],
        })

    rows_out.sort(key=lambda r: (r["user_name"].lower(), r["user_id"]))
    return {
        "program_slug": "mechanic",
        "program_label": "ProTrade",
        "reporting_month": month_str,
        "month_start": month_start,
        "month_end": month_end,
        "config": cfg.to_dict(),
        "rows": rows_out,
        "totals": {
            "user_count": len(rows_out),
            "independent_business_count": tot_businesses,
            "shop_count": tot_shops,
            "basic_client_count": tot_basic,
            "comprehensive_client_count": tot_comp,
            "quotations": tot_quotes,
            "invoices": tot_invoices,
            "soas": tot_soas,
            "boqs": tot_boqs,
            "boq_sections": tot_boq_sections,
            "historical_tokens_used": tot_hist_tokens,
            "standard_total": tot_std,
            "standard_total_2dp": f"{tot_std:.2f}",
            "standard_total_display": format_tokens(tot_std),
            "discount_total": tot_disc,
            "discount_total_2dp": f"{tot_disc:.2f}",
            "discount_total_display": format_tokens(tot_disc),
            "monthly_tariff": tot_ait,
            "monthly_tariff_2dp": f"{tot_ait:.2f}",
            "monthly_tariff_display": format_tokens(tot_ait),
            "actual_paid_deduction_month": tot_actual_paid,
            "actual_paid_deduction_month_2dp": f"{tot_actual_paid:.2f}",
        },
    }


def get_pt_admin_user_breakdown(
    user_id: int,
    *,
    reporting_month: Optional[str] = None,
    session=None,
) -> Optional[Dict[str, Any]]:
    """Build detailed single-user portfolio, monthly activity, and paid-period snapshot drill-down."""
    from app.program_subscriptions import get_pt_subscription_state

    sess = session or db.session
    if not _table_exists("user", sess):
        return None
    u = sess.execute(
        text('SELECT id, name, email FROM "user" WHERE id = :uid LIMIT 1'),
        {"uid": int(user_id)},
    ).mappings().first()
    if not u:
        return None

    act = measure_pt_monthly_activity(int(user_id), reporting_month=reporting_month, session=sess)
    portfolio = act["summary"]
    cfg = portfolio["config"]
    sub_state = get_pt_subscription_state(int(user_id), evaluate_due=False, session=sess)
    fr = portfolio.get("franchise") or {}

    # Recent immutable paid-period history (last 12 periods) for transparent historical vs projected audit
    paid_history: List[dict] = []
    if _table_exists("ait_program_subscription_period", sess):
        try:
            with sess.begin_nested():
                h_rows = sess.execute(
                    text("""
                        SELECT id, period_key, period_reference, period_start, period_end,
                               status, is_paid, classification, tariff_tokens,
                               standard_total_tokens, retained_margin_tokens, deducted_at
                          FROM ait_program_subscription_period
                         WHERE user_id = :uid AND program_slug = 'mechanic'
                         ORDER BY period_start DESC, id DESC
                         LIMIT 12
                    """),
                    {"uid": int(user_id)},
                ).mappings().all()
            for hr in h_rows:
                paid_history.append({
                    "period_key": hr["period_key"],
                    "period_reference": hr["period_reference"],
                    "period_start": hr["period_start"],
                    "period_end": hr["period_end"],
                    "status": hr["status"],
                    "is_paid": bool(hr["is_paid"]),
                    "classification": hr["classification"],
                    "tariff_tokens_2dp": f"{q2(hr['tariff_tokens'] or Decimal('0.00')):.2f}",
                    "standard_total_2dp": f"{q2(hr['standard_total_tokens'] or Decimal('0.00')):.2f}",
                    "retained_margin_2dp": f"{q2(hr['retained_margin_tokens'] or Decimal('0.00')):.2f}",
                    "deducted_at": hr["deducted_at"],
                })
        except Exception:
            paid_history = []

    std_t = q2(portfolio["combined_standard_tariff"])
    disc_t = q2(portfolio["total_discount"])
    ait_t = q2(portfolio["total_monthly_tokens"])
    mgn_t = q2(portfolio["total_potential_franchisee_margin"])

    return {
        "user_id": int(u["id"]),
        "user_name": (u["name"] or "").strip() or (u["email"] or f"User #{u['id']}"),
        "user_email": u["email"] or "",
        "reporting_month": act["reporting_month"],
        "classification": portfolio["classification"],
        "classification_label": portfolio["classification_label"],
        "franchise": fr,
        "is_active_franchisee": bool(fr.get("is_active_franchisee", False)),
        "programme_franchise_enabled": bool(fr.get("programme_franchise_enabled", False)),
        "is_franchise_eligible": bool(portfolio.get("is_eligible_franchisee", False)),
        "franchisee_number": fr.get("franchisee_number"),
        "franchise_status_label": _pt_franchise_status_label(portfolio),
        "qualifies_for_commercial": bool(portfolio.get("qualifies_for_commercial", False)),
        "commercial_qualifying_clients": int(cfg.commercial_qualifying_clients),
        "commercial_discount_pct": int(cfg.commercial_discount_pct),
        "applied_discount_pct": int(portfolio.get("commercial_discount_pct", 0)),
        "independent_business_count": int(portfolio["independent_client_count"]),
        "basic_client_count": int(portfolio["basic_client_count"]),
        "comprehensive_client_count": int(portfolio["comprehensive_client_count"]),
        "shop_count": int(portfolio["total_shop_count"]),
        "standard_total": std_t,
        "standard_total_2dp": f"{std_t:.2f}",
        "discount_total": disc_t,
        "discount_total_2dp": f"{disc_t:.2f}",
        "monthly_tariff": ait_t,
        "monthly_tariff_2dp": f"{ait_t:.2f}",
        "potential_franchisee_margin_total": mgn_t,
        "potential_franchisee_margin_total_2dp": f"{mgn_t:.2f}",
        "available_balance_display": sub_state["available_balance_display"],
        "subscription_status": sub_state["status"],
        "subscription_status_label": sub_state["status_label"],
        "commencement_date": sub_state.get("commencement_date"),
        "next_renewal_date": sub_state.get("next_renewal_date"),
        "grace_until": sub_state.get("grace_until"),
        "last_deduction_at": sub_state.get("last_deduction_at"),
        "businesses": act["rows"],
        "totals": act["totals"],
        "paid_snapshot": act["paid_snapshot"],
        "paid_history": paid_history,
    }


# ---------------------------------------------------------------------------
# Landscape ReportLab PDF Renderers (Franchisee & Admin PT Activity Register)
# ---------------------------------------------------------------------------


def render_pt_franchise_activity_register_pdf(
    activity: dict,
    *,
    franchisee_name: str,
    franchisee_number: str,
) -> bytes:
    """Render redesigned ProTrade Franchisee Monthly Activity Register as landscape A4 PDF."""
    from xml.sax.saxutils import escape as xe
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=landscape(A4),
        leftMargin=10 * mm,
        rightMargin=10 * mm,
        topMargin=11 * mm,
        bottomMargin=11 * mm,
        title=f"ProTrade Activity Register — {activity['reporting_month']}",
    )
    styles = getSampleStyleSheet()
    title_s = ParagraphStyle("PtFrActTitle", parent=styles["Heading1"], fontSize=14, textColor=colors.HexColor("#0f172a"), spaceAfter=3)
    meta_s = ParagraphStyle("PtFrActMeta", parent=styles["Normal"], fontSize=8.5, leading=12, textColor=colors.HexColor("#334155"))
    cell_s = ParagraphStyle("PtFrActCell", parent=styles["Normal"], fontSize=7.8, leading=10, textColor=colors.HexColor("#0f172a"))

    elements = [
        Paragraph("Franchisee Activity Register — ProTrade", title_s),
        Paragraph(
            f"<b>Franchisee:</b> {xe(franchisee_name)} ({xe(franchisee_number)}) &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Reporting Month:</b> {xe(activity['reporting_month'])} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Generated:</b> {billing_now().strftime('%d %b %Y, %H:%M SAST')}",
            meta_s,
        ),
        Spacer(1, 4 * mm),
    ]

    rows = [[
        "Business Name",
        "Shops & Trades",
        "Classification",
        "Quotes",
        "Invoices",
        "Debtor SOAs",
        "Multi-Trade BOQs",
        "Standard Tariff",
        "AIT Deduction",
    ]]
    for r in activity.get("rows") or []:
        shops_txt = ", ".join(r.get("shop_names") or []) or "—"
        trades_txt = r.get("trades_display") or ""
        shop_trade = shops_txt + (f" ({trades_txt})" if trades_txt else "")
        rows.append([
            Paragraph(xe(r["business_name"]), cell_s),
            Paragraph(xe(shop_trade), cell_s),
            r["classification_label"],
            str(r["quotations"]),
            str(r["invoices"]),
            str(r["soas"]),
            str(r["boqs"]),
            r["standard_client_tariff_2dp"],
            r["ait_charge_2dp"],
        ])
    t = activity["totals"]
    rows.append([
        "Total",
        f"{t['business_count']} business(es) · {t['shop_count']} shop(s)",
        "",
        str(t["quotations"]),
        str(t["invoices"]),
        str(t["soas"]),
        str(t["boqs"]),
        t["standard_client_tariff_2dp"],
        t["ait_charge_2dp"],
    ])

    # Usable landscape width: 297 - 20 = 277 mm
    tbl = Table(
        rows,
        colWidths=[48 * mm, 64 * mm, 26 * mm, 18 * mm, 19 * mm, 22 * mm, 26 * mm, 27 * mm, 27 * mm],
        repeatRows=1,
    )
    tbl.setStyle(
        TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e293b")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ("FONTSIZE", (0, 0), (-1, -1), 8),
            ("ALIGN", (3, 0), (-1, -1), "RIGHT"),
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("ROWBACKGROUNDS", (0, 1), (-1, -2), [colors.white, colors.HexColor("#f8fafc")]),
            ("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#eff6ff")),
            ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold"),
            ("LINEABOVE", (0, -1), (-1, -1), 0.8, colors.HexColor("#0f172a")),
            ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#cbd5e1")),
            ("INNERGRID", (0, 0), (-1, -2), 0.3, colors.HexColor("#e2e8f0")),
            ("TOPPADDING", (0, 0), (-1, -1), 4.5),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 4.5),
        ])
    )
    elements.append(tbl)
    elements.append(Spacer(1, 3 * mm))
    elements.append(
        Paragraph(
            "Counts reflect completed documents only (drafts and repeated outputs excluded). "
            "Activity counts are for management and commercial reporting and do not incur separate token deductions.",
            meta_s,
        )
    )
    doc.build(elements)
    return buf.getvalue()


def render_pt_admin_activity_register_pdf(register_data: dict, *, generated_at=None) -> bytes:
    """Render Admin ProTrade Activity Register as landscape A4 PDF via ReportLab."""
    from xml.sax.saxutils import escape as xe
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    gen_dt = billing_now(generated_at) if generated_at is not None else billing_now()
    reporting_month = str(register_data.get("reporting_month") or "")
    rows = list(register_data.get("rows") or [])
    t = register_data.get("totals") or {}

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=landscape(A4),
        leftMargin=9 * mm,
        rightMargin=9 * mm,
        topMargin=11 * mm,
        bottomMargin=11 * mm,
        title=f"ProTrade Activity Register ({reporting_month})",
    )
    styles = getSampleStyleSheet()
    title_s = ParagraphStyle("PtAdmTitle", parent=styles["Heading1"], fontSize=14, textColor=colors.HexColor("#0f172a"), spaceAfter=2)
    meta_s = ParagraphStyle("PtAdmMeta", parent=styles["Normal"], fontSize=8.3, leading=11.5, textColor=colors.HexColor("#334155"))
    cell_s = ParagraphStyle("PtAdmCell", parent=styles["Normal"], fontSize=7.0, leading=9.0, textColor=colors.HexColor("#0f172a"))
    hdr_s = ParagraphStyle("PtAdmHdr", parent=styles["Normal"], fontSize=6.9, leading=8.6, fontName="Helvetica-Bold", textColor=colors.white)

    elements = [
        Paragraph("ProTrade Activity Register", title_s),
        Paragraph(
            f"<b>Reporting Month:</b> {xe(reporting_month)} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Generated:</b> {gen_dt.strftime('%d %b %Y, %H:%M SAST')} &nbsp;&nbsp;|&nbsp;&nbsp; "
            f"<b>Scope:</b> Read-only administrative monitoring register (counts do not trigger separate charges)",
            meta_s,
        ),
        Spacer(1, 3.5 * mm),
    ]

    headers = [
        Paragraph("Registered User", hdr_s),
        Paragraph("Franchisee Status", hdr_s),
        Paragraph("Biz", hdr_s),
        Paragraph("Shops / Trades", hdr_s),
        Paragraph("Basic", hdr_s),
        Paragraph("Comp", hdr_s),
        Paragraph("Quotes", hdr_s),
        Paragraph("Inv", hdr_s),
        Paragraph("SOAs", hdr_s),
        Paragraph("BOQs", hdr_s),
        Paragraph("Standard Tariff", hdr_s),
        Paragraph("Discount", hdr_s),
        Paragraph("AIT Deduction", hdr_s),
    ]
    # Usable width: 297 - 18 = 279 mm
    col_widths = [
        42 * mm,  # User
        30 * mm,  # Franchisee Status
        11 * mm,  # Biz
        44 * mm,  # Shops / Trades
        12 * mm,  # Basic
        12 * mm,  # Comp
        14 * mm,  # Quotes
        13 * mm,  # Inv
        13 * mm,  # SOAs
        13 * mm,  # BOQs
        25 * mm,  # Standard Tariff
        25 * mm,  # Discount
        25 * mm,  # AIT Deduction
    ]

    table_data = [headers]
    for r in rows:
        name_html = f"<b>{xe(r['user_name'])}</b>"
        if r.get("user_email"):
            name_html += f"<br/><font size='6.2' color='#475569'>{xe(r['user_email'])}</font>"
        shop_trade_txt = f"{r['shop_count']} shop(s): {r['trades_display']}"
        disc_txt = f"{r['discount_total_2dp']} ({r['applied_discount_pct']}%)" if r["applied_discount_pct"] > 0 else "0.00"
        table_data.append([
            Paragraph(name_html, cell_s),
            Paragraph(xe(r["franchise_status_label"]), cell_s),
            str(r["independent_business_count"]),
            Paragraph(xe(shop_trade_txt), cell_s),
            str(r["basic_client_count"]),
            str(r["comprehensive_client_count"]),
            str(r["quotations"]),
            str(r["invoices"]),
            str(r["soas"]),
            str(r["boqs"]),
            r["standard_total_2dp"],
            disc_txt,
            r["monthly_tariff_2dp"],
        ])

    table_data.append([
        f"Total ({t.get('user_count', 0)} users)",
        "",
        str(t.get("independent_business_count", 0)),
        f"{t.get('shop_count', 0)} shop(s)",
        str(t.get("basic_client_count", 0)),
        str(t.get("comprehensive_client_count", 0)),
        str(t.get("quotations", 0)),
        str(t.get("invoices", 0)),
        str(t.get("soas", 0)),
        str(t.get("boqs", 0)),
        str(t.get("standard_total_2dp", "0.00")),
        str(t.get("discount_total_2dp", "0.00")),
        str(t.get("monthly_tariff_2dp", "0.00")),
    ])

    tbl = Table(table_data, colWidths=col_widths, repeatRows=1)
    tbl.setStyle(
        TableStyle([
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1e293b")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("FONTSIZE", (0, 1), (-1, -1), 7.2),
            ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ("ALIGN", (2, 1), (2, -1), "RIGHT"),
            ("ALIGN", (4, 1), (-1, -1), "RIGHT"),
            ("ROWBACKGROUNDS", (0, 1), (-1, -2), [colors.white, colors.HexColor("#f8fafc")]),
            ("BACKGROUND", (0, -1), (-1, -1), colors.HexColor("#eff6ff")),
            ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold"),
            ("LINEABOVE", (0, -1), (-1, -1), 0.8, colors.HexColor("#0f172a")),
            ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#94a3b8")),
            ("INNERGRID", (0, 0), (-1, -2), 0.3, colors.HexColor("#e2e8f0")),
            ("TOPPADDING", (0, 0), (-1, -1), 4),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
            ("LEFTPADDING", (0, 0), (-1, -1), 3),
            ("RIGHTPADDING", (0, 0), (-1, -1), 3),
        ])
    )
    elements.append(tbl)
    doc.build(elements)
    return buf.getvalue()
