"""Flask routes for ProTrade Project BOQ (registered on ``mechanic_bp``).

Inherits ``@mechanic_bp.before_request`` (``enforce_pt_subscription_readonly_guard``)
automatically so suspended ProTrade subscriptions remain strictly read-only while
preserving read access, Preview, Print, and PDF downloads.
"""
from __future__ import annotations

import secrets
from decimal import Decimal
from typing import Any, Dict, Optional

from flask import (
    Response,
    abort,
    current_app,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    send_file,
    session,
    url_for,
)
from flask_login import current_user, login_required
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer
from sqlalchemy import text

from app.extensions import db
from .boq_foundation_posting import guard_direct_changes, guard_node_change
from app.program_mechanic.boq_geometry import context as geometry_context, bind_cost, register_routes as register_geometry_routes
from app.program_mechanic.boq_activity_codes import materialise_component_activity
from app.program_mechanic.boq_footprints import footprint_context, register_footprint_routes
from app.program_mechanic.boq_foundation_capture import context as foundation_capture_context, register_routes as register_foundation_capture_routes
from .boq_superstructure import context as superstructure_context, register_routes as register_superstructure_routes
from .boq_level_heights import setup_context as level_setup_context, guard_level_removal
from app.program_mechanic.boq_dynamic_prices import capture_price, UNIT_IDS, activity_price_options
from app.program_mechanic.project_boq import (
    DIRECT_COMPONENT_LUMPSUM_CODE,
    ONE,
    PRESENTATION_MODES,
    REPORT_TYPES,
    REPORT_TYPE_LABELS,
    SCOPE_TYPES,
    SCOPE_TYPE_LABELS,
    build_selective_report,
    fmt_money,
    compute_project_state,
    issue_project_boq_snapshot,
    list_historical_standard_boq_quotes,
    list_user_projects,
    list_user_projects_with_totals,
    load_issued_snapshot,
    load_shop_price_list_options,
    load_shop_boq_specifications,
    load_shop_activity_catalogue,
    parse_decimal,
    project_boq_schema_ready,
    render_project_boq_pdf,
    resolve_presentation_mode,
    safe_pdf_filename,
    send_project_boq_email,
)
from app.program_mechanic.project_boq_catalog import (
    COMPONENT_CATEGORIES,
    component_catalogue_category,
    PROJECT_BOQ_UNITS,
    QUANTITY_MODE_CHOICES,
)
from app.program_mechanic.pt_pricing import (
    business_identity_schema_ready,
    list_user_businesses,
    resolve_pt_local_currency,
)

PROJECT_HUB_TABS = frozenset({"foundation_measurements","activity_measure", "footprint", "geometry", "activity_cost", "boq_register", "row_components", "row_activity", "project_setup", "project_info", "project_details", "structure", "measurements", "activities", "costing", "summary", "output"})
STRUCTURE_SUBTABS = frozenset({"project_info", "add_block", "add_level", "add_component", "register"})


def _pboq_signer() -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(current_app.config["SECRET_KEY"], salt="protrade-project-boq-output")


def _owned_project(project_id: int, user_id: int) -> Optional[Dict[str, Any]]:
    row = db.session.execute(
        text("SELECT id, user_id, business_id, shop_id, name FROM protrade_project_boq WHERE id = :pid AND user_id = :uid LIMIT 1"),
        {"pid": int(project_id), "uid": int(user_id)},
    ).mappings().first()
    return dict(row) if row else None


def _user_shops(user_id: int) -> list[dict]:
    try:
        has_biz_col = business_identity_schema_ready(db.session)
        biz_sel = ", business_id" if has_biz_col else ", NULL::int AS business_id"
        rows = db.session.execute(
            text(f"""
                SELECT id, business_name, trade, onboarding_status {biz_sel}
                  FROM mech_shops
                 WHERE user_id = :uid
                 ORDER BY lower(COALESCE(business_name, '')) ASC, id ASC
            """),
            {"uid": int(user_id)},
        ).mappings().all()
        return [dict(r) for r in rows]
    except Exception:
        return []


def _standard_boq_url(shops: list[dict], selected_shop_id: Optional[int] = None) -> str:
    boq_shop = next((s for s in shops if (s.get("trade") or "").lower() == "boq"), None)
    if boq_shop:
        return url_for("mechanic_bp.shop_debtor_register", shop_id=boq_shop["id"])
    return url_for("mechanic_bp.mechanic_dashboard", trade="boq", shop_id=selected_shop_id)


def _int_arg(name: str, default: Optional[int] = None) -> Optional[int]:
    raw = request.values.get(name)
    if raw is None or str(raw).strip() == "":
        return default
    try:
        return int(raw)
    except (ValueError, TypeError):
        return default


def _boq_register_rows(state):
    """Group existing components once by their saved parent; reuse exact totals."""
    rows = []
    block_ids = {b["id"] for b in state["blocks"]}
    def append(parent_id, block, level, block_id=None, level_id=None):
        components = [c for c in state["components"] if (c.get("parent_id") or 0) == parent_id]
        total = sum((c["summary"]["total_cost"] for c in components), Decimal("0"))
        rows.append(dict(parent_id=parent_id, block=block, level=level, block_id=block_id, level_id=level_id,
                         components=components, total_display=fmt_money(total)))
    for block in state["blocks"]:
        for level in block["levels"]:
            append(level["id"], block["name"], level["name"], block["id"], level["id"])
        if block["direct_components"] or not block["levels"]:
            append(block["id"], block["name"], "", block["id"])
    for level in state["levels"]:
        if level.get("parent_id") not in block_ids:
            append(level["id"], "", level["name"], None, level["id"])
    append(0, "", "")
    return rows


def _activity_scope(project_id, component_id, activity_id):
    if request.values.get("activity_id") and activity_id is None:
        abort(404)
    if activity_id is not None and not db.session.execute(text("""
        SELECT id FROM protrade_project_activity
         WHERE id=:aid AND project_id=:pid AND component_id=:cid AND user_id=:uid
    """), dict(aid=activity_id,pid=project_id,cid=component_id,uid=int(current_user.id))).scalar():
        abort(404)


def register_project_boq_routes(bp) -> None:
    from .boq_working_prices import register_routes as register_working_price_routes
    register_working_price_routes(bp)
    from .boq_strip_costing import register_routes as register_strip_routes
    register_strip_routes(bp)
    from .boq_basic_costing import register_routes as register_basic_routes
    register_basic_routes(bp)
    from .boq_construction_routes import register_routes as register_construction_routes
    register_construction_routes(bp)
    register_geometry_routes(bp)
    register_footprint_routes(bp)
    register_foundation_capture_routes(bp)
    register_superstructure_routes(bp)
    from .boq_level_heights import register_routes as register_level_height_routes
    register_level_height_routes(bp)
    from .boq_master_register import register_routes as register_master_routes
    register_master_routes(bp)
    from .boq_level_costing import register_routes as register_level_costing_routes
    register_level_costing_routes(bp)
    # ------------------------------------------------------------------
    # Main Project BOQ Hub (clean hub; at most ONE working area open)
    # ------------------------------------------------------------------
    @bp.route("/mechanic/project-boq", methods=["GET"], endpoint="project_boq_hub")
    @login_required
    def project_boq_hub():
        uid = int(current_user.id)
        shops = _user_shops(uid)
        shops_by_id = {int(s["id"]): s for s in shops}
        businesses = list_user_businesses(uid, include_archived=False, session=db.session)
        explicit_shop_id = _int_arg("shop_id")
        if request.args.get("shop_id") not in (None, ""):
            if explicit_shop_id is None or explicit_shop_id not in shops_by_id:
                abort(404)
            selected_shop_id = explicit_shop_id
            session["active_shop_id"] = selected_shop_id
        else:
            sess_shop = session.get("active_shop_id")
            try:
                sess_shop_id = int(sess_shop) if sess_shop is not None else None
            except (ValueError, TypeError):
                sess_shop_id = None
            selected_shop_id = sess_shop_id if sess_shop_id in shops_by_id else None
        selected_shop = shops_by_id.get(selected_shop_id) if selected_shop_id is not None else None
        standard_boq_url = _standard_boq_url(shops, selected_shop_id)

        if not project_boq_schema_ready(db.session):
            return render_template(
                "program_mechanic/project_boq/hub.html",
                schema_ready=False,
                projects=[],
                state=None,
                active_tab="",
                selected_component=None,
                shops=shops,
                selected_shop=selected_shop,
                businesses=businesses,
                standard_boq_url=standard_boq_url,
                selected_shop_id=selected_shop_id,
                component_categories=sorted(COMPONENT_CATEGORIES,key=lambda entry:entry[1].casefold()),
                units=sorted(set(PROJECT_BOQ_UNITS)|set(UNIT_IDS),key=str.casefold),
                quantity_modes=QUANTITY_MODE_CHOICES,
                report_types=REPORT_TYPES,
                scope_types=SCOPE_TYPES,
                presentation_modes=PRESENTATION_MODES,
            )

        include_archived = request.args.get("show_archived") == "1"
        project_id = _int_arg("project_id")
        if request.args.get("project_id") not in (None, "") and project_id is None:
            abort(404)

        # Resolve this shop directly without writing during navigation. Keep every
        # saved project separate and expose alternatives in Project Information.
        shop_projects = list_user_projects(uid, include_archived=True,
                                           shop_id=selected_shop_id, session=db.session)
        if project_id is None and selected_shop_id is not None:
            candidates = [p for p in shop_projects if p.get("shop_id") == selected_shop_id]
            candidates.sort(key=lambda p: (bool(p.get("is_archived")), int(p["id"])))
            if candidates:
                project_id = int(candidates[0]["id"])

        state = None
        if project_id is not None:
            state = compute_project_state(project_id, uid, session=db.session, include_output_support=request.args.get('tab')!='boq_register', measurements_only=request.args.get('entry')=='master_register')
            if state is None:
                abort(404)
            project_shop_id = state["project"].get("shop_id")
            if explicit_shop_id is not None and project_shop_id is not None and explicit_shop_id != project_shop_id:
                abort(404)
            # Saved project identity takes precedence over a stale dashboard session.
            selected_shop_id = int(project_shop_id) if project_shop_id in shops_by_id else None
            selected_shop = shops_by_id.get(selected_shop_id)
            if selected_shop_id is not None:
                session["active_shop_id"] = selected_shop_id

        # Dashboard entry resolves the existing owned project and registered block.
        # Navigation never creates or repairs building records.
        if state and request.args.get("entry") == "master_register":
            requested_block = _int_arg("block_id")
            if requested_block is not None:
                entry_block = next((b for b in state["blocks"] if b["id"] == requested_block), None)
                if entry_block is None:
                    abort(404)
            else:
                entry_block = next(iter(state["blocks"]), None)
            if entry_block:
                return redirect(url_for("mechanic_bp.project_boq_master_register",
                    project_id=project_id, block_id=entry_block["id"],
                    parent_menu="dashboard"))
            return redirect(url_for("mechanic_bp.project_boq_hub",project_id=project_id,shop_id=selected_shop_id,tab="project_setup"))

        raw_tab = (request.args.get("tab") or "").strip().lower()
        raw_sub = (request.args.get("sub") or "").strip().lower()

        project_register_rows = []
        historical_boq_quotes = []
        active_sub = ""

        if raw_tab in ("project_info", "project_details", "new_project"):
            raw_tab, raw_sub = "project_setup", "project_info"
        elif raw_tab == "project_register":
            raw_tab, raw_sub = "project_setup", "register"
        elif raw_tab == "structure":
            raw_tab = "project_setup"
        if raw_tab == "activities":
            raw_tab = "row_activity"
        elif raw_tab in ("measurements", "costing"):
            raw_tab = "activity_cost"
        active_tab = raw_tab if state and raw_tab in PROJECT_HUB_TABS else ""
        if active_tab == "project_setup":
            active_sub = raw_sub if raw_sub in STRUCTURE_SUBTABS else "project_info"

        if not state or request.args.get("show_saved") == "1":
            project_register_rows = list_user_projects_with_totals(
                uid, include_archived=True, shop_id=selected_shop_id, session=db.session)
            historical_boq_quotes = list_historical_standard_boq_quotes(
                uid, shop_id=selected_shop_id, session=db.session)
        shop_projects = list_user_projects(uid, include_archived=True,
                                           shop_id=selected_shop_id, session=db.session)

        register_rows = _boq_register_rows(state) if state else []
        register_scope_tree=[dict(id=block['id'],name=block['name'],levels=[dict(id=level['id'],name=level['name'],components=[component['id'] for component in state['components'] if component.get('parent_id')==level['id']]) for level in block['levels']]) for block in state['blocks']] if state else []
        measurement_node_id = _int_arg("measurement_node_id")
        if request.args.get("measurement_node_id") and (measurement_node_id is None or not state or measurement_node_id not in state["nodes_by_id"]):
            abort(404)
        if active_tab in ("geometry","footprint") and measurement_node_id is None:
            return redirect(url_for("mechanic_bp.project_boq_hub",project_id=project_id,shop_id=selected_shop_id))
        if active_tab=='footprint' and state['nodes_by_id'][measurement_node_id]['node_type']!='level':
            abort(404)

        if active_tab=='foundation_measurements' and request.args.get('block_id') is not None and _int_arg('block_id') is None:
            abort(404)
        selected_component = None
        component_id = _int_arg("component_id")
        if request.args.get("component_id") and component_id is None:
            abort(404)
        if state and component_id is not None:
            selected_component = state["nodes_by_id"].get(component_id)
            if not selected_component or selected_component["node_type"] != "component":
                abort(404)
        parent_id = _int_arg("parent_id")
        if request.args.get("parent_id") is not None and parent_id is None:
            abort(404)
        if parent_id is None:
            parent_id = (selected_component.get("parent_id") or 0) if selected_component else 0
        row_context = next((r for r in register_rows if r["parent_id"] == parent_id), None)
        if active_tab in ("row_components", "activity_cost") and row_context is None:
            abort(404)
        if selected_component and row_context and selected_component not in row_context["components"]:
            abort(404)
        if active_tab in ('','boq_register') and request.args.get('block_id'):
            block=state['nodes_by_id'].get(_int_arg('block_id'))
            if not block or block['node_type']!='block':abort(404)
            if row_context and row_context.get('level_id') and row_context['block_id']!=block['id']:abort(404)
            if not row_context or not row_context.get('level_id'):row_context=dict(block_id=block['id'],level_id=None,parent_id=0,components=[])
        # Register scope is navigation only; structure and totals remain Project Setup-owned.
        if active_tab in ('','boq_register','row_activity') and state and selected_component is None and (not row_context or not row_context.get('level_id')):
            scope_block=state['nodes_by_id'].get(row_context.get('block_id')) if row_context and row_context.get('block_id') else next(iter(state['blocks']),None)
            if scope_block and scope_block.get('levels'):
                scope_level=scope_block['levels'][0]
                row_context=next(row for row in register_rows if row['level_id']==scope_level['id'])
                parent_id=scope_level['id']
        row_components = row_context["components"] if row_context else []
        if active_tab in ('','boq_register') and (not row_context or not row_context.get('level_id')):row_components=[]
        if selected_component is None and row_components and active_tab not in ('','boq_register'):
            selected_component = row_components[0]

        activity_id = _int_arg("activity_id")
        if request.args.get("activity_id") and activity_id is None:
            abort(404)
        scoped_activity = None
        if activity_id is not None:
            scoped_activity = next((a for a in state.get("activities_by_component", {}).get(selected_component["id"], [])
                                    if int(a["id"]) == activity_id), None) if state and selected_component else None
            if scoped_activity is None:
                abort(404)
        activity_measure_level = None
        if active_tab == "activity_measure":
            if scoped_activity is None or selected_component is None:abort(404)
            if scoped_activity['unit'] not in ('m','m\u00b2','m\u00b3'):
                return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=selected_shop_id,tab='boq_register'))
            parent = state['nodes_by_id'].get(selected_component.get('parent_id'))
            if parent and parent['node_type']=='level':activity_measure_level=parent['id']
        setup_view=request.args.get('setup_view','') if active_tab=='project_setup' else ''
        if setup_view and setup_view not in ('measurements','structure','geometry'):abort(404)
        if active_tab=='foundation_measurements':
            return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=selected_shop_id,tab='project_setup',setup_view='measurements' if measurement_node_id or _int_arg('block_id') else None,measurement_node_id=measurement_node_id,block_id=_int_arg('block_id')))
        if setup_view:
            if measurement_node_id is None and _int_arg('block_id'):
                block=state['nodes_by_id'].get(_int_arg('block_id'))
                if not block or block['node_type']!='block':abort(404)
                if not block['levels']:return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=selected_shop_id,tab='project_setup'))
                measurement_node_id=block['levels'][0]['id']
            level=state['nodes_by_id'].get(measurement_node_id)
            if not level or level['node_type']!='level' or level.get('inactive_structure'):abort(404)
            selected_component=None;scoped_activity=None
            row_context=next((row for row in register_rows if row['level_id']==level['id']),None)
            if not row_context or not row_context.get('block_id'):abort(404)
        costing_workspace = request.args.get('cost_workspace','') if active_tab=='activity_cost' else ''
        if costing_workspace in ('measurement','superstructure') and row_context and row_context.get('level_id'):
            return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=selected_shop_id,tab='project_setup',setup_view='structure' if costing_workspace=='superstructure' else 'measurements',measurement_node_id=row_context['level_id'],block_id=row_context['block_id'],structural_view=request.args.get('structural_view'),layout_scope=request.args.get('layout_scope')))
        costing_measure_level = None
        if costing_workspace in ('measurement','superstructure'):
            if not selected_component or not scoped_activity or not row_context or not row_context.get('level_id') or not row_context.get('block_id'):abort(404)
            costing_measure_level=row_context['level_id']
            if measurement_node_id is not None and measurement_node_id!=costing_measure_level:abort(404)
            if request.args.get('block_id') is not None and _int_arg('block_id')!=row_context['block_id']:abort(404)
        activity_register = active_tab == 'activity_measure'
        price_catalogue = load_shop_activity_catalogue(uid, selected_shop_id, session=db.session, complete_components=True) if state and selected_shop_id else []
        activity_totals = {}
        for costs in (state.get("cost_items_by_component", {}).values() if state else []):
            for cost in costs:
                aid = cost["activity_id"]
                activity_totals[aid] = activity_totals.get(aid, Decimal("0")) + (cost.get("amount_exact") or Decimal("0"))
        activity_total_display = {aid: fmt_money(value) for aid,value in activity_totals.items()}

        suggested_activities = []
        full_catalogue = []
        price_list_options = []
        report_preview = None
        email_token = ""
        selected_report_type = request.args.get("report_type") or "cost_summary"
        raw_presentation = (request.args.get("presentation") or "").strip() or None
        resolved_pres, _, _ = resolve_presentation_mode(selected_report_type, raw_presentation)

        if state:
            if active_tab in ("row_activity", "activity_cost"):
                full_catalogue = price_catalogue
                price_list_options = load_shop_price_list_options(uid, selected_shop_id, session=db.session) if selected_shop_id else []
            if active_tab == "output":
                issue_id = _int_arg("issue_id")
                report_type = selected_report_type
                scope_type = request.args.get("scope_type") or "project"
                scope_id = _int_arg("scope_id")
                scope_value = (request.args.get("scope_value") or "").strip() or None
                block_filter_id = _int_arg("block_filter_id")
                if issue_id is not None:
                    report_preview = load_issued_snapshot(issue_id, int(state["project"]["id"]), uid, session=db.session)
                    if report_preview is None:
                        abort(404)
                    resolved_pres = report_preview.get("presentation") or resolved_pres
                else:
                    report_preview = build_selective_report(
                        state,
                        report_type=report_type,
                        scope_type=scope_type,
                        scope_id=scope_id,
                        scope_value=scope_value,
                        block_filter_id=block_filter_id,
                        presentation=raw_presentation,
                    )
                    resolved_pres = report_preview["presentation"]
                email_token = _pboq_signer().dumps({
                    "uid": uid,
                    "pid": int(state["project"]["id"]),
                    "nonce": secrets.token_hex(12),
                    "report_type": report_preview["report_type"],
                    "presentation": report_preview["presentation"],
                    "scope_type": report_preview["scope_type"],
                    "scope_id": scope_id,
                    "scope_value": scope_value,
                    "block_filter_id": block_filter_id,
                    "issue_id": issue_id,
                    "quote_fingerprint": report_preview.get("quote_fingerprint"),
                })

        previous_level_items = []
        view_state = state
        view_component = selected_component
        if selected_component and active_tab == 'row_activity':
            category = component_catalogue_category(selected_component['name'], selected_component.get('component_category'))
            view_component = dict(selected_component, component_category=category)
            available = next((g['items'] for g in price_catalogue if g['category'] == category), [])
            if row_context and row_context.get('block_id') and row_context.get('level_id'):
                block=state['nodes_by_id'][row_context['block_id']]
                ordered=block['levels'];position=next((i for i,level in enumerate(ordered) if level['id']==row_context['level_id']),0)
                if position>0:
                    preceding=ordered[position-1]['id'];seen=set()
                    for component in state['components']:
                        if component.get('parent_id')!=preceding or component_catalogue_category(component['name'],component.get('component_category'))!=category:continue
                        for prior in state['activities_by_component'].get(component['id'],[]):
                            match=next((item for item in available if item['code']==prior['activity_code']),None) or next((item for item in available if item['name'].strip().casefold()==prior['activity_name'].strip().casefold()),None)
                            if match and match['source_key'] not in seen:previous_level_items.append(match);seen.add(match['source_key'])
            if not category:
                flash('This Component has no recognised Unified Price List mapping. Its saved Item is retained.', 'warning')
            elif not available:
                flash('No Item definitions are registered for this Component in the Unified Price List. Its saved Item is retained.', 'warning')
        if scoped_activity and active_tab == "activity_cost":
            cid = selected_component["id"]
            # Keep saved source-code labels even when an earlier source is no longer selectable.
            item_codes = {o["source_key"]: o.get("code", "") for o in price_list_options}
            linked_sources={c.get('price_list_source') for c in state['cost_items_by_component'].get(cid,[]) if c['activity_id']==activity_id}
            price_list_options = activity_price_options(price_list_options,scoped_activity["activity_code"],scoped_activity["category"],linked_sources=linked_sources)
            costs = [dict(c,item_code=item_codes.get(c.get("price_list_source"),"")) for c in state["cost_items_by_component"].get(cid, []) if c["activity_id"] == activity_id]
            summary = dict(selected_component["summary"], total_cost_display=activity_total_display.get(activity_id, "0.00"),
                           incomplete_count=sum(bool(c.get("is_incomplete")) for c in costs))
            view_component = dict(selected_component, summary=summary)
            view_state = dict(state, cost_items_by_component={cid: costs})
        edit_fields = ("geometry_elements","geometry_quantity_key","geometry_id","geometry_basis","id","description","activity_name","unit","item_code","quantity_mode","measurement_id","manual_quantity","computed_qty","effective_rate","rate_mode","combined_rate","material_rate","labour_rate","allowance_factor","sides_count","extra_length_m","extra_width_m","extra_height_m","price_list_source","material_spec")
        edit_items = [{key: str(c.get(key)) if isinstance(c.get(key),Decimal) else c.get(key) for key in edit_fields}
                      for c in (view_state.get("cost_items_by_component",{}).get(selected_component["id"],[]) if scoped_activity else [])]

        level_costing_return=None
        if request.args.get('level_costing_return')=='1':
            from .boq_level_costing import edit_context
            level_costing_return=edit_context(project_id,existing_state=state)
        from .boq_basic_costing import register_summary,PARTS
        basic_register_rows=register_summary(state) if state else []
        composite_costing=bool(state and active_tab in ('','boq_register') and request.args.get('composite')=='1')
        composite_master_url=None
        if composite_costing:
            master_bid=_int_arg('master_block_id')
            if request.args.get('master_block_id') not in (None,'') and master_bid is None:abort(404)
            master_block=next((block for block in state['blocks'] if block['id']==master_bid),None) if master_bid is not None else next(iter(state['blocks']),None)
            if master_bid is not None and master_block is None:abort(404)
            composite_master_url=url_for('mechanic_bp.project_boq_master_register',project_id=project_id,block_id=master_block['id'],parent_menu='dashboard') if master_block else url_for('mechanic_bp.mechanic_dashboard',shop_id=selected_shop_id)

        if composite_costing and request.args.get('costing_return')=='1':
            composite_master_url=url_for('mechanic_bp.project_boq_level_costing',project_id=project_id,shop_id=selected_shop_id,master_block_id=master_block['id'] if master_block else None)

        from .boq_strip_costing import context as strip_context
        strip_data=strip_context(db.session,project_id,uid,selected_component,scoped_activity,view_state.get('cost_items_by_component',{}).get(selected_component['id'],[]) if selected_component else []) if active_tab=='activity_cost' and scoped_activity else dict(strip_costing=None)
        return render_template(
            "program_mechanic/project_boq/hub.html",
            **strip_data,
            level_costing_return=level_costing_return,basic_register_rows=basic_register_rows,constituent_parts=PARTS,composite_costing=composite_costing,composite_master_url=composite_master_url,
            schema_ready=True,
            projects=project_register_rows,
            shop_projects=shop_projects,
            cumulative_state=state, register_rows=register_rows, register_scope_tree=register_scope_tree, row_context=row_context, previous_level_items=previous_level_items,
            row_components=row_components, row_parent_id=parent_id,
            historical_boq_quotes=historical_boq_quotes,
            include_archived=include_archived,
            state=view_state, scoped_activity=scoped_activity,
            price_catalogue=price_catalogue, activity_total_display=activity_total_display,
            component_catalogue_categories={c['id']: component_catalogue_category(c['name'],c.get('component_category')) for c in state['components']},
            active_tab=active_tab, costing_workspace=costing_workspace, setup_view=setup_view, measurement_node_id=measurement_node_id,
            **(foundation_capture_context(db.session,state,uid,row_context['block_id'],costing_measure_level) if costing_measure_level and costing_workspace=='measurement' else {}),
            **(superstructure_context(db.session,state,uid,costing_measure_level,selected_component) if costing_measure_level and costing_workspace=='superstructure' else {}),
            activity_register=activity_register,activity_measure_level=activity_measure_level,
            **(footprint_context(db.session,state['project']['id'],uid,state,activity_measure_level,request.args.get('geometry_id'),activity_id=activity_id) if activity_register and activity_measure_level else {}),
            **(foundation_capture_context(db.session,state,uid,_int_arg('block_id'),measurement_node_id) if active_tab=='foundation_measurements' or setup_view=='measurements' else {}),
            **(superstructure_context(db.session,state,uid,measurement_node_id) if setup_view=='structure' else {}),
            **(level_setup_context(db.session,state['project']['id'],uid,state['blocks']) if state and active_tab=='project_setup' else {}),
            active_sub=active_sub,
            selected_component=view_component,
            suggested_activities=suggested_activities,
            full_catalogue=full_catalogue,
            price_list_options=price_list_options,
            edit_items=edit_items,
            geometry_default_type="foundations" if measurement_node_id and state["nodes_by_id"][measurement_node_id].get("component_category")=="foundation" else None,
            **(geometry_context(db.session,state["project"]["id"],uid,selected_component["id"] if selected_component else None,workspace_node_id=measurement_node_id) if state else {}),
            **(footprint_context(db.session,state['project']['id'],uid,state,measurement_node_id,request.args.get('geometry_id')) if active_tab=='footprint' else {}),
            unit_identifiers=UNIT_IDS,
            saved_specifications=[s for s in load_shop_boq_specifications(uid, selected_shop_id, session=db.session) if s["activity_code"] == scoped_activity["activity_code"] and s["category"] == scoped_activity["category"]] if scoped_activity else [],
            report_preview=report_preview,
            email_token=email_token,
            selected_report_type=selected_report_type,
            selected_presentation=resolved_pres,
            selected_scope_type=request.args.get("scope_type") or "project",
            selected_scope_id=_int_arg("scope_id"),
            selected_scope_value=(request.args.get("scope_value") or "").strip(),
            selected_block_filter_id=_int_arg("block_filter_id"),
            selected_issue_id=_int_arg("issue_id"),
            shops=shops,
            selected_shop=selected_shop,
            businesses=businesses,
            standard_boq_url=standard_boq_url,
            selected_shop_id=selected_shop_id,
            component_categories=sorted(COMPONENT_CATEGORIES,key=lambda entry:entry[1].casefold()),
            units=sorted(set(PROJECT_BOQ_UNITS)|set(UNIT_IDS),key=str.casefold),
            quantity_modes=QUANTITY_MODE_CHOICES,
            report_types=REPORT_TYPES,
            scope_types=SCOPE_TYPES,
            presentation_modes=PRESENTATION_MODES,
        )

    # ------------------------------------------------------------------
    # Project Details: Create / Update Project & Hierarchy Nodes
    # ------------------------------------------------------------------
    @bp.route("/mechanic/project-boq/projects/create", methods=["POST"], endpoint="project_boq_create")
    @login_required
    def project_boq_create():
        if not project_boq_schema_ready(db.session):
            abort(503, description="Project BOQ schema migration has not been applied yet.")
        uid = int(current_user.id)
        name = (request.form.get("name") or "").strip()
        if not name:
            flash("Enter a project name.", "error")
            return redirect(url_for("mechanic_bp.project_boq_hub", tab="project_details"))

        shop_id = _int_arg("shop_id")
        business_id = _int_arg("business_id")
        debtor_id = _int_arg("debtor_id")

        # Validate strict ownership for linked shop, business, and debtor
        if shop_id is not None:
            has_biz = business_identity_schema_ready(db.session)
            sel = "id, business_id" if has_biz else "id, NULL::int AS business_id"
            srow = db.session.execute(
                text(f"SELECT {sel} FROM mech_shops WHERE id = :sid AND user_id = :uid LIMIT 1"),
                {"sid": shop_id, "uid": uid},
            ).mappings().first()
            if not srow:
                abort(404)
            if business_id is None and srow.get("business_id") is not None:
                business_id = int(srow["business_id"])

        if business_id is not None:
            if not business_identity_schema_ready(db.session):
                business_id = None
            else:
                brow = db.session.execute(
                    text("SELECT id FROM protrade_business WHERE id = :bid AND user_id = :uid LIMIT 1"),
                    {"bid": business_id, "uid": uid},
                ).scalar()
                if not brow:
                    abort(404)

        if debtor_id is not None:
            drow = db.session.execute(
                text("SELECT id FROM debtor WHERE id = :did AND user_id = :uid LIMIT 1"),
                {"did": debtor_id, "uid": uid},
            ).scalar()
            if not drow:
                abort(404)

        cur_info = resolve_pt_local_currency(
            user_id=uid,
            explicit_currency=(request.form.get("currency_code") or "").strip().upper() or None,
            prefer_enrollment=True,
            session=db.session,
        )
        currency_code = cur_info.get("currency_code") or "ZAR"

        pid = int(
            db.session.execute(
                text("""
                    INSERT INTO protrade_project_boq (
                        user_id, business_id, shop_id, debtor_id,
                        name, project_code, location, description, currency_code
                    )
                    VALUES (:uid, :bid, :sid, :did, :name, :code, :loc, :desc, :cur)
                    RETURNING id
                """),
                {
                    "uid": uid,
                    "bid": business_id,
                    "sid": shop_id,
                    "did": debtor_id,
                    "name": name[:160],
                    "code": (request.form.get("project_code") or "").strip()[:60] or None,
                    "loc": (request.form.get("location") or "").strip()[:255] or None,
                    "desc": (request.form.get("description") or "").strip() or None,
                    "cur": currency_code[:10],
                },
            ).scalar_one()
        )
        db.session.commit()
        flash(f"Project '{name}' created.", "success")
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=pid, shop_id=shop_id))

    @bp.route("/mechanic/project-boq/<int:project_id>/update", methods=["POST"], endpoint="project_boq_update")
    @login_required
    def project_boq_update(project_id: int):
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)

        action = (request.form.get("action") or "update").strip()
        if action in ("archive", "unarchive"):
            db.session.execute(
                text("""
                    UPDATE protrade_project_boq
                       SET is_archived = :arch, updated_at = CURRENT_TIMESTAMP
                     WHERE id = :pid AND user_id = :uid
                """),
                {"arch": action == "archive", "pid": project_id, "uid": uid},
            )
            db.session.commit()
            flash("Project BOQ archived." if action == "archive" else "Project BOQ restored.", "success")
            return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="project_info", show_archived="1" if action == "archive" else None))

        name = (request.form.get("name") or "").strip()
        if not name:
            flash("Project name cannot be empty.", "error")
            return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="project_info"))

        db.session.execute(
            text("""
                UPDATE protrade_project_boq
                   SET name = :name,
                       project_code = COALESCE(NULLIF(project_code, ''), 'BOQ-' || lpad(id::text, GREATEST(6, length(id::text)), '0')),
                       location = :loc,
                       updated_at = CURRENT_TIMESTAMP
                 WHERE id = :pid AND user_id = :uid
            """),
            {
                "name": name[:160],
                "loc": (request.form.get("location") or "").strip()[:255] or None,
                "pid": project_id,
                "uid": uid,
            },
        )
        db.session.commit()
        flash("Project information updated.", "success")
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="project_info"))

    @bp.route("/mechanic/project-boq/<int:project_id>/nodes/add", methods=["POST"], endpoint="project_boq_node_add")
    @login_required
    def project_boq_node_add(project_id: int):
        uid = int(current_user.id)
        db.session.execute(text("SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE"),dict(pid=project_id,uid=uid))
        if not _owned_project(project_id, uid):
            abort(404)
        node_type = (request.form.get("node_type") or "").strip().lower()
        if node_type in ('block','level'):abort(409,description='Create Blocks and Levels through the Block Register in Project Setup.')
        name = (request.form.get("name") or "").strip()
        component_category = (request.form.get("component_category") or "").strip().lower() or None
        if node_type == "component" and "component_choice" in request.form:
            choice = (request.form.get("component_choice") or "").strip()
            if choice == "custom":
                name = (request.form.get("custom_name") or "").strip()
                component_category = None  # Preserve existing name-based activity inference.
            elif choice in dict(COMPONENT_CATEGORIES):
                name = dict(COMPONENT_CATEGORIES)[choice]
                component_category = choice
            else:
                abort(400, description="Select a valid Component Name.")
        if node_type not in ("block", "level", "component") or not name:
            flash("Enter a valid element type and name.", "error")
            return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="structure", sub=f"add_{node_type}" if node_type in ("block", "level", "component") else "add_block"))

        parent_id = _int_arg("parent_id")
        if parent_id is not None:
            prow = db.session.execute(
                text("SELECT id, node_type,parent_id FROM protrade_project_node WHERE id = :nid AND project_id = :pid AND user_id = :uid"),
                {"nid": parent_id, "pid": project_id, "uid": uid},
            ).mappings().first()
            if not prow:
                abort(404)
            if prow['node_type']=='level':
                from .boq_level_heights import guard_active_level
                guard_active_level(db.session,project_id,uid,prow['id'])
            # Validate clean tree placement while allowing flexible flat/direct structures
            if node_type == "block":
                parent_id = None
            elif node_type == "level" and prow["node_type"] != "block":
                flash("Levels must be placed under a Block.", "error")
                return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="structure", sub="add_level"))
            elif node_type == "component" and prow["node_type"] not in ("block", "level"):
                flash("Components may be placed directly under the project, a Block, or a Level.", "error")
                return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="structure", sub="add_component"))

        if node_type == "level" and parent_id is None:
            abort(400, description="Select a Block for this Level.")

        if node_type=='component':
            if parent_id is None or prow['node_type']!='level':abort(409,description='Select a Level established in Project Setup before adding a Component. Existing legacy components are retained.')
            duplicate=db.session.execute(text("SELECT id FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND node_type='component' AND COALESCE(parent_id,0)=:parent AND lower(regexp_replace(trim(name),'[[:space:]]+',' ','g'))=lower(:name)"),dict(pid=project_id,uid=uid,parent=parent_id or 0,name=' '.join(name.split()))).scalar()
            if duplicate:abort(409,description='This Component already exists here. Select its Items in the Register.')
        max_sort = int(
            db.session.execute(
                text("SELECT COALESCE(MAX(sort_order), 0) FROM protrade_project_node WHERE project_id = :pid"),
                {"pid": project_id},
            ).scalar()
            or 0
        )
        cat = component_category
        nid = int(
            db.session.execute(
                text("""
                    INSERT INTO protrade_project_node (
                        project_id, user_id, parent_id, node_type, name,
                        shape_reference, component_category, sort_order, notes
                    )
                    VALUES (:pid, :uid, :par, :nt, :name, :shape, :cat, :ord, :notes)
                    RETURNING id
                """),
                {
                    "pid": project_id,
                    "uid": uid,
                    "par": parent_id,
                    "nt": node_type,
                    "name": name[:160],
                    "shape": (request.form.get("shape_reference") or "").strip()[:120] or None,
                    "cat": cat[:60] if cat else None,
                    "ord": max_sort + 10,
                    "notes": (request.form.get("notes") or "").strip() or None,
                },
            ).scalar_one()
        )
        db.session.commit()
        flash(f"{node_type.title()} '{name}' added.", "success")
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="boq_register",component_id=nid))

    @bp.route("/mechanic/project-boq/<int:project_id>/nodes/<int:node_id>/update", methods=["POST"], endpoint="project_boq_node_update")
    @login_required
    def project_boq_node_update(project_id: int, node_id: int):
        uid = int(current_user.id)
        db.session.execute(text("SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE"),dict(pid=project_id,uid=uid))
        if not _owned_project(project_id, uid):
            abort(404)
        structural_kind=db.session.execute(text('SELECT node_type FROM protrade_project_node WHERE id=:nid AND project_id=:pid AND user_id=:uid'),dict(nid=node_id,pid=project_id,uid=uid)).scalar()
        if structural_kind in ('block','level'):abort(409,description='Edit Blocks and Levels through Project Setup.')
        workspace_tab=request.form.get('workspace_tab')
        if workspace_tab:
            kind=db.session.execute(text('SELECT node_type FROM protrade_project_node WHERE id=:nid AND project_id=:pid AND user_id=:uid'),dict(nid=node_id,pid=project_id,uid=uid)).scalar()
            if kind is None:abort(404)
            if workspace_tab not in ('geometry','footprint') or (workspace_tab=='footprint')!=(kind=='level'):abort(400)
        name = (request.form.get("name") or "").strip()
        if "component_choice" in request.form:
            kind = db.session.execute(text("SELECT node_type FROM protrade_project_node WHERE id=:nid AND project_id=:pid AND user_id=:uid"),
                                      {"nid": node_id, "pid": project_id, "uid": uid}).scalar()
            if kind != "component":
                abort(404)
            choice = (request.form.get("component_choice") or "").strip()
            if choice == "custom":
                name = (request.form.get("custom_name") or "").strip()
            elif choice in dict(COMPONENT_CATEGORIES):
                name = dict(COMPONENT_CATEGORIES)[choice]
            else:
                abort(400, description="Select a valid Component Name.")
        if not name:
            flash("Name cannot be empty.", "error")
            return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="boq_register"))
        proposed_category=request.form.get('component_choice') or request.form.get('component_category')
        if proposed_category and proposed_category!='foundation':guard_node_change(db.session,project_id,uid,node_id)
        updated = db.session.execute(
            text("""
                UPDATE protrade_project_node
                   SET name = :name,
                       shape_reference = CASE WHEN :update_shape THEN :shape ELSE shape_reference END,
                       component_category = COALESCE(:cat, component_category),
                       updated_at = CURRENT_TIMESTAMP
                 WHERE id = :nid AND project_id = :pid AND user_id = :uid
            """),
            {
                "name": name[:160],
                "update_shape": "shape_reference" in request.form,
                "shape": (request.form.get("shape_reference") or "").strip()[:120] or None,
                "cat": (request.form.get("component_choice") if request.form.get("component_choice") in dict(COMPONENT_CATEGORIES)
                        else (request.form.get("component_category") or "").strip()[:60] or None),
                "nid": node_id,
                "pid": project_id,
                "uid": uid,
            },
        ).rowcount
        if not updated:
            abort(404)
        db.session.commit()
        flash(f"Updated '{name}'.", "success")
        if workspace_tab:
            return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,tab=workspace_tab,measurement_node_id=node_id))
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="boq_register"))

    @bp.route("/mechanic/project-boq/<int:project_id>/nodes/<int:node_id>/delete", methods=["POST"], endpoint="project_boq_node_delete")
    @login_required
    def project_boq_node_delete(project_id: int, node_id: int):
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)
        guard_node_change(db.session,project_id,uid,node_id,removing=True)
        guard_level_removal(db.session,project_id,uid,node_id)
        structural_kind=db.session.execute(text('SELECT node_type FROM protrade_project_node WHERE id=:nid AND project_id=:pid AND user_id=:uid'),dict(nid=node_id,pid=project_id,uid=uid)).scalar()
        if structural_kind in ('block','level'):abort(409,description='Manage the building structure through Project Setup.')
        from .boq_geometry import schema_ready as shared_geometry_ready
        if shared_geometry_ready(db.session):
            parent=db.session.execute(text('SELECT parent_id FROM protrade_project_node WHERE id=:nid AND project_id=:pid AND user_id=:uid'),dict(nid=node_id,pid=project_id,uid=uid)).scalar()
            if parent:
                collision=db.session.execute(text('SELECT g.id FROM protrade_boq_geometry g JOIN protrade_boq_geometry kept ON kept.project_id=g.project_id AND kept.user_id=g.user_id AND kept.structural_id=g.structural_id AND kept.node_id=:parent WHERE g.node_id=:nid AND g.project_id=:pid AND g.user_id=:uid LIMIT 1'),dict(parent=parent,nid=node_id,pid=project_id,uid=uid)).scalar()
                if collision:abort(400,description='Shared measurements have overlapping identities at the parent Level. Review their association before removing this Component.')
                db.session.execute(text('UPDATE protrade_boq_geometry SET node_id=:parent,revision=revision+1,updated_at=CURRENT_TIMESTAMP WHERE node_id=:nid AND project_id=:pid AND user_id=:uid'),dict(parent=parent,nid=node_id,pid=project_id,uid=uid))
            elif db.session.execute(text('SELECT id FROM protrade_boq_geometry WHERE node_id=:nid AND project_id=:pid AND user_id=:uid LIMIT 1'),dict(nid=node_id,pid=project_id,uid=uid)).scalar():abort(400,description='This legacy Component has shared measurements without a parent Level. Its measurement association needs review before removal.')
        deleted = db.session.execute(
            text("DELETE FROM protrade_project_node WHERE id = :nid AND project_id = :pid AND user_id = :uid"),
            {"nid": node_id, "pid": project_id, "uid": uid},
        ).rowcount
        if not deleted:
            abort(404)
        db.session.commit()
        flash("Hierarchy element removed.", "success")
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="boq_register"))

    # ------------------------------------------------------------------
    # Measurements Spreadsheet Save & Delete
    # ------------------------------------------------------------------
    @bp.route("/mechanic/project-boq/<int:project_id>/measurements/save", methods=["POST"], endpoint="project_boq_measurements_save")
    @login_required
    def project_boq_measurements_save(project_id: int):
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)
        component_id = _int_arg("component_id")
        scope_id = _int_arg("activity_id")
        _activity_scope(project_id, component_id, scope_id)
        if component_id is None:
            flash("Select a component first.", "error")
            return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="measurements"))
        comp = db.session.execute(
            text("SELECT id FROM protrade_project_node WHERE id = :cid AND project_id = :pid AND user_id = :uid AND node_type = 'component'"),
            {"cid": component_id, "pid": project_id, "uid": uid},
        ).scalar()
        if not comp:
            abort(404)

        row_ids = request.form.getlist("row_id[]")
        refs = request.form.getlist("reference[]")
        descs = request.form.getlist("description[]")
        qtys = request.form.getlist("quantity[]")
        lengths = request.form.getlist("length_m[]")
        widths = request.form.getlist("width_m[]")
        heights = request.form.getlist("height_depth_m[]")
        d_lins = request.form.getlist("direct_linear_m[]")
        d_areas = request.form.getlist("direct_area_m2[]")
        d_vols = request.form.getlist("direct_volume_m3[]")

        saved_count = 0
        for idx, ref_raw in enumerate(refs):
            ref = (ref_raw or "").strip()
            rid_raw = row_ids[idx].strip() if idx < len(row_ids) else ""
            if not ref and not rid_raw:
                continue
            if not ref:
                flash("Every measurement row requires a Reference or description.", "error")
                db.session.rollback()
                return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="measurements", component_id=component_id, activity_id=scope_id))

            qty_raw = qtys[idx] if idx < len(qtys) else "1"
            qty_val = parse_decimal(qty_raw, allow_zero=False) if (qty_raw or "").strip() else ONE
            if qty_val is None:
                flash(f"Row '{ref}': Quantity must be a positive number.", "error")
                db.session.rollback()
                return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="measurements", component_id=component_id, activity_id=scope_id))

            params = {
                "pid": project_id,
                "cid": component_id,
                "uid": uid,
                "ref": ref[:160],
                "desc": (descs[idx].strip()[:255] if idx < len(descs) and descs[idx].strip() else None),
                "qty": qty_val,
                "len": parse_decimal(lengths[idx] if idx < len(lengths) else None),
                "wid": parse_decimal(widths[idx] if idx < len(widths) else None),
                "hgt": parse_decimal(heights[idx] if idx < len(heights) else None),
                "dlin": parse_decimal(d_lins[idx] if idx < len(d_lins) else None),
                "darea": parse_decimal(d_areas[idx] if idx < len(d_areas) else None),
                "dvol": parse_decimal(d_vols[idx] if idx < len(d_vols) else None),
                "ord": (idx + 1) * 10,
            }

            if rid_raw:
                try:
                    rid = int(rid_raw)
                except ValueError:
                    abort(400)
                params["rid"] = rid
                db.session.execute(
                    text("""
                        UPDATE protrade_project_measurement
                           SET reference = :ref,
                               description = :desc,
                               quantity = :qty,
                               length_m = :len,
                               width_m = :wid,
                               height_depth_m = :hgt,
                               direct_linear_m = :dlin,
                               direct_area_m2 = :darea,
                               direct_volume_m3 = :dvol,
                               sort_order = :ord,
                               updated_at = CURRENT_TIMESTAMP
                         WHERE id = :rid AND project_id = :pid AND component_id = :cid AND user_id = :uid
                    """),
                    params,
                )
            else:
                db.session.execute(
                    text("""
                        INSERT INTO protrade_project_measurement (
                            project_id, component_id, user_id, reference, description,
                            quantity, length_m, width_m, height_depth_m,
                            direct_linear_m, direct_area_m2, direct_volume_m3, sort_order
                        )
                        VALUES (
                            :pid, :cid, :uid, :ref, :desc,
                            :qty, :len, :wid, :hgt, :dlin, :darea, :dvol, :ord
                        )
                    """),
                    params,
                )
            saved_count += 1

        db.session.execute(
            text("UPDATE protrade_project_boq SET updated_at = CURRENT_TIMESTAMP WHERE id = :pid AND user_id = :uid"),
            {"pid": project_id, "uid": uid},
        )
        db.session.commit()
        flash(f"Saved {saved_count} measurement row(s). All linked costing schedules and summaries updated automatically.", "success")
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="measurements", component_id=component_id, activity_id=scope_id))

    @bp.route("/mechanic/project-boq/<int:project_id>/measurements/<int:measurement_id>/delete", methods=["POST"], endpoint="project_boq_measurement_delete")
    @login_required
    def project_boq_measurement_delete(project_id: int, measurement_id: int):
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)
        mrow = db.session.execute(
            text("SELECT id, component_id, reference FROM protrade_project_measurement WHERE id = :mid AND project_id = :pid AND user_id = :uid"),
            {"mid": measurement_id, "pid": project_id, "uid": uid},
        ).mappings().first()
        if not mrow:
            abort(404)
        cid = int(mrow["component_id"])
        scope_id = _int_arg("activity_id")
        _activity_scope(project_id, cid, scope_id)

        dep_count = int(
            db.session.execute(
                text("""
                    SELECT COUNT(*) FROM protrade_project_cost_item
                     WHERE project_id = :pid AND component_id = :cid AND user_id = :uid
                       AND (measurement_id = :mid OR (measurement_id IS NULL AND quantity_mode <> 'manual'))
                """),
                {"pid": project_id, "cid": cid, "uid": uid, "mid": measurement_id},
            ).scalar()
            or 0
        )
        if dep_count > 0 and request.form.get("confirm_delete") != "yes":
            flash(
                f"Warning: Measurement '{mrow['reference']}' is linked to {dep_count} costing item(s). "
                f"Confirm deletion to remove this row and recalculate dependent totals.",
                "warning",
            )
            return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="measurements", component_id=cid, activity_id=scope_id))

        db.session.execute(
            text("DELETE FROM protrade_project_measurement WHERE id = :mid AND project_id = :pid AND user_id = :uid"),
            {"mid": measurement_id, "pid": project_id, "uid": uid},
        )
        db.session.commit()
        flash(f"Measurement '{mrow['reference']}' deleted.", "success")
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="measurements", component_id=cid, activity_id=scope_id))

    # ------------------------------------------------------------------
    # Activities Selection & Custom Activities
    # ------------------------------------------------------------------
    @bp.route("/mechanic/project-boq/<int:project_id>/activities/add", methods=["POST"], endpoint="project_boq_activities_add")
    @login_required
    def project_boq_activities_add(project_id: int):
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)
        component_id = _int_arg("component_id")
        selection_flow=request.form.get('selection_flow')=='1'
        if selection_flow:
            project=_owned_project(project_id,uid)
            db.session.execute(text('SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE'),dict(sid=project['shop_id'],uid=uid)).one()
            db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid)).one()
            try: lid=int(request.form.get('level_id',''));bid=int(request.form.get('block_id',''))
            except ValueError:abort(400,description='Select Block and Level.')
            level=db.session.execute(text("SELECT l.id FROM protrade_project_node l JOIN protrade_project_node b ON b.id=l.parent_id AND b.project_id=l.project_id AND b.user_id=l.user_id WHERE l.id=:lid AND b.id=:bid AND l.project_id=:pid AND l.user_id=:uid AND l.node_type='level' AND b.node_type='block'"),dict(lid=lid,bid=bid,pid=project_id,uid=uid)).scalar()
            if not level:abort(404)
            from .boq_level_heights import guard_active_level
            guard_active_level(db.session,project_id,uid,lid)
            category=request.form.get('price_category','')
            choices=load_shop_activity_catalogue(uid,project['shop_id'],session=db.session,complete_components=True)
            group=next((g for g in choices if g['category']==category),None)
            if not group or not any(i['source_key']==request.form.get('activity_code[]') for i in group['items']):abort(400,description='Select an applicable Item.')
            raw=request.form.get('selected_component','')
            components=db.session.execute(text("SELECT id,name,component_category FROM protrade_project_node WHERE project_id=:pid AND user_id=:uid AND parent_id=:lid AND node_type='component' ORDER BY id"),dict(pid=project_id,uid=uid,lid=lid)).mappings().all()
            if raw.isdigit():
                comp=next((c for c in components if c['id']==int(raw)),None)
                if not comp or component_catalogue_category(comp['name'],comp['component_category'])!=category:abort(400)
                component_id=comp['id']
            elif raw=='category:'+category:
                matches=[c for c in components if component_catalogue_category(c['name'],c['component_category'])==category]
                component_id=matches[0]['id'] if matches else db.session.execute(text("INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,component_category,sort_order) VALUES(:pid,:uid,:lid,'component',:name,:cat,10) RETURNING id"),dict(pid=project_id,uid=uid,lid=lid,name=group['label'],cat=category)).scalar_one()
            else:abort(400,description='Select a Component.')
        if component_id is None:
            flash("Select a component first.", "error")
            return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="activities"))
        comp = db.session.execute(
            text("SELECT id FROM protrade_project_node WHERE id = :cid AND project_id = :pid AND user_id = :uid AND node_type = 'component'"),
            {"cid": component_id, "pid": project_id, "uid": uid},
        ).scalar()
        if not comp:
            abort(404)

        project = _owned_project(project_id, uid)
        shop_id = project.get("shop_id")
        groups = load_shop_activity_catalogue(uid, shop_id, session=db.session, complete_components=request.form.get('component_modal') == '1') if shop_id else []
        category = (request.form.get("price_category") or "").strip()
        code = (request.form.get("activity_code[]") or "").strip()
        modal = request.form.get('component_modal') == '1'
        saved_id = request.form.get('activity_id', '') if modal else ''
        if saved_id and not saved_id.isdigit():abort(400)
        if modal:
            owned_component=db.session.execute(text('SELECT name,component_category FROM protrade_project_node WHERE id=:cid AND project_id=:pid AND user_id=:uid'),dict(cid=component_id,pid=project_id,uid=uid)).mappings().one()
            owned_category=component_catalogue_category(owned_component['name'],owned_component['component_category'])
            if category != (owned_category or ''):abort(400)
            if saved_id:
                _activity_scope(project_id,component_id,int(saved_id))
                if code=='__saved__':
                    from .boq_working_state import select_item
                    db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid))
                    select_item(db.session,project_id,uid,int(saved_id));db.session.commit()
                    return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=shop_id,tab='activity_cost' if selection_flow else 'boq_register',component_id=component_id,activity_id=int(saved_id) if saved_id else None))
        choices = [item for group in groups if group["category"] == category for item in group["items"] if item.get("source_key") == code or item["code"] == code]
        if len(choices) != 1:
            abort(400, description="Select an Item from this shop's Unified Price List. Add custom definitions through Price List.")
        item = dict(choices[0],category=category)
        unit = "" if modal else (request.form.get("activity_unit") or item.get("unit", "")).strip()
        if modal: item["unit"] = ""
        allowed_units = {u for group in groups for u in group["units"]}
        if not modal and unit not in allowed_units:
            abort(400, description="Select a valid unit.")
        if shop_id:
            if not db.session.execute(text('SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE'),dict(sid=shop_id,uid=uid)).scalar():abort(404)
        # Lock the owned component to serialise duplicate adds across tabs.
        locked = db.session.execute(text("SELECT id FROM protrade_project_node WHERE id=:cid AND project_id=:pid AND user_id=:uid FOR UPDATE"),dict(cid=component_id,pid=project_id,uid=uid)).scalar()
        if locked is None:
            abort(404)
        try:
            item = materialise_component_activity(db.session,uid,shop_id,project_id,component_id,item)
        except ValueError as exc:abort(400,description=str(exc))
        code=item['code']
        existing = db.session.execute(text("SELECT activity_code, category,id FROM protrade_project_activity WHERE project_id=:pid AND component_id=:cid AND user_id=:uid"),dict(pid=project_id,cid=component_id,uid=uid)).all()
        from .boq_working_state import inactive_items,select_item
        inactive=inactive_items(db.session,project_id,uid)
        if any(r[0] == DIRECT_COMPONENT_LUMPSUM_CODE and r[2] not in inactive for r in existing):
            abort(409, description="Remove the component lump sum before adding activities to prevent double-counting.")
        if saved_id:
            if not db.session.execute(text('SELECT id FROM protrade_project_activity WHERE id=:aid AND project_id=:pid AND component_id=:cid AND user_id=:uid FOR UPDATE'),dict(aid=int(saved_id),pid=project_id,cid=component_id,uid=uid)).scalar():abort(404)
            duplicate=db.session.execute(text('SELECT id FROM protrade_project_activity WHERE project_id=:pid AND component_id=:cid AND user_id=:uid AND activity_code=:code AND id<>:aid'),dict(pid=project_id,cid=component_id,uid=uid,code=code,aid=int(saved_id))).scalar()
            if duplicate:abort(409,description='This Item is already registered for the component.')
            # Keep the activity ID, saved unit, measurements and every costing/source association.
            db.session.execute(text('UPDATE protrade_project_activity SET activity_code=:code,activity_name=:name,category=:cat WHERE id=:aid AND project_id=:pid AND component_id=:cid AND user_id=:uid'),dict(code=code,name=item['name'],cat=category,aid=int(saved_id),pid=project_id,cid=component_id,uid=uid))
            select_item(db.session,project_id,uid,int(saved_id))
            guard_direct_changes(db.session,project_id,uid,component_id)
            db.session.commit()
            flash('Item updated. Existing measurements and costing retained.','success')
            return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=shop_id,tab='activity_cost' if selection_flow else 'boq_register',component_id=component_id,activity_id=int(saved_id) if saved_id else None))
        if any(r[0] == code for r in existing):
            match=next(r for r in existing if r[0]==code)
            if match[2] in inactive:
                select_item(db.session,project_id,uid,match[2]);db.session.commit()
                return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=shop_id,tab='activity_cost' if selection_flow else 'boq_register',component_id=component_id,activity_id=match[2]))
            flash("This Item code is already registered for the component.", "info")
            return redirect(url_for("mechanic_bp.project_boq_hub",project_id=project_id,shop_id=shop_id,tab="activity_cost" if selection_flow else "boq_register",component_id=component_id,activity_id=match[2]))
        order = int(db.session.execute(text("SELECT COALESCE(MAX(sort_order),0) FROM protrade_project_activity WHERE project_id=:pid AND component_id=:cid"),dict(pid=project_id,cid=component_id)).scalar() or 0) + 10
        aid = int(db.session.execute(text("""
            INSERT INTO protrade_project_activity (project_id,component_id,user_id,activity_code,activity_name,category,unit,is_custom,sort_order)
            VALUES (:pid,:cid,:uid,:code,:name,:cat,:unit,FALSE,:ord) RETURNING id
        """),dict(pid=project_id,cid=component_id,uid=uid,code=code,name=item["name"],cat=category,unit=unit,ord=order)).scalar_one())
        if unit:
            mode = "manual"  # New activities start with direct capture; saved linked modes remain unchanged.
            db.session.execute(text("""
                INSERT INTO protrade_project_cost_item
                    (project_id,component_id,activity_id,user_id,unit,quantity_mode,manual_quantity,rate_mode,combined_rate,material_rate,labour_rate,price_list_source)
                VALUES (:pid,:cid,:aid,:uid,:unit,:mode,:mq,:rmode,:cr,:mr,:lr,:source)
            """),dict(pid=project_id,cid=component_id,aid=aid,uid=uid,unit=unit,mode=mode,mq=1 if unit.lower() == "sum" else None,rmode=item["rate_mode"],
                       cr=item["combined_rate"],mr=item["material_rate"],lr=item["labour_rate"],source=item["source_key"]))
        guard_direct_changes(db.session,project_id,uid,component_id)
        db.session.commit()
        flash("Item added to BOQ Register.", "success")
        return redirect(url_for("mechanic_bp.project_boq_hub",project_id=project_id,shop_id=shop_id,tab="activity_cost" if selection_flow else "boq_register",component_id=component_id,activity_id=aid))

    @bp.route("/mechanic/project-boq/<int:project_id>/activities/<int:activity_id>/delete", methods=["POST"], endpoint="project_boq_activity_delete")
    @login_required
    def project_boq_activity_delete(project_id: int, activity_id: int):
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)
        row = db.session.execute(
            text("SELECT id, component_id FROM protrade_project_activity WHERE id = :aid AND project_id = :pid AND user_id = :uid"),
            {"aid": activity_id, "pid": project_id, "uid": uid},
        ).mappings().first()
        if not row:
            abort(404)
        cid = int(row["component_id"])
        db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid))
        db.session.execute(text('DELETE FROM protrade_project_cost_item WHERE activity_id=:aid AND project_id=:pid AND component_id=:cid AND user_id=:uid'),dict(aid=activity_id,pid=project_id,cid=cid,uid=uid))
        from .boq_working_state import retire_item
        if not retire_item(db.session,project_id,uid,activity_id):
            db.session.execute(text('DELETE FROM protrade_project_activity WHERE id=:aid AND project_id=:pid AND user_id=:uid'),dict(aid=activity_id,pid=project_id,uid=uid))
        db.session.commit()
        flash("Item removed from costing schedule.", "success")
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="boq_register", component_id=cid))

    # ------------------------------------------------------------------
    # Costing Spreadsheet Save & Delete
    # ------------------------------------------------------------------
    @bp.route("/mechanic/project-boq/<int:project_id>/costing/save", methods=["POST"], endpoint="project_boq_costing_save")
    @login_required
    def project_boq_costing_save(project_id: int):
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)
        component_id = _int_arg("component_id")
        scope_id = _int_arg("activity_id")
        _activity_scope(project_id, component_id, scope_id)
        if component_id is None:
            abort(400)

        if scope_id is not None:
            project = _owned_project(project_id,uid)
            db.session.execute(text("SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE"),dict(sid=project.get("shop_id"),uid=uid))
        level_return=None
        if request.form.get('level_costing_return')=='1':
            from .boq_level_costing import edit_context
            level_return=edit_context(project_id)
        if request.form.get('quantity_only') == '1':
            abort(409,description='This quantity page has been removed. Reopen the BOQ Register.')
        valid_meas_ids = {
            int(r[0])
            for r in db.session.execute(
                text("SELECT id FROM protrade_project_measurement WHERE project_id = :pid AND component_id = :cid AND user_id = :uid"),
                {"pid": project_id, "cid": component_id, "uid": uid},
            ).all()
        }

        item_ids = request.form.getlist("cost_item_id[]")
        editing_id = request.form.get("editing_item_id")
        fixed_code = None
        if editing_id:
            if scope_id is None or item_ids != [editing_id] or not editing_id.isdigit():
                abort(400,description="Select exactly one owned costing item to edit.")
            existing = db.session.execute(text("SELECT price_list_source FROM protrade_project_cost_item WHERE id=:iid AND project_id=:pid AND component_id=:cid AND activity_id=:aid AND user_id=:uid FOR UPDATE"),dict(iid=int(editing_id),pid=project_id,cid=component_id,aid=scope_id,uid=uid)).mappings().first()
            if existing is None:
                abort(404)
            original_source = existing["price_list_source"] or ""
            if original_source.startswith("boq:") and original_source[4:].isdigit():
                fixed_code = db.session.execute(text("SELECT code FROM protrade_boq_items WHERE id=:sid AND user_id=:uid AND shop_id=:shop"),dict(sid=int(original_source[4:]),uid=uid,shop=project.get("shop_id"))).scalar()

        for raw_id in item_ids:
            try:
                iid = int(raw_id)
            except ValueError:
                continue
            prefix = f"item_{iid}_"
            qmode = (request.form.get(prefix + "quantity_mode") or "manual").strip()
            if qmode not in dict(QUANTITY_MODE_CHOICES):
                qmode = "manual"
            rmode = (request.form.get(prefix + "rate_mode") or "combined").strip()
            if rmode not in ("combined", "split"):
                rmode = "combined"

            raw_mid = (request.form.get(prefix + "measurement_id") or "").strip()
            meas_id = int(raw_mid) if raw_mid.isdigit() and int(raw_mid) in valid_meas_ids else None

            unit = (request.form.get(prefix + "unit") or "m³").strip()[:32]
            desc = (request.form.get(prefix + "description") or "").strip()[:255] or None
            mat_spec = (request.form.get(prefix + "material_spec") or "").strip()[:160] or None
            pl_src = (request.form.get(prefix + "price_list_source") or "").strip()[:80] or None

            if editing_id:
                if request.form.get(prefix + "quantity_mode") not in dict(QUANTITY_MODE_CHOICES) or request.form.get(prefix + "rate_mode") not in ("combined","split"):
                    abort(400,description="Select valid calculation and rate options.")
                for name in ("manual_quantity","combined_rate","material_rate","labour_rate","allowance_factor","sides_count","extra_length_m","extra_width_m","extra_height_m"):
                    raw_value = request.form.get(prefix + name)
                    if raw_value and parse_decimal(raw_value) is None:
                        abort(400,description="Enter valid non-negative numeric values.")
                effective = parse_decimal(request.form.get(prefix + "combined_rate")) if rmode == "combined" else (
                    (parse_decimal(request.form.get(prefix + "material_rate")) or Decimal("0")) + (parse_decimal(request.form.get(prefix + "labour_rate")) or Decimal("0"))
                    if request.form.get(prefix + "material_rate") or request.form.get(prefix + "labour_rate") else None)
                if not desc or len(request.form.get(prefix + "description", "")) > 255 or unit not in UNIT_IDS or effective is None:
                    abort(400,description="Enter a description, registered unit and valid rate.")
                if qmode == "manual" and not request.form.get("geometry_id") and parse_decimal(request.form.get(prefix + "manual_quantity")) is None:
                    abort(400,description="Enter a valid quantity.")
                if raw_mid and meas_id is None:
                    abort(400,description="Select measurements belonging to this component.")
                if unit.lower() == "sum" and qmode == "manual":
                    # A lump sum remains one entered amount.
                    posted_quantity = Decimal("1")
                else:
                    posted_quantity = parse_decimal(request.form.get(prefix + "manual_quantity"))
            if scope_id is not None and desc:
                cr = parse_decimal(request.form.get(prefix + "combined_rate"))
                mr = parse_decimal(request.form.get(prefix + "material_rate"))
                lr = parse_decimal(request.form.get(prefix + "labour_rate"))
                captured_rate = (mr or Decimal("0")) + (lr or Decimal("0")) if rmode == "split" and (mr is not None or lr is not None) else cr
                if captured_rate is not None:
                    # Ignore forged/unowned row IDs before creating or updating catalogue entries.
                    owned_item = db.session.execute(text("SELECT id FROM protrade_project_cost_item WHERE id=:iid AND project_id=:pid AND component_id=:cid AND activity_id=:aid AND user_id=:uid"),dict(iid=iid,pid=project_id,cid=component_id,aid=scope_id,uid=uid)).scalar()
                    if owned_item:
                        try:
                            price = capture_price(db.session,uid,_owned_project(project_id,uid).get("shop_id"),project_id,component_id,scope_id,desc,unit,captured_rate,**({"existing_code":fixed_code} if editing_id and fixed_code else {}))
                        except ValueError as exc:
                            abort(400,description=str(exc))
                        pl_src = price["source_key"]
            db.session.execute(
                text("""
                    UPDATE protrade_project_cost_item
                       SET measurement_id = :mid,
                           description = :desc,
                           unit = :unit,
                           quantity_mode = :qmode,
                           allowance_factor = :af,
                           sides_count = :sc,
                           extra_length_m = :el,
                           extra_width_m = :ew,
                           extra_height_m = :eh,
                           manual_quantity = :mq,
                           rate_mode = :rmode,
                           combined_rate = :cr,
                           material_rate = :mr,
                           labour_rate = :lr,
                           price_list_source = :pls,
                           material_spec = :mspec,
                           updated_at = CURRENT_TIMESTAMP
                     WHERE id = :iid AND project_id = :pid AND component_id = :cid AND user_id = :uid AND (:scope_id IS NULL OR activity_id = :scope_id)
                """),
                {
                    "mid": meas_id,
                    "desc": desc,
                    "unit": unit,
                    "qmode": qmode,
                    "af": parse_decimal(request.form.get(prefix + "allowance_factor")),
                    "sc": parse_decimal(request.form.get(prefix + "sides_count")),
                    "el": parse_decimal(request.form.get(prefix + "extra_length_m")),
                    "ew": parse_decimal(request.form.get(prefix + "extra_width_m")),
                    "eh": parse_decimal(request.form.get(prefix + "extra_height_m")),
                    "mq": posted_quantity if editing_id else parse_decimal(request.form.get(prefix + "manual_quantity")),
                    "rmode": rmode,
                    "cr": parse_decimal(request.form.get(prefix + "combined_rate")),
                    "mr": parse_decimal(request.form.get(prefix + "material_rate")),
                    "lr": parse_decimal(request.form.get(prefix + "labour_rate")),
                    "pls": pl_src,
                    "mspec": mat_spec,
                    "scope_id": scope_id,
                    "iid": iid,
                    "pid": project_id,
                    "cid": component_id,
                    "uid": uid,
                },
            )

        if editing_id:
            bind_cost(db.session,project_id,uid,component_id,int(editing_id),request.form)
        db.session.execute(
            text("UPDATE protrade_project_boq SET updated_at = CURRENT_TIMESTAMP WHERE id = :pid AND user_id = :uid"),
            {"pid": project_id, "uid": uid},
        )
        guard_direct_changes(db.session,project_id,uid,component_id)
        db.session.commit()
        flash("Costing schedule saved and consolidated totals updated.", "success")
        destination = url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="boq_register" if scope_id else "costing", component_id=component_id)
        if level_return:destination=level_return['return_url']
        if request.headers.get('X-Boq-Capture') == '1' and scope_id:
            return jsonify(saved=True, redirect=destination)
        return redirect(destination)

    @bp.route("/mechanic/project-boq/<int:project_id>/costing/items/add", methods=["POST"], endpoint="project_boq_cost_item_add")
    @login_required
    def project_boq_cost_item_add(project_id: int):
        uid = int(current_user.id)
        project = _owned_project(project_id, uid)
        if not project:
            abort(404)
        cid, aid = _int_arg("component_id"), _int_arg("activity_id")
        if cid is None or aid is None:
            abort(404)
        _activity_scope(project_id, cid, aid)
        db.session.execute(text("SELECT id FROM mech_shops WHERE id=:sid AND user_id=:uid FOR UPDATE"),dict(sid=project.get("shop_id"),uid=uid))
        level_return=None
        if request.form.get('level_costing_return')=='1':
            from .boq_level_costing import edit_context
            level_return=edit_context(project_id)
        # Serialise additions against the component lump-sum guard.
        if not db.session.execute(text("SELECT id FROM protrade_project_node WHERE id=:cid AND project_id=:pid AND user_id=:uid AND node_type='component' FOR UPDATE"),dict(cid=cid,pid=project_id,uid=uid)).scalar():
            abort(404)
        if db.session.execute(text("SELECT id FROM protrade_project_activity WHERE project_id=:pid AND component_id=:cid AND user_id=:uid AND activity_code=:code"),dict(pid=project_id,cid=cid,uid=uid,code=DIRECT_COMPONENT_LUMPSUM_CODE)).scalar():
            abort(409, description="A component lump sum cannot overlap individual costing items.")
        options = load_shop_price_list_options(uid, project.get("shop_id"), session=db.session) if project.get("shop_id") else []
        scope = db.session.execute(text("SELECT activity_code,category FROM protrade_project_activity WHERE id=:aid AND project_id=:pid AND component_id=:cid AND user_id=:uid"),dict(aid=aid,pid=project_id,cid=cid,uid=uid)).mappings().one()
        linked_sources=set(db.session.execute(text('SELECT price_list_source FROM protrade_project_cost_item WHERE project_id=:pid AND component_id=:cid AND activity_id=:aid AND user_id=:uid'),dict(pid=project_id,cid=cid,aid=aid,uid=uid)).scalars())
        options = activity_price_options(options,scope["activity_code"],scope["category"],linked_sources=linked_sources)
        source = (request.form.get("price_list_source") or "").strip()
        custom = source in ("", "__custom__")
        selected = next((o for o in options if o["source_key"] == source), None)
        if not custom and selected is None:
            abort(400, description="Select an item from this shop's Price List, or + Custom.")
        unit = (request.form.get("unit") or "").strip()
        allowed = set(PROJECT_BOQ_UNITS) | {o["unit"] for o in options}
        if unit not in allowed or (request.form.get("unit_id") and request.form["unit_id"] != UNIT_IDS.get(unit)):
            abort(400, description="Select a valid unit.")
        description = (request.form.get("description") or (selected["description"] if selected else "")).strip()
        if not description or len(description) > 255:
            abort(400, description="Enter an item description of up to 255 characters.")
        quantity = Decimal("1") if unit.lower() == "sum" else parse_decimal(request.form.get("quantity"))
        rate = parse_decimal(request.form.get("rate"))
        if request.form.get("geometry_id"):
            quantity = Decimal("0")  # Placeholder only; authoritative live geometry is evaluated on read.
        if quantity is None or rate is None:
            abort(400, description="Enter a non-negative quantity and rate.")
        rmode, material, labour = "combined", None, None
        if selected and selected["rate_mode"] == "split":
            material, labour = parse_decimal(selected.get("material_rate")), parse_decimal(selected.get("labour_rate"))
            default_rate = (material or Decimal("0")) + (labour or Decimal("0"))
            if (material is not None or labour is not None) and rate == default_rate:
                rmode = "split"
            else:
                material, labour = None, None
        try:
            price_item = capture_price(db.session,uid,project.get("shop_id"),project_id,cid,aid,description,unit,rate)
        except ValueError as exc:
            abort(400,description=str(exc))
        custom = False
        source = price_item["source_key"]
        params = dict(pid=project_id,cid=cid,aid=aid,uid=uid,description=description,unit=unit,quantity=quantity,rmode=rmode,
                      rate=rate if rmode == "combined" else None,material=material,labour=labour,source=None if custom else source)
        # Fill the activity's untouched initial capture slot, preserving its ID.
        empty_id = db.session.execute(text("""
            SELECT id FROM protrade_project_cost_item
             WHERE project_id=:pid AND component_id=:cid AND activity_id=:aid AND user_id=:uid
               AND quantity_mode='manual' AND manual_quantity IS NULL AND description IS NULL
               AND measurement_id IS NULL AND allowance_factor IS NULL AND sides_count IS NULL
               AND extra_length_m IS NULL AND extra_width_m IS NULL AND extra_height_m IS NULL
               AND material_spec IS NULL AND notes IS NULL
               AND (SELECT count(*) FROM protrade_project_cost_item WHERE project_id=:pid AND component_id=:cid AND activity_id=:aid AND user_id=:uid)=1
             FOR UPDATE
        """),params).scalar()
        if empty_id is not None:
            db.session.execute(text("""
                UPDATE protrade_project_cost_item SET description=:description,unit=:unit,manual_quantity=:quantity,
                    rate_mode=:rmode,combined_rate=:rate,material_rate=:material,labour_rate=:labour,
                    price_list_source=:source,updated_at=CURRENT_TIMESTAMP
                 WHERE id=:iid AND project_id=:pid AND component_id=:cid AND activity_id=:aid AND user_id=:uid
            """),dict(params,iid=empty_id))
        else:
            empty_id = db.session.execute(text("""
                INSERT INTO protrade_project_cost_item
                    (project_id,component_id,activity_id,user_id,description,unit,quantity_mode,manual_quantity,rate_mode,combined_rate,material_rate,labour_rate,price_list_source)
                VALUES (:pid,:cid,:aid,:uid,:description,:unit,'manual',:quantity,:rmode,:rate,:material,:labour,:source)
                RETURNING id
            """),params).scalar_one()
        # Establish a new activity's measurement compatibility only from an explicit costing Unit.
        # Earlier activity units and every existing costing unit remain unchanged.
        db.session.execute(text("UPDATE protrade_project_activity SET unit=:unit WHERE id=:aid AND project_id=:pid AND component_id=:cid AND user_id=:uid AND unit=''"),dict(unit=unit,aid=aid,pid=project_id,cid=cid,uid=uid))
        bind_cost(db.session,project_id,uid,cid,empty_id,request.form)
        db.session.execute(text("UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid"),dict(pid=project_id,uid=uid))
        guard_direct_changes(db.session,project_id,uid,cid)
        db.session.commit()
        flash("Costing item added. Activity and BOQ totals updated.", "success")
        destination = url_for("mechanic_bp.project_boq_hub",project_id=project_id,shop_id=project.get("shop_id"),tab="boq_register",component_id=cid)
        if level_return:destination=level_return['return_url']
        if request.headers.get('X-Boq-Capture') == '1':
            return jsonify(saved=True, redirect=destination)
        return redirect(destination)

    @bp.route("/mechanic/project-boq/<int:project_id>/costing/direct-add", methods=["POST"], endpoint="project_boq_costing_direct_add")
    @login_required
    def project_boq_costing_direct_add(project_id: int):
        """Add direct quantity-and-rate or lump-sum costing without compulsory measurements/blocks/levels.

        Enforces strict server-side anti-double-counting between component-level lump sums
        and detailed costing items on the same component.
        """
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)

        level_context=None
        if request.form.get('level_costing')=='1':
            from .boq_level_costing import additional_context
            level_context=additional_context(project_id)
        def return_url(endpoint,**values):
            if level_context:
                from .boq_level_costing import workspace_url
                return workspace_url(project_id,level_context)
            return url_for(endpoint,**values)

        entry_type = (request.form.get("entry_type") or "qty_rate").strip().lower()
        if entry_type not in ("qty_rate", "item_lump_sum", "component_lump_sum"):
            entry_type = "qty_rate"

        component_id = level_context['additional_component_id'] if level_context else _int_arg("component_id")
        new_section_name = (request.form.get("new_section_name") or "").strip()[:160]
        item_name = (request.form.get("item_name") or "").strip()[:160]

        if component_id is not None:
            comp_row = db.session.execute(
                text("SELECT id, name FROM protrade_project_node WHERE id = :cid AND project_id = :pid AND user_id = :uid AND node_type = 'component'"),
                {"cid": component_id, "pid": project_id, "uid": uid},
            ).mappings().first()
            if not comp_row:
                abort(404)
            comp_name = comp_row["name"]
        elif new_section_name:
            # Reuse existing direct component with the exact same name if present, else create one cleanly
            existing_comp = db.session.execute(
                text("""
                    SELECT id, name FROM protrade_project_node
                     WHERE project_id = :pid AND user_id = :uid AND node_type = 'component'
                       AND parent_id IS NULL AND lower(name) = lower(:name)
                     LIMIT 1
                """),
                {"pid": project_id, "uid": uid, "name": new_section_name},
            ).mappings().first()
            if existing_comp:
                component_id = int(existing_comp["id"])
                comp_name = existing_comp["name"]
            else:
                max_node_sort = int(
                    db.session.execute(
                        text("SELECT COALESCE(MAX(sort_order), 0) FROM protrade_project_node WHERE project_id = :pid"),
                        {"pid": project_id},
                    ).scalar()
                    or 0
                )
                component_id = int(
                    db.session.execute(
                        text("""
                            INSERT INTO protrade_project_node (
                                project_id, user_id, parent_id, node_type, name, sort_order
                            )
                            VALUES (:pid, :uid, NULL, 'component', :name, :ord)
                            RETURNING id
                        """),
                        {"pid": project_id, "uid": uid, "name": new_section_name, "ord": max_node_sort + 10},
                    ).scalar_one()
                )
                comp_name = new_section_name
        else:
            flash("Select an existing component or enter a section / component name.", "error")
            return redirect(return_url("mechanic_bp.project_boq_hub", project_id=project_id, tab="costing"))

        if entry_type == "component_lump_sum":
            item_name = item_name or comp_name
        if not item_name:
            flash("Enter a work item description.", "error")
            return redirect(return_url("mechanic_bp.project_boq_hub", project_id=project_id, tab="costing", component_id=component_id))

        # Anti-double-counting checks on this component
        existing_items = db.session.execute(
            text("""
                SELECT ci.id, a.activity_code, a.activity_name, ci.description
                  FROM protrade_project_cost_item ci
                  JOIN protrade_project_activity a ON a.id = ci.activity_id
                 WHERE ci.project_id = :pid AND ci.component_id = :cid AND ci.user_id = :uid
            """),
            {"pid": project_id, "cid": component_id, "uid": uid},
        ).mappings().all()

        has_comp_lumpsum = any(r["activity_code"] == DIRECT_COMPONENT_LUMPSUM_CODE for r in existing_items)
        has_detailed_items = any(r["activity_code"] != DIRECT_COMPONENT_LUMPSUM_CODE for r in existing_items)

        if entry_type == "component_lump_sum" and (has_detailed_items or has_comp_lumpsum):
            flash(
                f"Cannot add a component lump sum to '{comp_name}' while existing costing items are present. "
                f"Remove existing items first or add a separate work item to prevent double-counting.",
                "warning",
            )
            return redirect(return_url("mechanic_bp.project_boq_hub", project_id=project_id, tab="costing", component_id=component_id))

        if entry_type != "component_lump_sum" and has_comp_lumpsum:
            flash(
                f"'{comp_name}' currently uses a direct component lump sum. Remove the lump sum before adding individual items to prevent double-counting.",
                "warning",
            )
            return redirect(return_url("mechanic_bp.project_boq_hub", project_id=project_id, tab="costing", component_id=component_id))

        # Prevent duplicate direct item with the exact same name on the same component
        needle = item_name.strip().lower()
        if any(
            (r["activity_name"] or "").strip().lower() == needle
            or (r["description"] or "").strip().lower() == needle
            for r in existing_items
        ):
            flash(
                f"An item named '{item_name}' already exists under '{comp_name}'. Edit the existing line instead of adding a duplicate.",
                "warning",
            )
            return redirect(return_url("mechanic_bp.project_boq_hub", project_id=project_id, tab="costing", component_id=component_id))

        if entry_type in ("item_lump_sum", "component_lump_sum"):
            qty_val = ONE
            unit_val = "Sum"
            rate_mode = "combined"
            lump_amount = parse_decimal(request.form.get("lump_sum_amount") or request.form.get("combined_rate"))
            if lump_amount is None:
                flash("Enter a valid lump-sum amount.", "error")
                return redirect(return_url("mechanic_bp.project_boq_hub", project_id=project_id, tab="costing", component_id=component_id))
            combined_rate = lump_amount
            material_rate = None
            labour_rate = None
        else:
            qty_val = parse_decimal(request.form.get("manual_quantity"), allow_zero=False)
            if qty_val is None:
                flash("Enter a valid quantity greater than zero.", "error")
                return redirect(return_url("mechanic_bp.project_boq_hub", project_id=project_id, tab="costing", component_id=component_id))
            unit_val = (request.form.get("unit") or "Each").strip()[:32]
            rate_mode = (request.form.get("rate_mode") or "combined").strip()
            if rate_mode not in ("combined", "split"):
                rate_mode = "combined"
            combined_rate = parse_decimal(request.form.get("combined_rate"))
            material_rate = parse_decimal(request.form.get("material_rate"))
            labour_rate = parse_decimal(request.form.get("labour_rate"))

        max_act_sort = int(
            db.session.execute(
                text("SELECT COALESCE(MAX(sort_order), 0) FROM protrade_project_activity WHERE project_id = :pid AND component_id = :cid"),
                {"pid": project_id, "cid": component_id},
            ).scalar()
            or 0
        )
        act_code = (
            DIRECT_COMPONENT_LUMPSUM_CODE
            if entry_type == "component_lump_sum"
            else f"DIRECT-{secrets.token_hex(4).upper()}"
        )
        mat_spec = (request.form.get("material_spec") or "").strip()[:160] or None
        pl_src = (request.form.get("price_list_source") or "").strip()[:80] or None

        aid = int(
            db.session.execute(
                text("""
                    INSERT INTO protrade_project_activity (
                        project_id, component_id, user_id, activity_code, activity_name,
                        category, material_group, unit, is_custom, sort_order
                    )
                    VALUES (:pid, :cid, :uid, :code, :name, 'general', :mat, :unit, TRUE, :ord)
                    RETURNING id
                """),
                {
                    "pid": project_id,
                    "cid": component_id,
                    "uid": uid,
                    "code": act_code,
                    "name": item_name,
                    "mat": mat_spec,
                    "unit": unit_val,
                    "ord": max_act_sort + 10,
                },
            ).scalar_one()
        )
        db.session.execute(
            text("""
                INSERT INTO protrade_project_cost_item (
                    project_id, component_id, activity_id, user_id, description, unit,
                    quantity_mode, manual_quantity, rate_mode, combined_rate,
                    material_rate, labour_rate, price_list_source, material_spec
                )
                VALUES (
                    :pid, :cid, :aid, :uid, :desc, :unit,
                    'manual', :mq, :rmode, :cr, :mr, :lr, :pls, :mspec
                )
            """),
            {
                "pid": project_id,
                "cid": component_id,
                "aid": aid,
                "uid": uid,
                "desc": item_name,
                "unit": unit_val,
                "mq": qty_val,
                "rmode": rate_mode,
                "cr": combined_rate,
                "mr": material_rate,
                "lr": labour_rate,
                "pls": pl_src,
                "mspec": mat_spec,
            },
        )
        db.session.execute(
            text("UPDATE protrade_project_boq SET updated_at = CURRENT_TIMESTAMP WHERE id = :pid AND user_id = :uid"),
            {"pid": project_id, "uid": uid},
        )
        guard_direct_changes(db.session,project_id,uid,component_id)
        db.session.commit()
        flash(f"Direct costing item '{item_name}' added to '{comp_name}'.", "success")
        return redirect(return_url("mechanic_bp.project_boq_hub", project_id=project_id, tab="costing", component_id=component_id))

    @bp.route("/mechanic/project-boq/<int:project_id>/costing/<int:item_id>/delete", methods=["POST"], endpoint="project_boq_costing_delete")
    @login_required
    def project_boq_costing_delete(project_id: int, item_id: int):
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)
        row = db.session.execute(
            text("""
                SELECT ci.id, ci.component_id, ci.activity_id, a.activity_code
                  FROM protrade_project_cost_item ci
                  JOIN protrade_project_activity a ON a.id = ci.activity_id
                 WHERE ci.id = :iid AND ci.project_id = :pid AND ci.user_id = :uid
            """),
            {"iid": item_id, "pid": project_id, "uid": uid},
        ).mappings().first()
        if not row:
            abort(404)
        cid = int(row["component_id"])
        scope_id = _int_arg("activity_id")
        _activity_scope(project_id, cid, scope_id)
        if scope_id is not None and int(row["activity_id"]) != scope_id:
            abort(404)
        db.session.execute(
            text("DELETE FROM protrade_project_cost_item WHERE id = :iid AND project_id = :pid AND user_id = :uid"),
            {"iid": item_id, "pid": project_id, "uid": uid},
        )
        if str(row["activity_code"] or "").startswith("DIRECT-"):
            db.session.execute(
                text("DELETE FROM protrade_project_activity WHERE id = :aid AND project_id = :pid AND user_id = :uid AND NOT EXISTS (SELECT 1 FROM protrade_project_cost_item WHERE activity_id=:aid AND project_id=:pid AND user_id=:uid)"),
                {"aid": int(row["activity_id"]), "pid": project_id, "uid": uid},
            )
        db.session.commit()
        flash("Costing line deleted.", "success")
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="boq_register" if scope_id and str(row["activity_code"] or "").startswith("DIRECT-") else "costing", component_id=cid, activity_id=None if str(row["activity_code"] or "").startswith("DIRECT-") else scope_id, cost_workspace="direct" if scope_id and not str(row["activity_code"] or "").startswith("DIRECT-") else None))

    # ------------------------------------------------------------------
    # Output: Preview, Print, Download PDF, Email & Immutable Issue
    # ------------------------------------------------------------------
    def _resolve_report_from_request(project_id: int, uid: int) -> Dict[str, Any]:
        issue_id = _int_arg("issue_id")
        if issue_id is not None:
            rep = load_issued_snapshot(issue_id, project_id, uid, session=db.session)
            if rep is None:
                abort(404)
            return rep
        state = compute_project_state(project_id, uid, session=db.session)
        if not state:
            abort(404)
        report = build_selective_report(
            state,
            report_type=request.values.get("report_type") or "detailed_boq",
            scope_type=request.values.get("scope_type") or "project",
            scope_id=_int_arg("scope_id"),
            scope_value=(request.values.get("scope_value") or "").strip() or None,
            block_filter_id=_int_arg("block_filter_id"),
            presentation=(request.values.get("presentation") or "").strip() or None,
        )
        from .boq_client_quote import validate
        validate(report, request.values.get('quote_fingerprint'))
        return report

    @bp.route('/mechanic/project-boq/<int:project_id>/output/outstanding',methods=['GET'],endpoint='project_boq_output_outstanding')
    @login_required
    def output_outstanding(project_id):
        uid=int(current_user.id)
        report=_resolve_report_from_request(project_id,uid)
        items=report.get('outstanding_items',[])
        # Historical documents remain frozen; their links diagnose the current owned project.
        if request.args.get('issue_id'):
            current=compute_project_state(project_id,uid,session=db.session)
            if not current:abort(404)
            items=current.get('outstanding_items',[])
        for item in items:
            params=dict(project_id=project_id,component_id=item.get('component_id'))
            if item['workspace']=='measurement':
                params.update(tab='foundation_measurements',block_id=item.get('block_id'),measurement_node_id=item.get('level_id'))
            elif item['workspace']=='register':params.update(tab='boq_register')
            else:params.update(tab='activity_cost',activity_id=item.get('activity_id'),cost_workspace='direct')
            item['fix_url']=url_for('mechanic_bp.project_boq_hub',**params)
        return render_template('program_mechanic/project_boq/outstanding_items.html',items=items,project_id=project_id)

    @bp.route("/mechanic/project-boq/<int:project_id>/output/preview", methods=["GET"], endpoint="project_boq_output_preview")
    @login_required
    def project_boq_output_preview(project_id: int):
        uid = int(current_user.id)
        report = _resolve_report_from_request(project_id, uid)
        issue_id = _int_arg("issue_id")
        email_token = _pboq_signer().dumps({
            "uid": uid,
            "pid": project_id,
            "nonce": secrets.token_hex(12),
            "report_type": report["report_type"],
            "presentation": report["presentation"],
            "scope_type": report["scope_type"],
            "scope_id": _int_arg("scope_id"),
            "scope_value": (request.args.get("scope_value") or "").strip() or None,
            "block_filter_id": _int_arg("block_filter_id"),
            "issue_id": issue_id,
            "quote_fingerprint": report.get("quote_fingerprint"),
        })
        return render_template(
            "program_mechanic/project_boq/output_preview.html",
            report=report,
            project_id=project_id,
            email_token=email_token,
            query_params={
                "report_type": report["report_type"],
                "presentation": report["presentation"],
                "scope_type": report["scope_type"],
                "scope_id": _int_arg("scope_id") or "",
                "scope_value": (request.args.get("scope_value") or "").strip(),
                "block_filter_id": _int_arg("block_filter_id") or "",
                "issue_id": issue_id or "",
                "quote_fingerprint": report.get("quote_fingerprint") or "",
            },
        )

    @bp.route("/mechanic/project-boq/<int:project_id>/output/pdf", methods=["GET"], endpoint="project_boq_output_pdf")
    @login_required
    def project_boq_output_pdf(project_id: int):
        uid = int(current_user.id)
        report = _resolve_report_from_request(project_id, uid)
        pdf = render_project_boq_pdf(report)
        disposition = "inline" if request.args.get("inline") == "1" else "attachment"
        filename = safe_pdf_filename(report)
        resp = Response(pdf, mimetype="application/pdf")
        resp.headers["Content-Disposition"] = f'{disposition}; filename="{filename}"'
        resp.headers["Cache-Control"] = "private, no-store, max-age=0"
        return resp

    @bp.route("/mechanic/project-boq/<int:project_id>/output/issue", methods=["POST"], endpoint="project_boq_output_issue")
    @login_required
    def project_boq_output_issue(project_id: int):
        uid = int(current_user.id)
        if not _owned_project(project_id, uid):
            abort(404)
        issued = issue_project_boq_snapshot(
            project_id,
            uid,
            report_type=request.form.get("report_type") or "detailed_boq",
            scope_type=request.form.get("scope_type") or "project",
            scope_id=_int_arg("scope_id"),
            scope_value=(request.form.get("scope_value") or "").strip() or None,
            block_filter_id=_int_arg("block_filter_id"),
            presentation=(request.form.get("presentation") or "").strip() or None,
            expected_quote_fingerprint=request.form.get("quote_fingerprint"),
            issued_by_name=getattr(current_user, "name", "") or getattr(current_user, "email", ""),
            session=db.session,
        )
        flash(f"Issued immutable Project BOQ snapshot {issued['issue_number']}. Later working changes will not alter this issued record.", "success")
        return redirect(
            url_for(
                "mechanic_bp.project_boq_hub",
                project_id=project_id,
                tab="output",
                issue_id=issued["id"],
            )
        )

    @bp.route("/mechanic/project-boq/<int:project_id>/output/email", methods=["POST"], endpoint="project_boq_output_email")
    @login_required
    def project_boq_output_email(project_id: int):
        uid = int(current_user.id)
        proj = _owned_project(project_id, uid)
        if not proj:
            abort(404)

        raw_token = (request.form.get("email_token") or "").strip()
        try:
            claim = _pboq_signer().loads(raw_token, max_age=3600)
        except (BadSignature, SignatureExpired):
            flash("Preview session expired. Open Output Preview again before sending.", "error")
            return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="output"))

        if int(claim.get("uid", -1)) != uid or int(claim.get("pid", -1)) != project_id:
            abort(403)

        if claim.get("issue_id"):
            report = load_issued_snapshot(int(claim["issue_id"]), project_id, uid, session=db.session)
            if report is None:
                abort(404)
        else:
            state = compute_project_state(project_id, uid, session=db.session)
            if not state:
                abort(404)
            report = build_selective_report(
                state,
                report_type=claim.get("report_type") or "detailed_boq",
                scope_type=claim.get("scope_type") or "project",
                scope_id=claim.get("scope_id"),
                scope_value=claim.get("scope_value"),
                block_filter_id=claim.get("block_filter_id"),
                presentation=claim.get("presentation"),
            )

        from .boq_client_quote import validate
        validate(report, claim.get('quote_fingerprint'), issuing=True)
        pdf = render_project_boq_pdf(report)
        ok, msg, code = send_project_boq_email(
            user_id=uid,
            shop_id=proj.get("shop_id"),
            report=report,
            pdf_bytes=pdf,
            to_email=request.form.get("to_email") or "",
            subject=request.form.get("subject") or "",
            message=request.form.get("message") or "",
            request_nonce=str(claim.get("nonce") or ""),
            session=db.session,
        )
        flash(msg, "success" if ok else "error")
        if code == 409:
            return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="output")), 302
        return redirect(url_for("mechanic_bp.project_boq_hub", project_id=project_id, tab="output"))

