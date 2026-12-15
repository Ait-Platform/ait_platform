"""Per-level review over existing measurement engines and foundation posting."""
from decimal import Decimal
from flask import abort,render_template,request,url_for
from flask_login import current_user,login_required
from app.extensions import db
from sqlalchemy import text
from .project_boq import compute_project_state,load_shop_price_list_options,fmt_money
from .boq_foundation_report import build_report,PROVISIONAL_CONCRETE_RATE

FOUNDATION_TEMPLATE=('Strip foundation concrete','Column footings and columns','Foundation brickwork','Ground-bearing slab','Reinforcement steel','BRC mesh')
STOREY_TEMPLATE=('Columns','Beams','Walls','Suspended slab','Reinforcement steel','Formwork')


def register_summary(state):
    result=[]
    for block in state['blocks']:
        for level in block['levels']:
            costs=[c for c in state['cost_items'] if c.get('level_id')==level['id']]
            basic=sum((c['amount_exact'] or Decimal(0) for c in costs if c.get('foundation_report')),Decimal(0))
            additional=sum((c['amount_exact'] or Decimal(0) for c in costs if not c.get('foundation_report')),Decimal(0))
            result.append(dict(block=block,level=level,basic=fmt_money(basic),additional=fmt_money(additional),total=fmt_money(basic+additional)))
    known={row['level']['id'] for row in result}
    legacy=[c for c in state['cost_items'] if c.get('level_id') not in known]
    if legacy:
        amount=sum((c['amount_exact'] or Decimal(0) for c in legacy),Decimal(0))
        result.append(dict(block=dict(name='Unresolved association'),level=dict(name='Review existing costing'),basic='0.00',additional=fmt_money(amount),total=fmt_money(amount),unresolved=True))
    return result


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/basic-cost',methods=['GET'],endpoint='project_boq_basic_cost')
    @login_required
    def review(project_id):
        uid=int(current_user.id)
        if not db.session.execute(text('SELECT p.id FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id WHERE p.id=:pid AND p.user_id=:uid'),dict(pid=project_id,uid=uid)).scalar():abort(404)
        state=compute_project_state(project_id,uid,session=db.session)
        if not state:abort(404)
        try:bid=int(request.args.get('block_id',''));lid=int(request.args.get('level_id',''))
        except ValueError:abort(404)
        block=next((b for b in state['blocks'] if b['id']==bid),None)
        level=next((l for l in block['levels'] if l['id']==lid),None) if block else None
        if not level:abort(404)
        from .boq_level_heights import guard_active_level
        guard_active_level(db.session,project_id,uid,lid)
        number=level.get('construction_level');rows=[];details=[];issues=[];result={};save_url=None
        if number==0:
            from .boq_foundation_capture import context
            saved=context(db.session,state,uid,bid,lid)
            options=load_shop_price_list_options(uid,state['project']['shop_id'],session=db.session)
            result=build_report(saved['foundation_records'],saved['foundation_footprints'],options)
            rows=result['rows'];details=result['details']
            captures=[record['data']['foundation_capture'] for record in saved['foundation_records']]
            missing=[]
            if not any(c.get('sides') for c in captures):missing.append('Strip foundation runs')
            if not any(c.get('columns') for c in captures):missing.append('Column footings and columns (or verified non-applicability)')
            issues=list(result.get('warnings',[]))+[r['label']+' required in Project Setup.' for r in result.get('requirements',[])]
            issues.extend(name+' required in Project Setup.' for name in missing)
            if not rows:issues.append('Foundation measurements are required in Project Setup.')
            from .boq_foundation_posting import assert_no_overlap
            try:assert_no_overlap(db.session,project_id,uid,lid)
            except ValueError as exc:issues.append(str(exc))
            save_url=url_for('mechanic_bp.project_boq_foundation_quantity_report',project_id=project_id,node_id=lid,block_id=bid)
        elif number is not None and number>0:
            from .boq_geometry import context,selected_geometry
            options=context(db.session,project_id,uid,workspace_node_id=lid)['geometry_options']
            for name,prefix in (('Columns','column:'),('Beams','beam:')):
                quantities=[]
                for record in options:
                    if record['node_id']!=lid or not record.get('capture_source'):continue
                    ids=[s['id'] for s in record['sections'] if s['id'].startswith(prefix)]
                    if not ids:continue
                    selected=selected_geometry(record,ids);quantity=selected['gross']['volume'] if selected else None
                    quantities.append(quantity)
                    for section in record['sections']:
                        if section['id'] in ids:details.append(dict(description=section['reference'],quantity='Retrieved from structural measurements',unit='m3',estimated=False))
                quantity=sum(quantities,Decimal(0)) if quantities and all(q is not None for q in quantities) else None
                rows.append(dict(description=name,unit='m3',quantity_raw=str(quantity) if quantity is not None else None,rate_raw=str(PROVISIONAL_CONCRETE_RATE),rate_basis='Provisional concrete estimate',provisional=True))
            for name,unit in (('Walls','m2'),('Suspended slab','m3'),('Reinforcement steel','kg'),('Formwork','m2')):
                rows.append(dict(description=name,unit=unit,quantity_raw=None,rate_raw='',rate_basis='Verified take-off required',provisional=False))
            issues.append('Upper-level Basic Cost saving is blocked: verified wall/opening deductions, suspended slab take-off, reinforcement specifications and formwork take-off are not supplied by the Foundation to Slab engine. Existing column and beam gross volumes are previewed only.')
        else:issues.append('This legacy Level has no verified construction-level association. Resolve it in Project Setup; no level identity has been changed.')
        for row in rows:
            if row.get('quantity_raw') is None:issues.append(row['description']+': missing measured quantity.')
        return render_template('program_mechanic/project_boq/basic_cost.html',state=state,block=block,level=level,rows=rows,details=details,issues=list(dict.fromkeys(issues)),result=result,save_url=save_url,template=FOUNDATION_TEMPLATE if number==0 else STOREY_TEMPLATE,back_url=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=state['project']['shop_id'],tab='boq_register',block_id=bid,parent_id=lid),setup_url=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=state['project']['shop_id'],tab='project_setup',setup_view='measurements',block_id=bid,measurement_node_id=lid))
