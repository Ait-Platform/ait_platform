"""Level workspace over existing saved BOQ prices. No calculation/posting engine."""
import hashlib,json
from flask import abort,request,render_template,url_for,redirect,flash,current_app
from flask_login import current_user,login_required
from itsdangerous import URLSafeTimedSerializer,BadSignature
from sqlalchemy import text
from app.extensions import db
from .project_boq import compute_project_state,parse_decimal
from .boq_basic_costing import register_summary,structural,PARTS

ADDITIONAL_COMPONENT='Level Additional Costs'


def identifier(name):
    values=[str(v) for source in (request.args,request.form) for v in source.getlist(name) if str(v)]
    if len(set(values))>1:abort(404)
    if not values:return None
    if not values[0].isdigit() or int(values[0])<=0:abort(404)
    return int(values[0])


def context(project_id,lock=False,existing_state=None):
    uid=int(current_user.id)
    owner=db.session.execute(text("""SELECT p.id,p.shop_id FROM protrade_project_boq p
        JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id
        WHERE p.id=:pid AND p.user_id=:uid"""+(' FOR UPDATE OF p' if lock else '')),dict(pid=project_id,uid=uid)).mappings().first()
    if owner is None or identifier('shop_id') not in (None,owner['shop_id']):abort(404)
    state=existing_state or compute_project_state(project_id,uid,session=db.session,include_output_support=False)
    if state is None or state['project']['id']!=project_id:abort(404)
    if lock and state['project'].get('is_archived'):abort(409,description='Archived project costing is read-only.')
    bid,lid,origin=identifier('block_id'),identifier('level_id'),identifier('master_block_id')
    block=next((b for b in state['blocks'] if b['id']==bid),None) if bid else None
    if bid and not block:abort(404)
    level=next((l for l in block['levels'] if l['id']==lid),None) if block and lid else None
    if lid and not level:abort(404)
    if origin and not any(b['id']==origin for b in state['blocks']):abort(404)
    origin=origin or (state['blocks'][0]['id'] if state['blocks'] else None)
    return dict(state=state,block=block,level=level,origin=origin,shop_id=owner['shop_id'])


def workspace_url(project_id,ctx,selected=True,**extra):
    return url_for('mechanic_bp.project_boq_level_costing',project_id=project_id,shop_id=ctx['shop_id'],
        master_block_id=ctx['origin'],block_id=ctx['block']['id'] if selected and ctx['block'] else None,
        level_id=ctx['level']['id'] if selected and ctx['level'] else None,**extra)


def fingerprint(ctx):
    state=ctx['state'];lid=ctx['level']['id']
    costs=sorted((c for c in state['cost_items'] if c.get('level_id')==lid),key=lambda c:c['id'])
    return hashlib.sha256(json.dumps(costs,sort_keys=True,default=str).encode()).hexdigest()


def signer():return URLSafeTimedSerializer(current_app.secret_key,salt='protrade-level-costing-v1')


def token(ctx):
    return signer().dumps(dict(user=int(current_user.id),project=ctx['state']['project']['id'],shop=ctx['shop_id'],
        block=ctx['block']['id'],level=ctx['level']['id'],digest=fingerprint(ctx)))


def verify(ctx):
    try:saved=signer().loads(request.form.get('level_token',''),max_age=1800)
    except BadSignature:abort(409,description='Level costing confirmation expired. Reload the saved level; no prices were changed.')
    expected=dict(user=int(current_user.id),project=ctx['state']['project']['id'],shop=ctx['shop_id'],
        block=ctx['block']['id'],level=ctx['level']['id'],digest=fingerprint(ctx))
    if saved!=expected:abort(409,description='Saved level prices changed. Reload before saving; no prices were replaced.')


def additional_context(project_id):
    """Validate the new level Add form before invoking the existing direct-add flow."""
    ctx=context(project_id,lock=True)
    if not ctx['block'] or not ctx['level']:abort(404)
    verify(ctx)
    if request.form.get('entry_type','qty_rate') not in ('qty_rate','item_lump_sum'):abort(400)
    if request.form.get('rate_mode','combined')!='combined':abort(400)
    if not str(request.form.get('item_name','')).strip():abort(400,description='Enter an additional-cost description.')
    if parse_decimal(request.form.get('combined_rate')) is None:abort(400,description='Enter a valid saved additional-cost rate or lump sum.')
    if request.form.get('entry_type','qty_rate')=='qty_rate' and parse_decimal(request.form.get('manual_quantity'),allow_zero=False) is None:abort(400,description='Enter a quantity greater than zero.')
    nodes=[c for c in ctx['state']['components'] if c.get('parent_id')==ctx['level']['id'] and c['name']==ADDITIONAL_COMPONENT and c.get('component_category')=='general']
    if len(nodes)>1:abort(409,description='Multiple saved additional-cost sections need review; nothing was merged.')
    cid=nodes[0]['id'] if nodes else None
    if identifier('component_id') not in (None,cid):abort(404)
    if cid is None:
        cid=db.session.execute(text("INSERT INTO protrade_project_node(project_id,user_id,parent_id,node_type,name,component_category,sort_order) VALUES(:pid,:uid,:lid,'component',:name,'general',100) RETURNING id"),dict(pid=project_id,uid=int(current_user.id),lid=ctx['level']['id'],name=ADDITIONAL_COMPONENT)).scalar_one()
    ctx['additional_component_id']=cid
    return ctx


def edit_context(project_id,existing_state=None):
    """Scope existing item editor/Save return to exactly this level and cost item."""
    ctx=context(project_id,lock=request.method=='POST',existing_state=existing_state)
    if not ctx['level']:abort(404)
    cid,aid=identifier('component_id'),identifier('activity_id')
    items=[c for c in ctx['state']['cost_items'] if c['component_id']==cid and c['activity_id']==aid and c.get('level_id')==ctx['level']['id'] and c['id']>0 and not structural(c,ctx['state']['nodes_by_id'])]
    if not items:abort(404)
    requested=identifier('editing_item_id') if request.method=='POST' else identifier('edit_item_id')
    if requested and not any(c['id']==requested for c in items):abort(404)
    ctx['edit_item_id']=requested
    ctx['return_url']=workspace_url(project_id,ctx)
    return ctx


def pricing_context(project_id,state,kind,level_id):
    """Validate the internal Costing return against the existing capture hierarchy."""
    from .boq_master_hierarchy import MASTER_PROFILES,capture_levels
    ctx=context(project_id,existing_state=state)
    if not ctx['level'] or level_id!=ctx['level']['id']:abort(404)
    if kind not in dict(MASTER_PROFILES,**PARTS[0 if ctx['level'].get('construction_level')==0 else 1]):abort(404)
    if not any(level['id']==level_id for level in capture_levels(ctx['block'],kind)):abort(404)
    return workspace_url(project_id,ctx)


def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/level-costing',methods=['GET','POST'],endpoint='project_boq_level_costing')
    @login_required
    def workspace(project_id):
        ctx=context(project_id,lock=request.method=='POST');state=ctx['state'];level=ctx['level'];block=ctx['block']
        if request.method=='POST':
            if not level:abort(404)
            verify(ctx)
            if any(c.get('is_incomplete') for c in state['cost_items'] if c.get('level_id')==level['id']):abort(409,description='Complete the saved level items before confirming costing. Existing prices are unchanged.')
            # Costs are already durable per-item records. Never post the aggregate again.
            db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),dict(pid=project_id,uid=int(current_user.id)))
            db.session.commit();flash('Level costing saved. Existing constituent prices and additional costs retained.','success')
            return redirect(workspace_url(project_id,ctx))
        scope=next((r for r in register_summary(state) if not r.get('unresolved') and level and r['level']['id']==level['id']),None)
        additional=[c for c in state['cost_items'] if level and c.get('level_id')==level['id'] and not structural(c,state['nodes_by_id'])]
        from .boq_master_hierarchy import MASTER_PROFILES,capture_levels
        pricing_urls={key:url_for('mechanic_bp.project_boq_master_register',project_id=project_id,
            shop_id=ctx['shop_id'],block_id=block['id'],level_id=level['id'],kind=key,
            from_level_costing='1',master_block_id=ctx['origin'])
            for key in dict(MASTER_PROFILES,**PARTS[0 if level and level.get('construction_level')==0 else 1]) if level and any(l['id']==level['id'] for l in capture_levels(block,key))}
        tree=[dict(id=b['id'],name=b['name'],levels=[dict(id=l['id'],name=l['name']) for l in b['levels']]) for b in state['blocks']]
        master=url_for('mechanic_bp.project_boq_master_register',project_id=project_id,block_id=ctx['origin']) if ctx['origin'] else url_for('mechanic_bp.mechanic_dashboard',shop_id=ctx['shop_id'])
        quote=url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=ctx['shop_id'],tab='boq_register',composite='1',master_block_id=ctx['origin'],costing_return='1')
        return render_template('program_mechanic/project_boq/level_costing.html',**ctx,scope=scope,additional=additional,tree=tree,pricing_urls=pricing_urls,
            parts=PARTS[0 if level and level.get('construction_level')==0 else 1],level_token=token(ctx) if level else '',
            clean_url=workspace_url(project_id,ctx,selected=False),level_url=workspace_url(project_id,ctx),back_url=master,quote_url=quote,
            show_add=bool(level and request.args.get('add')=='1'),units=sorted({'Sum','Each','m','m²','m³','kg','t','Hour','Day'},key=str.casefold))
