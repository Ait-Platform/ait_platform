"""Owned construction analysis and explicit preceding-Level schedule inheritance."""
from flask import abort,render_template,request,redirect,url_for,flash
from flask_login import current_user,login_required
from sqlalchemy import text
from app.extensions import db
from .project_boq import compute_project_state

def owned(pid,uid):
    if not db.session.execute(text('SELECT p.id FROM protrade_project_boq p JOIN mech_shops s ON s.id=p.shop_id AND s.user_id=p.user_id WHERE p.id=:pid AND p.user_id=:uid'),dict(pid=pid,uid=uid)).scalar():abort(404)
    return compute_project_state(pid,uid,session=db.session)

def scope(state,bid,lid=None):
    block=next((b for b in state['blocks'] if b['id']==bid),None)
    level=next((l for l in block['levels'] if l['id']==lid),None) if block and lid else None
    if bid and not block or lid and not level:abort(404)
    return block,level

def register_routes(bp):
    @bp.route('/mechanic/project-boq/<int:project_id>/cost-analysis',endpoint='project_boq_cost_analysis')
    @login_required
    def analysis(project_id):
        from .boq_cost_analysis import build
        uid=int(current_user.id);state=owned(project_id,uid)
        bid=request.args.get('block_id',type=int);lid=request.args.get('level_id',type=int)
        if any(request.args.get(key) and request.args.get(key,type=int) is None for key in ('block_id','level_id')):abort(400,description='Select a valid Block and Level.')
        # Entire Project always restores every Level, including a stale level query.
        if bid is None:lid=None
        block,level=scope(state,bid,lid)
        return render_template('program_mechanic/project_boq/cost_analysis.html',state=state,block=block,level=level,analysis=build(db.session,state,uid,bid,lid))

    @bp.route('/mechanic/project-boq/<int:project_id>/inherit-level',methods=['GET','POST'],endpoint='project_boq_inherit_level')
    @login_required
    def inherit(project_id):
        from .boq_level_inheritance import preceding,inherit as copy_level,PARTS
        from .boq_basic_costing import PARTS as LABELS
        uid=int(current_user.id);state=owned(project_id,uid);bid=request.values.get('block_id',type=int);lid=request.values.get('level_id',type=int);block,level=scope(state,bid,lid)
        if not block or not level or (level.get('construction_level') or 0)<=0:abort(400,description='Select an upper Level established in Project Setup.')
        choices=preceding(block,level);error=None
        if request.method=='POST':
            try:
                db.session.execute(text('SELECT id FROM protrade_project_boq WHERE id=:pid AND user_id=:uid FOR UPDATE'),dict(pid=project_id,uid=uid)).one()
                source=next((l for l in choices if l['id']==request.form.get('source_level_id',type=int)),None)
                if not source:raise ValueError('Select a preceding source Level.')
                copied=copy_level(db.session,state,uid,block,source,level,request.form.getlist('parts'))
                if not copied:raise ValueError('The selected source schedules have no captured elements.')
                db.session.execute(text('UPDATE protrade_project_boq SET updated_at=CURRENT_TIMESTAMP WHERE id=:pid AND user_id=:uid'),dict(pid=project_id,uid=uid));db.session.commit()
                flash('Selected schedules inherited and recalculated.','boq_saved')
                return redirect(url_for('mechanic_bp.project_boq_hub',project_id=project_id,shop_id=state['project']['shop_id'],tab='boq_register',block_id=bid,parent_id=lid))
            except (ValueError,TypeError) as exc:db.session.rollback();error=str(exc)
        return render_template('program_mechanic/project_boq/inherit_level.html',state=state,block=block,level=level,choices=choices,parts={k:LABELS[1][k] for k in PARTS},error=error)
