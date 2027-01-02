"""Home-scoped access review reuses membership/relationship/duty services."""
import hashlib
import json
from flask import abort,flash,g,redirect,render_template,request,url_for
from flask_wtf import FlaskForm
from wtforms import BooleanField,HiddenField,SelectField,SelectMultipleField,StringField
from wtforms.validators import DataRequired,Length,Optional
from flask_login import current_user
from sqlalchemy.exc import IntegrityError,OperationalError
from app.extensions import db
from app.models.auth import User
from app.models.retire import RetirementMembership as Member,RetirementWaitingUser as Waiting,RetirementRelationship as Relationship,RetirementStaffRoleAssignment as Assignment,RetirementRole as Role,STAFF_ROLE_CODES,utcnow
from . import retire_bp
from .authority import KINDS,owner_for,mutate,revision
from .home_access import home_administrator_required,require_member_schema
from .payment_storage import sql
from .representative_access import PERMISSIONS,scope_ready


def extended_ready():
 cached=getattr(g,'rcm_extended_access_ready',None)
 if cached is not None:return cached
 required={'retirement_staff':{'id','organisation_id','name','job_title','telephone','email','ait_user_id','status','capture_key','revision','created_at','updated_at','created_by_user_id','updated_by_user_id'},
  'retirement_resident_access_link':{'id','organisation_id','resident_id','relationship_id','granted_at','granted_by_user_id','revoked_at','revoked_by_user_id'},
  'retirement_join_request':{'decision','reviewed_at','reviewed_by_user_id','review_history','revision'}}
 found={name:set() for name in required}
 for table,column in db.session.execute(sql('SELECT table_name,column_name FROM information_schema.columns WHERE table_schema=\'public\' AND table_name=ANY(:tables)'),dict(tables=list(required))):found[table].add(column)
 ready=all(names<=found[table] for table,names in required.items())
 if ready:
  checks=list(db.session.scalars(sql("SELECT pg_get_constraintdef(oid,true) FROM pg_constraint WHERE (conrelid='public.retirement_relationship'::regclass AND conname='ck_retirement_relationship_kind') OR (conrelid='public.retirement_join_request'::regclass AND conname='retirement_join_request_relationship_kind_check')")))
  ready=len(checks)==2 and all('prospective_resident' in item and 'visitor' in item for item in checks)
  if ready:
   ready=db.session.scalar(sql("""SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
    JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND NOT t.tgisinternal AND t.tgenabled='O'
    AND ((c.relname='retirement_staff' AND t.tgname='rcm_staff_identity_guard')
     OR (c.relname='retirement_join_request' AND t.tgname='rcm_request_review_history_guard')
     OR (c.relname='retirement_resident_access_link' AND t.tgname='rcm_resident_access_link_guard'))"""))==3
 g.rcm_extended_access_ready=ready
 return ready


class AccessForm(FlaskForm):
 version=HiddenField(validators=[DataRequired()])
 kind=SelectField('Relationship',choices=[('','Select relationship')]+[(v,v.replace('_',' ').title()) for v in KINDS],validators=[DataRequired()])
 decision=SelectField('Decision',choices=[('approve','Approve / Save Assignments'),('decline','Decline')],validators=[DataRequired()])
 duties=SelectMultipleField('Staff duties',coerce=int,validators=[Optional()])
 residents=SelectMultipleField('Linked Resident Register records',coerce=int,validators=[Optional()])
 recognise=BooleanField('I have verified identity, purpose and authority for the selected relationship')
 acknowledge=BooleanField('I explicitly reconsider the previously declined or disabled relationship')
 reason=StringField('Reason (optional)',validators=[Optional(),Length(max=1000)])
 capacity=StringField('Representative capacity',validators=[Optional(),Length(max=200)],filters=[lambda value: value.strip() if value else ''])
 permissions=SelectMultipleField('Resident-specific permissions',choices=list(PERMISSIONS),validators=[Optional()])


def requests_for(home_id,kind=None):
 require_member_schema(True,association_writes=False)
 rows=[dict(row) for row in db.session.execute(sql('''SELECT u.id AS user_id,u.name AS registered_name,r.relationship_kind AS kind,
  COALESCE(to_jsonb(r)->'review_history'->-1->>'approved_relationship',r.relationship_kind) AS approved_kind,
  r.requested_at,m.id AS membership_id,m.status,m.association_approved_at IS NOT NULL AS associated,rel.id AS relationship_id,
  COALESCE(to_jsonb(r)->>'decision',CASE WHEN a.decision='not_ours' THEN 'decline' ELSE a.decision END) AS decision
  FROM {schema}.retirement_join_request r JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id
  JOIN {schema}."user" u ON u.id=w.user_id
  LEFT JOIN {schema}.retirement_membership m ON m.organisation_id=r.organisation_id AND m.user_id=w.user_id
  LEFT JOIN {schema}.retirement_relationship rel ON rel.membership_id=m.id AND rel.kind=COALESCE(to_jsonb(r)->'review_history'->-1->>'approved_relationship',r.relationship_kind) AND rel.withdrawn_at IS NULL
  LEFT JOIN LATERAL (SELECT decision FROM {schema}.retirement_association_review a
   WHERE a.organisation_id=r.organisation_id AND a.waiting_user_id=w.id ORDER BY a.version DESC LIMIT 1) a ON true
  WHERE r.organisation_id=:home ORDER BY r.requested_at,u.id,r.relationship_kind'''),dict(home=home_id)).mappings()]
 existing={item['user_id'] for item in rows}
 for row in db.session.execute(sql('''SELECT u.id AS user_id,u.name AS registered_name,'legacy'::text AS kind,m.requested_at,m.id AS membership_id,m.status,m.association_approved_at IS NOT NULL AS associated,
  NULL::integer AS relationship_id,NULL::text AS decision,NULL::text AS approved_kind FROM {schema}.retirement_membership m
  JOIN {schema}."user" u ON u.id=m.user_id WHERE m.organisation_id=:home AND m.status IN ('pending','denied','disabled') ORDER BY m.requested_at,u.id'''),dict(home=home_id)).mappings():
  if row['user_id'] not in existing:rows.append(dict(row))
 return [row for row in rows if kind is None or row['kind'] in (kind,'legacy') or row.get('approved_kind')==kind]


@retire_bp.get('/organisations/<int:organisation_id>/access-requests')
@home_administrator_required
def access_requests(organisation_id):
 kind=request.args.get('kind')
 if kind and kind not in KINDS:abort(404)
 return render_template('program_retire/access_requests.html',workspace_title='Access Requests',organisation=g.retirement_organisation,
  requests=requests_for(organisation_id,kind),extended_ready=extended_ready())


def target(home_id,user_id,kind,lock=False):
 person=db.session.query(User.id,User.name).filter(User.id==user_id).first()
 if person is None:abort(404)
 member=Member.query.filter_by(organisation_id=home_id,user_id=user_id)
 waiting=Waiting.query.filter_by(user_id=user_id)
 if lock:member=member.with_for_update().populate_existing();waiting=waiting.with_for_update().populate_existing()
 member=member.first();waiting=waiting.first();row=None
 if waiting and kind!='legacy':
  row=db.session.execute(sql('SELECT * FROM {schema}.retirement_join_request WHERE waiting_user_id=:waiting AND organisation_id=:home AND relationship_kind=:kind'+(' FOR UPDATE' if lock else '')),dict(waiting=waiting.id,home=home_id,kind=kind)).mappings().one_or_none()
 if row is None and not (kind=='legacy' and member and member.status in ('pending','denied','disabled')):abort(404)
 state=dict(request=dict(row) if row else None,membership={name:getattr(member,name) for name in ('id','status','requested_role_id','approved_role_id','requested_at','reviewed_at','reviewed_by_user_id','review_reason','association_approved_at','association_approved_by_user_id')} if member else None,
  authority_version=revision(member.id) if member else 0)
 if member and extended_ready():
  state['resident_links']=[dict(item) for item in db.session.execute(sql('''SELECT link.* FROM {schema}.retirement_resident_access_link link
   JOIN {schema}.retirement_relationship rel ON rel.id=link.relationship_id WHERE rel.membership_id=:member ORDER BY link.id'''),dict(member=member.id)).mappings()]
  if scope_ready():
   state['representative_scopes']=[dict(item) for item in db.session.execute(sql('''SELECT scope.* FROM {schema}.retirement_representative_scope scope
    JOIN {schema}.retirement_resident_access_link link ON link.id=scope.link_id
    JOIN {schema}.retirement_relationship rel ON rel.id=link.relationship_id WHERE rel.membership_id=:member ORDER BY scope.link_id'''),dict(member=member.id)).mappings()]
 token=hashlib.sha256(json.dumps(state,sort_keys=True,default=str).encode()).hexdigest()
 return person,member,waiting,row,state,token


@retire_bp.route('/organisations/<int:organisation_id>/access-requests/<int:user_id>/<kind>',methods=['GET','POST'])
@home_administrator_required
def review_access(organisation_id,user_id,kind):
 if kind not in KINDS+('legacy',):abort(404)
 if request.method=='POST':db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
 home=owner_for(organisation_id,lock=request.method=='POST')
 if user_id==home.owner_user_id:abort(409,description='Home administrator authority is managed separately; it cannot be replaced through an access request.')
 person,member,waiting,row,state,token=target(organisation_id,user_id,kind,request.method=='POST')
 form=AccessForm()
 form.duties.choices=[(item.id,item.name) for item in Role.query.filter(Role.code.in_(STAFF_ROLE_CODES)).order_by(Role.id)]
 from app.models.retire_resident import RetirementResident
 form.residents.choices=[(item.id,item.reference+' — '+item.first_names+(' '+item.surname if item.surname else '')) for item in db.session.query(RetirementResident.id,RetirementResident.reference,RetirementResident.first_names,RetirementResident.surname).filter(RetirementResident.organisation_id==organisation_id).order_by(RetirementResident.reference)]
 effective_kind=(row['review_history'][-1].get('approved_relationship') if row and row.get('decision')=='approve' and row.get('review_history') else None) or kind
 active=Relationship.query.filter_by(membership_id=member.id,kind=effective_kind,withdrawn_at=None).first() if member and kind!='legacy' else None
 reconsider=bool((member and member.status in ('denied','disabled')) or (row and row.get('decision')=='decline'))
 representative_ready=scope_ready()
 ready=extended_ready()
 if request.method=='GET':
  form.version.data=token;form.kind.data='' if kind=='legacy' else effective_kind
  if active:
   form.duties.data=[a.role_id for a in Assignment.query.filter_by(relationship_id=active.id,withdrawn_at=None)] if effective_kind=='staff' else []
   if ready:form.residents.data=list(db.session.scalars(sql('SELECT resident_id FROM {schema}.retirement_resident_access_link WHERE organisation_id=:home AND relationship_id=:rel AND revoked_at IS NULL'),dict(home=organisation_id,rel=active.id)))
   if effective_kind=='family_representative' and representative_ready:
    scopes=list(db.session.execute(sql('''SELECT scope.capacity,scope.permissions FROM {schema}.retirement_representative_scope scope
     JOIN {schema}.retirement_resident_access_link link ON link.id=scope.link_id WHERE link.organisation_id=:home AND link.relationship_id=:rel AND link.revoked_at IS NULL ORDER BY link.id'''),dict(home=organisation_id,rel=active.id)).mappings())
    if scopes and all(item['capacity']==scopes[0]['capacity'] and sorted(item['permissions'])==sorted(scopes[0]['permissions']) for item in scopes):
     form.capacity.data=scopes[0]['capacity'];form.permissions.data=list(scopes[0]['permissions'])
 if request.method=='POST' and not ready:abort(503,description='Complete access review awaits approved migration 014. No permissions or records were changed.')
 if form.validate_on_submit():
  if form.version.data!=token:abort(409,description='This request or its authority changed. Reload before reviewing again.')
  selected=form.kind.data
  reason_text=(form.reason.data or '').strip() or ('Identity, purpose and authority verified; explicit administrator approval.' if form.decision.data=='approve' else 'Explicit administrator decline.')
  if active and selected!=effective_kind:
   form.kind.errors.append('Withdraw the existing granted relationship explicitly before replacing it. Other saved access is preserved.')
  if form.decision.data=='approve':
   if not form.recognise.data:form.recognise.errors.append('Verify the person and relationship before approval.')
   if reconsider and not form.acknowledge.data:form.acknowledge.errors.append('Explicit reconsideration is required.')
   if selected=='staff' and not form.duties.data:form.duties.errors.append('Select at least one assigned staff duty.')
   if selected=='resident' and len(form.residents.data)!=1:form.residents.errors.append('Select exactly one existing resident record.')
   if selected=='family_representative' and not form.residents.data:form.residents.errors.append('Select the resident records this representative is authorised to see.')
   if selected=='family_representative':
    if not representative_ready:form.permissions.errors.append('Representative permissions require separately approved migration 015. No access has been saved.')
    if not form.capacity.data:form.capacity.errors.append('Record the representative capacity and authority.')
    if not form.permissions.data:form.permissions.errors.append('Select the specific authorised resident information.')
   elif form.capacity.data or form.permissions.data:
    form.permissions.errors.append('Representative capacity and permissions apply only to Family / Representative.')
   if selected!='staff' and form.duties.data:form.duties.errors.append('Staff duties apply only to Staff relationships.')
   if selected not in ('resident','family_representative') and form.residents.data:form.residents.errors.append('Resident links apply only to Resident or Family / Representative relationships.')
  if not form.errors:
   try:
    now=utcnow()
    if waiting is None:
     waiting=Waiting(user_id=user_id,preferred_name=(person.name or 'AIT User '+str(user_id))[:200],discovery_consent=False,consent_updated_at=now,created_at=now,updated_at=now)
     db.session.add(waiting);db.session.flush()
    if row is None:
     # Only materialise a real legacy pending membership explicitly reviewed by
     # its owner. Never invent requests from names, sessions or a missing record.
     db.session.execute(sql('''INSERT INTO {schema}.retirement_join_request(waiting_user_id,organisation_id,relationship_kind,requested_at)
      VALUES(:waiting,:home,:kind,:requested) ON CONFLICT DO NOTHING'''),dict(waiting=waiting.id,home=organisation_id,kind=selected,requested=member.requested_at))
    active=Relationship.query.filter_by(membership_id=member.id,kind=selected,withdrawn_at=None).first() if member else None
    if form.decision.data=='decline' and active:abort(409,description='This relationship is already granted. Use its explicit withdrawal controls; declining a request cannot silently revoke saved access.')
    reason=json.dumps(dict(reason=reason_text,requested_relationship=kind,approved_relationship=selected,representative_capacity=form.capacity.data if selected=='family_representative' else None,permissions=form.permissions.data if selected=='family_representative' else [],resident_ids=form.residents.data if selected in ('resident','family_representative') else [],previous_membership=state['membership'],source_membership_id=member.id if member else None),default=str)
    if form.decision.data=='approve':
     if member is None:
      member=Member(organisation_id=organisation_id,user_id=user_id,status=None,requested_at=now,association_approved_at=now,association_approved_by_user_id=current_user.id)
      db.session.add(member);db.session.flush()
     else:
      if member.status in ('pending','denied','disabled'):
       member.status=None;member.requested_role_id=None;member.approved_role_id=None
      if member.association_approved_at is None:member.association_approved_at=now;member.association_approved_by_user_id=current_user.id
      member.reviewed_at=now;member.reviewed_by_user_id=current_user.id
      member.review_reason=((member.review_reason+'\n') if member.review_reason else '')+'Access request '+selected+' approved: '+reason_text
      db.session.flush()
     mutate(organisation_id,member.id,revision(member.id),'grant_relationship',kind=selected,reason=reason,commit=False)
     active=Relationship.query.filter_by(membership_id=member.id,kind=selected,withdrawn_at=None).one()
     if selected=='staff':
      assignments=Assignment.query.filter_by(relationship_id=active.id,withdrawn_at=None).all()
      for assignment in assignments:
       if assignment.role_id not in form.duties.data:mutate(organisation_id,member.id,revision(member.id),'withdraw_role',target=assignment.id,reason=reason_text,commit=False)
      for role_id in form.duties.data:mutate(organisation_id,member.id,revision(member.id),'grant_role',target=active.id,role_id=role_id,reason=reason,commit=False)
     if selected in ('resident','family_representative'):
      if selected=='family_representative':
       existing=list(db.session.execute(sql('''SELECT link.id,link.resident_id,scope.capacity,scope.permissions
        FROM {schema}.retirement_resident_access_link link LEFT JOIN {schema}.retirement_representative_scope scope ON scope.link_id=link.id
        WHERE link.organisation_id=:home AND link.relationship_id=:rel AND link.revoked_at IS NULL FOR UPDATE OF link'''),dict(home=organisation_id,rel=active.id)).mappings())
      else:
       existing=list(db.session.execute(sql('SELECT id,resident_id FROM {schema}.retirement_resident_access_link WHERE organisation_id=:home AND relationship_id=:rel AND revoked_at IS NULL FOR UPDATE'),dict(home=organisation_id,rel=active.id)).mappings())
      retained=set()
      for link in existing:
       same_scope=selected!='family_representative' or (link['capacity']==form.capacity.data and sorted(link['permissions'] or [])==sorted(set(form.permissions.data)))
       if link['resident_id'] not in form.residents.data or not same_scope:
        db.session.execute(sql('UPDATE {schema}.retirement_resident_access_link SET revoked_at=:now,revoked_by_user_id=:uid WHERE id=:id'),dict(now=now,uid=current_user.id,id=link['id']))
       else:retained.add(link['resident_id'])
      for resident_id in sorted(set(form.residents.data)):
       if resident_id not in retained:
        link_id=db.session.scalar(sql('INSERT INTO {schema}.retirement_resident_access_link(organisation_id,resident_id,relationship_id,granted_at,granted_by_user_id) VALUES(:home,:resident,:rel,:now,:uid) RETURNING id'),dict(home=organisation_id,resident=resident_id,rel=active.id,now=now,uid=current_user.id))
        if selected=='family_representative':
         db.session.execute(sql('INSERT INTO {schema}.retirement_representative_scope(link_id,capacity,permissions,recorded_at,recorded_by_user_id) VALUES(:link,:capacity,:permissions,:now,:uid)'),dict(link=link_id,capacity=form.capacity.data,permissions=sorted(set(form.permissions.data)),now=now,uid=current_user.id))
    elif member and member.status=='pending':
     # Declining one relationship request must not decline the user's other requests.
     member.reviewed_at=now;member.reviewed_by_user_id=current_user.id
     member.review_reason=((member.review_reason+'\n') if member.review_reason else '')+'Request '+selected+' declined: '+reason_text
    event=json.dumps(dict(requested_relationship=kind,approved_relationship=selected if form.decision.data=='approve' else None,representative_capacity=form.capacity.data if selected=='family_representative' else None,permissions=form.permissions.data if selected=='family_representative' else [],resident_ids=form.residents.data if selected in ('resident','family_representative') else [],identity_purpose_authority_verified=bool(form.recognise.data),decision=form.decision.data,actor_user_id=current_user.id,reviewed_at=now.isoformat(),reason=reason_text,previous_membership=state['membership']),default=str)
    db.session.execute(sql('''UPDATE {schema}.retirement_join_request SET decision=:decision,reviewed_at=:now,reviewed_by_user_id=:uid,
     revision=revision+1,review_history=review_history||jsonb_build_array(CAST(:event AS jsonb))
     WHERE waiting_user_id=:waiting AND organisation_id=:home AND relationship_kind=:kind'''),dict(decision=form.decision.data,now=now,uid=current_user.id,event=event,waiting=waiting.id,home=organisation_id,kind=selected if row is None else kind))
    db.session.commit();flash('Access decision saved successfully. No wallet or subscription was changed.','success')
    return redirect(url_for('retire_bp.access_requests',organisation_id=organisation_id))
   except (IntegrityError,OperationalError):
    db.session.rollback();abort(409,description='Conflicting access change. Reload before reviewing again; no partial permissions were saved.')
   except Exception:db.session.rollback();raise
 return render_template('program_retire/access_review.html',workspace_title='Review Access Request',organisation=home,person=person,form=form,extended_ready=ready,representative_ready=representative_ready,reconsider=reconsider)
