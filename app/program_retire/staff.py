"""Staff capture is separate from AIT identities, duties and access grants."""
import hashlib,json,uuid
from flask import abort,current_app,flash,g,redirect,render_template,request,url_for
from flask_login import current_user
from flask_wtf import FlaskForm
from itsdangerous import URLSafeTimedSerializer,BadSignature,SignatureExpired
from wtforms import HiddenField,IntegerField,SelectField,StringField
from wtforms.validators import DataRequired,Email,Length,NumberRange,Optional
from sqlalchemy.exc import IntegrityError
from app.extensions import db
from . import retire_bp
from .authority import owner_for
from .home_access import home_administrator_required
from .payment_storage import sql
from .access_requests import extended_ready


class StaffForm(FlaskForm):
 name=StringField('Staff Name',filters=[lambda value:' '.join(value.split()) if value else ''],validators=[DataRequired(),Length(max=200)])
 job_title=StringField('Job Title / Duties Description',validators=[Optional(),Length(max=150)])
 telephone=StringField('Telephone',validators=[Optional(),Length(max=50)])
 email=StringField('Email',validators=[Optional(),Email(),Length(max=254)])
 ait_user_id=IntegerField('Registered AIT User ID (optional)',validators=[Optional(),NumberRange(min=1)])
 status=SelectField('Status',choices=[('Active','Active'),('Inactive','Inactive')],default='Active')
 version=HiddenField(validators=[DataRequired()]);capture_token=HiddenField()


def version(row):return hashlib.sha256(json.dumps(dict(row),sort_keys=True,default=str).encode()).hexdigest()


def serializer():return URLSafeTimedSerializer(current_app.secret_key,salt='rcm-staff-capture')


@retire_bp.get('/organisations/<int:organisation_id>/staff')
@home_administrator_required
def staff_register(organisation_id):
 ready=extended_ready()
 rows=list(db.session.execute(sql('''SELECT s.id,s.name,s.job_title,s.ait_user_id,s.status,u.name AS registered_name FROM {schema}.retirement_staff s
  LEFT JOIN {schema}."user" u ON u.id=s.ait_user_id WHERE s.organisation_id=:home ORDER BY s.name,s.id'''),dict(home=organisation_id)).mappings()) if ready else []
 accounts=list(db.session.execute(sql('''SELECT DISTINCT u.id,u.name,m.id AS membership_id FROM {schema}.retirement_membership m
  JOIN {schema}."user" u ON u.id=m.user_id JOIN {schema}.retirement_relationship rel ON rel.membership_id=m.id
  WHERE m.organisation_id=:home AND rel.kind='staff' AND rel.withdrawn_at IS NULL ORDER BY u.name,u.id'''),dict(home=organisation_id)).mappings())
 return render_template('program_retire/staff.html',workspace_title='Staff Management',organisation=g.retirement_organisation,rows=rows,accounts=accounts,extended_ready=ready,form=None)


@retire_bp.route('/organisations/<int:organisation_id>/staff/capture',methods=['GET','POST'])
@retire_bp.route('/organisations/<int:organisation_id>/staff/<int:staff_id>',methods=['GET','POST'])
@home_administrator_required
def staff_capture(organisation_id,staff_id=None):
 if not extended_ready():abort(503,description='Staff capture awaits approved migration 014. Existing accounts and permissions are unchanged.')
 if request.method=='POST':db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
 home=owner_for(organisation_id,lock=request.method=='POST')
 row=db.session.execute(sql('SELECT * FROM {schema}.retirement_staff WHERE id=:id AND organisation_id=:home'+(' FOR UPDATE' if request.method=='POST' else '')),dict(id=staff_id,home=organisation_id)).mappings().one_or_none() if staff_id else None
 if staff_id and row is None:abort(404)
 form=StaffForm()
 if request.method=='GET':
  if row:
   for key in ('name','job_title','telephone','email','ait_user_id','status'):getattr(form,key).data=row[key]
   form.version.data=version(row)
  else:
   form.version.data='new';form.capture_token.data=serializer().dumps(dict(user=current_user.id,home=organisation_id,key=str(uuid.uuid4())))
 if form.validate_on_submit():
  try:
   if row:
    if form.version.data!=version(row):abort(409,description='This staff record changed. Reload before saving.')
   else:
    if form.version.data!='new':abort(409)
    try:payload=serializer().loads(form.capture_token.data,max_age=3600)
    except (BadSignature,SignatureExpired):abort(409,description='This capture form expired. Reopen Add Staff.')
    if payload.get('user')!=current_user.id or payload.get('home')!=organisation_id:abort(403)
    previous=db.session.execute(sql('SELECT id FROM {schema}.retirement_staff WHERE capture_key=CAST(:key AS uuid) AND organisation_id=:home'),dict(key=payload['key'],home=organisation_id)).scalar_one_or_none()
    if previous:return redirect(url_for('retire_bp.staff_capture',organisation_id=organisation_id,staff_id=previous))
   linked=True
   if form.ait_user_id.data:
    linked=db.session.scalar(sql('''SELECT EXISTS(SELECT 1 FROM {schema}.retirement_membership WHERE organisation_id=:home AND user_id=:uid)
     OR EXISTS(SELECT 1 FROM {schema}.retirement_join_request r JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id
       WHERE r.organisation_id=:home AND w.user_id=:uid AND r.relationship_kind='staff')
     OR EXISTS(SELECT 1 FROM {schema}.retirement_organisation WHERE id=:home AND owner_user_id=:uid)'''),dict(home=organisation_id,uid=form.ait_user_id.data))
    if not linked:form.ait_user_id.errors.append('Ask this registered user to submit a Staff request for this home before linking. Unrelated AIT identities are not listed or disclosed.')
   if linked:
    values={key:getattr(form,key).data or None for key in ('name','job_title','telephone','email','ait_user_id','status')};values.update(home=organisation_id,actor=current_user.id)
    if row:
     values['id']=staff_id
     db.session.execute(sql('''UPDATE {schema}.retirement_staff SET name=:name,job_title=:job_title,telephone=:telephone,email=:email,
      ait_user_id=:ait_user_id,status=:status,revision=revision+1,updated_at=now(),updated_by_user_id=:actor WHERE id=:id AND organisation_id=:home'''),values)
    else:
     values['key']=payload['key']
     db.session.execute(sql('''INSERT INTO {schema}.retirement_staff(organisation_id,name,job_title,telephone,email,ait_user_id,status,capture_key,created_by_user_id,updated_by_user_id)
      VALUES(:home,:name,:job_title,:telephone,:email,:ait_user_id,:status,CAST(:key AS uuid),:actor,:actor)'''),values)
    db.session.commit();flash('Saved successfully. Linking a staff record does not grant system access.','success')
    return redirect(url_for('retire_bp.staff_register',organisation_id=organisation_id))
  except IntegrityError:db.session.rollback();abort(409,description='This AIT user is already linked to a staff record in this home, or this capture was already saved. Retrieve the existing record.')
  except Exception:db.session.rollback();raise
 return render_template('program_retire/staff.html',workspace_title='Staff Management',organisation=home,extended_ready=True,form=form,rows=[],accounts=[])
