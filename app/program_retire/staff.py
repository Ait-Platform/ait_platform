"""Staff capture is separate from AIT identities, duties and access grants."""
import hashlib,json,uuid
from flask import abort,current_app,flash,g,redirect,render_template,request,url_for
from flask_login import current_user
from flask_wtf import FlaskForm
from itsdangerous import URLSafeTimedSerializer,BadSignature,SignatureExpired
from wtforms import BooleanField,HiddenField,IntegerField,SelectField,StringField
from wtforms.validators import DataRequired,Email,Length,NumberRange,Optional
from sqlalchemy.exc import IntegrityError
from app.extensions import db
from app.models.retire import utcnow
from . import retire_bp
from .authority import owner_for
from .home_access import home_administrator_required
from .payment_storage import sql
from .access_requests import extended_ready
from . import care_access as care


class StaffForm(FlaskForm):
 name=StringField('Staff Name',filters=[lambda value:' '.join(value.split()) if value else ''],validators=[DataRequired(),Length(max=200)])
 job_title=StringField('Job Title / Duties Description',validators=[Optional(),Length(max=150)])
 telephone=StringField('Telephone',validators=[Optional(),Length(max=50)])
 email=StringField('Email',validators=[Optional(),Email(),Length(max=254)])
 employment_type=SelectField('Employment',choices=list(care.EMPLOYMENT),default='full_time')
 professional_kind=SelectField('Professional type',choices=list(care.PROFESSIONS),default='none')
 professional_capacity=StringField('Professional capacity',validators=[Optional(),Length(max=150)])
 registration_number=StringField('Professional registration number (where applicable)',validators=[Optional(),Length(max=100)])
 verify_professional=BooleanField('I verified the professional capacity and credentials')
 revoke_verification=BooleanField('Withdraw professional verification')
 status=SelectField('Status',choices=[('Active','Active'),('Inactive','Inactive')],default='Active')
 version=HiddenField(validators=[DataRequired()]);capture_token=HiddenField()


def version(row):return hashlib.sha256(json.dumps(dict(row),sort_keys=True,default=str).encode()).hexdigest()


def serializer():return URLSafeTimedSerializer(current_app.secret_key,salt='rcm-staff-capture')


@retire_bp.get('/organisations/<int:organisation_id>/staff')
@home_administrator_required
def staff_register(organisation_id):
 ready=extended_ready()
 rows=[dict(row) for row in db.session.execute(sql('''SELECT s.id,s.name,s.job_title,s.ait_user_id,s.status,u.name AS registered_name FROM {schema}.retirement_staff s
  LEFT JOIN {schema}."user" u ON u.id=s.ait_user_id WHERE s.organisation_id=:home ORDER BY s.name,s.id'''),dict(home=organisation_id)).mappings()] if ready else []
 profile_ready=care.ready()
 profiles={row['staff_id']:dict(row) for row in db.session.execute(sql('SELECT * FROM {schema}.retirement_staff_profile WHERE organisation_id=:home'),dict(home=organisation_id)).mappings()} if profile_ready else {}
 for row in rows:row['profile']=profiles.get(row['id'])
 accounts=list(db.session.execute(sql('''SELECT DISTINCT u.id,u.name,m.id AS membership_id FROM {schema}.retirement_membership m
  JOIN {schema}."user" u ON u.id=m.user_id JOIN {schema}.retirement_relationship rel ON rel.membership_id=m.id
  WHERE m.organisation_id=:home AND rel.kind='staff' AND rel.withdrawn_at IS NULL ORDER BY u.name,u.id'''),dict(home=organisation_id)).mappings())
 return render_template('program_retire/staff.html',workspace_title='Staff Management',organisation=g.retirement_organisation,rows=rows,accounts=accounts,extended_ready=ready,profile_ready=profile_ready,form=None)


@retire_bp.route('/organisations/<int:organisation_id>/staff/capture',methods=['GET','POST'])
@retire_bp.route('/organisations/<int:organisation_id>/staff/<int:staff_id>',methods=['GET','POST'])
@home_administrator_required
def staff_capture(organisation_id,staff_id=None):
 if not extended_ready():abort(503,description='Staff storage is unavailable; existing records are retained.')
 home=care.operator_home(organisation_id)
 row=db.session.execute(sql('SELECT * FROM {schema}.retirement_staff WHERE id=:id AND organisation_id=:home'+(' FOR UPDATE' if request.method=='POST' else '')),dict(id=staff_id,home=organisation_id)).mappings().one_or_none() if staff_id else None
 if staff_id and row is None:abort(404)
 profile_ready=care.ready();profile=care.profile(organisation_id,staff_id,request.method=='POST') if staff_id else None
 state=version(dict(staff=dict(row),profile=profile)) if row else 'new'
 form=StaffForm();profile_fields=('employment_type','professional_kind','professional_capacity','registration_number')
 if request.method=='GET':
  if row:
   for key in ('name','job_title','telephone','email','status'):getattr(form,key).data=row[key]
   if profile:
    for key in profile_fields:getattr(form,key).data=profile[key]
   form.version.data=state
  else:
   form.version.data='new';form.capture_token.data=serializer().dumps(dict(user=current_user.id,home=organisation_id,key=str(uuid.uuid4())))
 if request.method=='POST' and 'ait_user_id' in request.form:abort(409,description='Reload Staff Capture. Account linking now requires the separate verified Staff Access form; existing links are preserved.')
 if request.method=='POST' and not profile_ready and any(key in request.form for key in profile_fields+('verify_professional','revoke_verification')):abort(503,description='Professional staff fields await approved migration 017. No supplied fields were discarded.')
 valid=form.validate_on_submit()
 if valid and form.verify_professional.data and (form.professional_kind.data=='none' or form.revoke_verification.data):form.verify_professional.errors.append('Select a professional capacity and either verify or withdraw verification.')
 if valid and not form.errors:
  try:
   if row:
    if form.version.data!=state:abort(409,description='This staff record/profile changed. Reload before saving.')
   else:
    if form.version.data!='new':abort(409)
    try:payload=serializer().loads(form.capture_token.data,max_age=3600)
    except (BadSignature,SignatureExpired):abort(409,description='This capture form expired. Reopen Add Staff.')
    if payload.get('user')!=current_user.id or payload.get('home')!=organisation_id:abort(403)
    previous=db.session.execute(sql('SELECT id FROM {schema}.retirement_staff WHERE capture_key=CAST(:key AS uuid) AND organisation_id=:home'),dict(key=payload['key'],home=organisation_id)).scalar_one_or_none()
    if previous:return redirect(url_for('retire_bp.staff_capture',organisation_id=organisation_id,staff_id=previous))
   values={key:getattr(form,key).data or None for key in ('name','job_title','telephone','email','status')};values.update(home=organisation_id,actor=current_user.id)
   before=dict(staff=dict(row) if row else None,profile=profile)
   if row:
    values['id']=staff_id
    db.session.execute(sql('''UPDATE {schema}.retirement_staff SET name=:name,job_title=:job_title,telephone=:telephone,email=:email,
      status=:status,revision=revision+1,updated_at=now(),updated_by_user_id=:actor WHERE id=:id AND organisation_id=:home'''),values)
   else:
    values['key']=payload['key']
    staff_id=db.session.scalar(sql('''INSERT INTO {schema}.retirement_staff(organisation_id,name,job_title,telephone,email,status,capture_key,created_by_user_id,updated_by_user_id)
      VALUES(:home,:name,:job_title,:telephone,:email,:status,CAST(:key AS uuid),:actor,:actor) RETURNING id'''),values)
   if profile_ready:
    changed=profile is None or any((profile.get(key) or '')!=(getattr(form,key).data or '') for key in ('professional_kind','professional_capacity','registration_number'))
    verified_at=profile['verified_at'] if profile and not changed else None;verifier=profile['verified_by_user_id'] if profile and not changed else None
    if form.revoke_verification.data:verified_at=None;verifier=None
    if form.verify_professional.data:verified_at=utcnow();verifier=current_user.id
    vals={key:getattr(form,key).data or None for key in profile_fields};vals.update(staff=staff_id,home=organisation_id,verified=verified_at,verifier=verifier)
    db.session.execute(sql('''INSERT INTO {schema}.retirement_staff_profile(staff_id,organisation_id,employment_type,professional_kind,professional_capacity,registration_number,verified_at,verified_by_user_id)
     VALUES(:staff,:home,:employment_type,:professional_kind,:professional_capacity,:registration_number,:verified,:verifier)
     ON CONFLICT(staff_id) DO UPDATE SET employment_type=EXCLUDED.employment_type,professional_kind=EXCLUDED.professional_kind,
      professional_capacity=EXCLUDED.professional_capacity,registration_number=EXCLUDED.registration_number,verified_at=EXCLUDED.verified_at,
      verified_by_user_id=EXCLUDED.verified_by_user_id,revision=retirement_staff_profile.revision+1'''),vals)
    care.audit(organisation_id,str(uuid.uuid4()),'save_staff_profile',staff_id,dict(before=before,profile=care.profile(organisation_id,staff_id)))
   db.session.commit();flash('Saved successfully. Account links and unrelated permissions are preserved.','success')
   return redirect(url_for('retire_bp.staff_register',organisation_id=organisation_id))
  except IntegrityError:db.session.rollback();abort(409,description='Conflicting staff Save. Retrieve the existing record; no partial change was retained.')
  except Exception:db.session.rollback();raise
 return render_template('program_retire/staff.html',workspace_title='Staff Management',organisation=home,extended_ready=True,profile_ready=profile_ready,profile=profile,form=form,rows=[],accounts=[])
