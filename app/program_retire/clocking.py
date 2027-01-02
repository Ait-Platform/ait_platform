"""Explicit server clocking and separate administrator-approved attendance corrections."""
import math
from datetime import datetime,date,time,timedelta,timezone
from flask import abort,flash,render_template,redirect,request,url_for
from flask_login import login_required,current_user
from flask_wtf import FlaskForm
from wtforms import BooleanField,DateField,DateTimeLocalField,DecimalField,HiddenField,IntegerField,SelectField,StringField
from wtforms.validators import DataRequired,InputRequired,Length,NumberRange,Optional
from sqlalchemy.exc import IntegrityError,OperationalError
from app.extensions import db
from app.models.retire import RetirementOrganisation as Home
from . import retire_bp,care_access as access,clock_data as data
from .home_access import home_administrator_required
from .payment_storage import sql

class PolicyForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    time_zone=StringField('Home IANA time zone',validators=[DataRequired(),Length(max=80)])
    gps_required=BooleanField('Require device-reported GPS proximity for Clock In and Clock Out')
    latitude=DecimalField('Home latitude',places=7,validators=[Optional(),NumberRange(min=-90,max=90)])
    longitude=DecimalField('Home longitude',places=7,validators=[Optional(),NumberRange(min=-180,max=180)])
    radius_m=IntegerField('Allowed radius (metres)',validators=[InputRequired(),NumberRange(min=10,max=10000)])
    max_accuracy_m=IntegerField('Maximum reported uncertainty (metres)',validators=[InputRequired(),NumberRange(min=1,max=1000)])
    tolerance_minutes=IntegerField('Shift discrepancy tolerance (minutes)',validators=[InputRequired(),NumberRange(min=0,max=240)])

class ClockForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    occurrence=SelectField('Scheduled shift',choices=[])
    latitude=HiddenField();longitude=HiddenField();accuracy=HiddenField()

class ShiftForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    staff_id=SelectField('Staff / professional',coerce=int,validators=[DataRequired()])
    duty=StringField('Shift / visit description',validators=[DataRequired(),Length(max=200)])
    first_due=DateTimeLocalField('First shift starts',format='%Y-%m-%dT%H:%M',validators=[DataRequired()])
    duration_minutes=IntegerField('Expected duration (minutes)',validators=[InputRequired(),NumberRange(min=1,max=1440)])
    frequency_unit=SelectField('Frequency',choices=[('once','Once'),('days','Every N days'),('weeks','Every N weeks'),('months','Every N calendar months')])
    frequency_value=IntegerField('N',default=1,validators=[InputRequired(),NumberRange(min=1,max=3650)])
    end_date=DateField('Last scheduled date (optional)',validators=[Optional()])

class CloseShiftForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    reason=StringField('Reason',validators=[DataRequired(),Length(max=1000)])
    confirm=BooleanField('Close this schedule; preserve past shifts and attendance',validators=[DataRequired()])

class CorrectionForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    effective_in=DateTimeLocalField('Approved actual start',format='%Y-%m-%dT%H:%M',validators=[DataRequired()])
    effective_out=DateTimeLocalField('Approved actual end',format='%Y-%m-%dT%H:%M',validators=[DataRequired()])
    reason=StringField('Verification and correction reason',validators=[DataRequired(),Length(max=1000)])
    confirm=BooleanField('I verified and approve this attendance correction; original evidence remains unchanged',validators=[DataRequired()])

def now():return db.session.scalar(sql('SELECT clock_timestamp()'))
def person_lock(uid):db.session.execute(sql('SELECT pg_advisory_xact_lock(718018,:uid)'),dict(uid=uid))
def conflict():db.session.rollback();abort(409,description='Attendance changed or this Save was already received. Reload; no partial change was retained.')
def safe_report(*args,**kwargs):
    try:return data.report(*args,**kwargs)
    except ValueError as error:abort(409,description=str(error))

def window():
    today=datetime.now(timezone.utc).date()
    from .care_data import dates
    return dates(request.args.get('from',today.replace(day=1).isoformat()),request.args.get('to',today.isoformat()))

def proximity(pol,form):
    if not pol['gps_required']:return dict(status='not_required',distance=None,accuracy=None)
    try:
        lat,lon,accuracy=map(float,(form.latitude.data,form.longitude.data,form.accuracy.data))
        if not all(math.isfinite(v) for v in (lat,lon,accuracy)) or not -90<=lat<=90 or not -180<=lon<=180 or not 0<=accuracy<=pol['max_accuracy_m']:raise ValueError()
        a,b=math.radians(float(pol['latitude'])),math.radians(lat)
        x=math.sin((b-a)/2)**2+math.cos(a)*math.cos(b)*math.sin(math.radians(lon-float(pol['longitude']))/2)**2
        distance=6371000*2*math.asin(math.sqrt(min(1,max(0,x))))
        if distance+accuracy>pol['radius_m']:raise ValueError()
        return dict(status='within_radius',distance=round(distance,2),accuracy=round(accuracy,2))
    except (ValueError,TypeError):abort(400,description='Reported location is unavailable, too uncertain or outside the permitted radius. No punch was saved. Obtain a fresh location or ask the operator to review an exception.')

@retire_bp.route('/organisations/<int:organisation_id>/staff/clocking/settings',methods=['GET','POST'])
@home_administrator_required
def clock_settings(organisation_id):
    data.require_ready();home=access.operator_home(organisation_id);pol=data.policy(organisation_id);state=access.version(pol);form=PolicyForm()
    if request.method=='GET':
        form.token.data=access.token(organisation_id,'clock_policy','home',state)
        for key in ('time_zone','gps_required','latitude','longitude','radius_m','max_accuracy_m','tolerance_minutes'):getattr(form,key).data=pol[key]
    if form.validate_on_submit():
        key=access.validate(form.token.data,organisation_id,'clock_policy','home',state)
        try:
            access.zone(form.time_zone.data)
            if (form.latitude.data is None)!=(form.longitude.data is None) or (form.gps_required.data and form.latitude.data is None):raise ValueError('Supply both home coordinates before enabling GPS proximity.')
            vals={k:getattr(form,k).data for k in ('time_zone','gps_required','latitude','longitude','radius_m','max_accuracy_m','tolerance_minutes')};vals.update(home=organisation_id,uid=current_user.id)
            db.session.execute(sql('''INSERT INTO {schema}.retirement_clock_policy(organisation_id,time_zone,gps_required,latitude,longitude,radius_m,max_accuracy_m,tolerance_minutes,updated_by_user_id)
             VALUES(:home,:time_zone,:gps_required,:latitude,:longitude,:radius_m,:max_accuracy_m,:tolerance_minutes,:uid)
             ON CONFLICT(organisation_id) DO UPDATE SET time_zone=EXCLUDED.time_zone,gps_required=EXCLUDED.gps_required,latitude=EXCLUDED.latitude,longitude=EXCLUDED.longitude,
             radius_m=EXCLUDED.radius_m,max_accuracy_m=EXCLUDED.max_accuracy_m,tolerance_minutes=EXCLUDED.tolerance_minutes,revision=retirement_clock_policy.revision+1,updated_by_user_id=EXCLUDED.updated_by_user_id'''),vals)
            access.audit(organisation_id,key,'clock_policy','home',dict(before=pol,after=data.policy(organisation_id)));db.session.commit();flash('Clocking settings saved. Existing punch evidence is unchanged.','success')
            return redirect(url_for('retire_bp.attendance',organisation_id=organisation_id))
        except ValueError as error:db.session.rollback();form.time_zone.errors.append(str(error))
        except (IntegrityError,OperationalError):conflict()
    return render_template('program_retire/clock_form.html',organisation=home,workspace_title='Clocking Settings',form=form,mode='settings',time_zone=pol['time_zone'])

@retire_bp.route('/organisations/<int:organisation_id>/staff/clocking',methods=['GET','POST'])
@login_required
def staff_clock(organisation_id):
    data.require_ready();staff=access.staff_for(organisation_id,lock=request.method=='POST')
    if request.method=='POST':person_lock(current_user.id)
    pol=data.policy(organisation_id);home=db.session.get(Home,organisation_id)
    opened=db.session.execute(sql('SELECT * FROM {schema}.retirement_staff_clock WHERE organisation_id=:home AND staff_id=:staff AND finalised_at IS NULL'+(' FOR UPDATE' if request.method=='POST' else '')),dict(home=organisation_id,staff=staff['id'])).mappings().one_or_none()
    action='out' if opened else 'in';state=access.version(dict(open=dict(opened) if opened else None,policy=pol));form=ClockForm()
    today=now().astimezone(access.zone(pol['time_zone'])).date();choices=data.occurrences(organisation_id,today-timedelta(days=1),today+timedelta(days=1),staff['id'])
    options={str(r['shift']['id'])+'|'+access.stamp(r['due']):r for r in choices if not r['shift']['closed_at']}
    form.occurrence.choices=[('','Unscheduled / no assigned shift')]+[(k,r['shift']['duty']+' - '+r['due'].astimezone(access.zone(pol['time_zone'])).strftime('%Y-%m-%d %H:%M')) for k,r in options.items()]
    if opened:form.occurrence.data=''
    if request.method=='GET':form.token.data=access.token(organisation_id,'clock_'+action,staff['id'],state)
    if form.validate_on_submit():
        if any(k in request.form for k in ('clocked_in_at','clocked_out_at','effective_in','effective_out','timestamp','staff_id','user_id')):abort(400,description='Clocking timestamps and identity are supplied by the server.')
        try:access.signer().loads(form.token.data,max_age=120)
        except Exception:abort(409,description='Clocking expired. Reload and obtain a fresh location before retrying.')
        key=access.validate(form.token.data,organisation_id,'clock_'+action,staff['id'],state);gps=proximity(pol,form)
        try:
            vals=dict(home=organisation_id,staff=staff['id'],uid=current_user.id,status=gps['status'],distance=gps['distance'],accuracy=gps['accuracy'],key=key)
            if opened:
                vals['id']=opened['id']
                db.session.execute(sql('UPDATE {schema}.retirement_staff_clock SET clocked_out_at=clock_timestamp(),out_proximity=:status,out_distance_m=:distance,out_accuracy_m=:accuracy WHERE organisation_id=:home AND staff_id=:staff AND user_id=:uid AND id=:id AND finalised_at IS NULL'),vals);clock_id=opened['id']
            else:
                stamp=now()
                if db.session.scalar(sql('''SELECT EXISTS(SELECT 1 FROM (SELECT DISTINCT ON(organisation_id,shift_id,scheduled_at) * FROM {schema}.retirement_clock_correction WHERE clock_id IS NULL ORDER BY organisation_id,shift_id,scheduled_at,id DESC) x WHERE user_id=:uid AND effective_in<=:stamp AND effective_out>:stamp)'''),dict(uid=current_user.id,stamp=stamp)):abort(409,description='An operator-attested interval already covers this time. Review that record before another punch.')
                selected=options.get(form.occurrence.data);shift=selected['shift']['id'] if selected else None;due=selected['due'] if selected else None
                if shift and db.session.scalar(sql('SELECT EXISTS(SELECT 1 FROM {schema}.retirement_clock_correction WHERE organisation_id=:home AND shift_id=:shift AND scheduled_at=:due AND clock_id IS NULL)'),dict(home=organisation_id,shift=shift,due=due)):abort(409,description='This shift already has operator-attested attendance. Retrieve it; do not create another attendance entry.')
                vals.update(name=staff['name'],kind=staff['professional_kind'],shift=shift,due=due,zone=pol['time_zone'],revision=pol['revision'],required=pol['gps_required'],radius=pol['radius_m'])
                clock_id=db.session.scalar(sql('''INSERT INTO {schema}.retirement_staff_clock(organisation_id,staff_id,user_id,staff_name,professional_kind,shift_id,scheduled_at,time_zone,policy_revision,gps_required,radius_m,in_proximity,in_distance_m,in_accuracy_m,capture_key)
                 VALUES(:home,:staff,:uid,:name,:kind,:shift,:due,:zone,:revision,:required,:radius,:status,:distance,:accuracy,:key) RETURNING id'''),vals)
            access.audit(organisation_id,key,'clock_'+action,clock_id,dict(staff_id=staff['id'],proximity=gps['status'],policy_revision=pol['revision']));db.session.commit();flash('Clock '+action+' saved using server time.','success')
            return redirect(url_for('retire_bp.staff_clock',organisation_id=organisation_id))
        except (IntegrityError,OperationalError):conflict()
    start,end=today.replace(day=1),today
    return render_template('program_retire/clock.html',organisation=home,workspace_title='Staff Clocking',staff=staff,form=form,opened=opened,action=action,gps_required=pol['gps_required'],report=safe_report(home,start,end,staff_id=staff['id']))

@retire_bp.get('/organisations/<int:organisation_id>/staff/attendance')
@home_administrator_required
def attendance(organisation_id):
    home=access.operator_home(organisation_id);available=data.ready();start,end=window()
    report=safe_report(home,start,end) if available else None
    shifts=data.shifts(organisation_id) if available else []
    return render_template('program_retire/attendance.html',organisation=home,workspace_title='Staff Attendance',report=report,start=start,end=end,available=available,shifts=shifts)

@retire_bp.route('/organisations/<int:organisation_id>/staff/shifts/add',methods=['GET','POST'])
@home_administrator_required
def shift_add(organisation_id):
    data.require_ready();home=access.operator_home(organisation_id);pol=data.policy(organisation_id);form=ShiftForm()
    source=None;source_id=request.args.get('duty_id',type=int)
    if request.args.get('duty_id') and (source_id is None or source_id<1):abort(400)
    if source_id:
        from .care_data import assignment
        source=assignment(organisation_id,source_id)
        if source['closed_at']:abort(409,description='The source duty is closed; retrieve its active replacement.')
    shift_zone=source['time_zone'] if source else pol['time_zone']
    form.staff_id.choices=[(0,'Select Staff')]+[(r['id'],r['name']) for r in db.session.execute(sql("SELECT s.id,s.name FROM {schema}.retirement_staff s JOIN {schema}.retirement_staff_profile p ON p.staff_id=s.id AND p.organisation_id=s.organisation_id WHERE s.organisation_id=:home AND s.status='Active' ORDER BY s.name,s.id"),dict(home=organisation_id)).mappings()]
    state=access.version(dict(policy=pol,source=source))
    if request.method=='GET':
        form.token.data=access.token(organisation_id,'add_shift','new',state)
        if source:
            form.staff_id.data=source['staff_id'];form.duty.data=source['duty'];form.first_due.data=source['first_due'].astimezone(access.zone(shift_zone)).replace(tzinfo=None)
            form.frequency_unit.data=source['frequency_unit'];form.frequency_value.data=source['frequency_value'];form.end_date.data=source['end_date']
    if form.validate_on_submit():
        key=access.validate(form.token.data,organisation_id,'add_shift','new',state)
        try:
            first=access.local_time(form.first_due.data,shift_zone)
            if source and form.staff_id.data!=source['staff_id']:raise ValueError('Keep the selected source staff member, or use Add Shift without a source duty.')
            if not 2000<=form.first_due.data.year<=2100 or (form.end_date.data and form.end_date.data<form.first_due.data.date()):raise ValueError('Select an ordered schedule in supported years 2000-2100.')
            shift_id=db.session.scalar(sql('''INSERT INTO {schema}.retirement_staff_shift(organisation_id,staff_id,source_assignment_id,duty,first_due,time_zone,duration_minutes,frequency_unit,frequency_value,end_date,created_by_user_id)
             VALUES(:home,:staff,:source,:duty,:first,:zone,:duration,:unit,:frequency,:end,:actor) RETURNING id'''),dict(home=organisation_id,staff=form.staff_id.data,source=source_id,duty=form.duty.data,first=first,zone=shift_zone,duration=form.duration_minutes.data,unit=form.frequency_unit.data,frequency=form.frequency_value.data,end=form.end_date.data,actor=current_user.id))
            access.audit(organisation_id,key,'add_shift',shift_id,dict(staff_id=form.staff_id.data));db.session.commit();flash('Shift schedule saved. No attendance or payment was generated.','success')
            return redirect(url_for('retire_bp.attendance',organisation_id=organisation_id))
        except ValueError as error:db.session.rollback();form.first_due.errors.append(str(error))
        except (IntegrityError,OperationalError):conflict()
    return render_template('program_retire/clock_form.html',organisation=home,workspace_title='Add Shift / Professional Visit',form=form,mode='shift',time_zone=shift_zone)

@retire_bp.route('/organisations/<int:organisation_id>/staff/shifts/<int:shift_id>/close',methods=['GET','POST'])
@home_administrator_required
def shift_close(organisation_id,shift_id):
    data.require_ready();home=access.operator_home(organisation_id);sh=next((s for s in data.shifts(organisation_id) if s['id']==shift_id),None)
    if not sh or sh['closed_at']:abort(404)
    form=CloseShiftForm();state=access.version(sh)
    if request.method=='GET':form.token.data=access.token(organisation_id,'close_shift',shift_id,state)
    if form.validate_on_submit():
        key=access.validate(form.token.data,organisation_id,'close_shift',shift_id,state)
        try:
            db.session.execute(sql('UPDATE {schema}.retirement_staff_shift SET closed_at=clock_timestamp(),closed_by_user_id=:uid,close_reason=:reason WHERE organisation_id=:home AND id=:id'),dict(home=organisation_id,id=shift_id,uid=current_user.id,reason=form.reason.data))
            access.audit(organisation_id,key,'close_shift',shift_id,dict(reason=form.reason.data));db.session.commit();flash('Schedule closed; earlier records remain. Add a replacement to amend future shifts.','success')
            return redirect(url_for('retire_bp.attendance',organisation_id=organisation_id))
        except (IntegrityError,OperationalError):conflict()
    return render_template('program_retire/clock_form.html',organisation=home,workspace_title='Close Shift Schedule',form=form,mode='close',time_zone=sh['time_zone'])

@retire_bp.route('/organisations/<int:organisation_id>/staff/attendance/<int:clock_id>/correct',methods=['GET','POST'])
@retire_bp.route('/organisations/<int:organisation_id>/staff/shifts/<int:shift_id>/correct',methods=['GET','POST'])
@home_administrator_required
def clock_correct(organisation_id,clock_id=None,shift_id=None):
    data.require_ready();home=access.operator_home(organisation_id);pol=data.policy(organisation_id);original=None;shift=None;due=None
    if clock_id:
        original=next((c for c in data.sessions(organisation_id) if c['id']==clock_id and c['id']>0),None)
        if not original:abort(404)
        staff_id=original['staff_id'];uid=original['user_id'];zone=original['time_zone'];state=access.version(original);target='clock:'+str(clock_id)
    else:
        shift=next((s for s in data.shifts(organisation_id) if s['id']==shift_id),None)
        if not shift:abort(404)
        try:due=datetime.fromisoformat(request.args.get('due',''))
        except ValueError:abort(400)
        due=access.require_occurrence(shift,due);staff_id=shift['staff_id'];zone=shift['time_zone']
        uid=db.session.scalar(sql('SELECT ait_user_id FROM {schema}.retirement_staff WHERE organisation_id=:home AND id=:id'),dict(home=organisation_id,id=staff_id))
        if not uid:abort(409,description='Link this staff record to its verified AIT account before attesting attendance.')
        if db.session.scalar(sql('SELECT EXISTS(SELECT 1 FROM {schema}.retirement_staff_clock WHERE organisation_id=:home AND shift_id=:shift AND scheduled_at=:due)'),dict(home=organisation_id,shift=shift_id,due=due)):abort(409,description='A punch already exists. Correct that original instead.')
        history=[dict(r) for r in db.session.execute(sql('SELECT * FROM {schema}.retirement_clock_correction WHERE organisation_id=:home AND shift_id=:shift AND scheduled_at=:due AND clock_id IS NULL ORDER BY id'),dict(home=organisation_id,shift=shift_id,due=due)).mappings()]
        state=access.version(dict(shift=shift,history=history));target='missed:'+str(shift_id)+':'+access.stamp(due)
    if request.method=='POST':person_lock(uid)
    form=CorrectionForm()
    if request.method=='GET':
        form.token.data=access.token(organisation_id,'clock_correction',target,state)
        if original:
            form.effective_in.data=original['effective_in'].astimezone(access.zone(zone)).replace(tzinfo=None,second=0,microsecond=0)
            if original['effective_out']:form.effective_out.data=original['effective_out'].astimezone(access.zone(zone)).replace(tzinfo=None,second=0,microsecond=0)
    if form.validate_on_submit():
        key=access.validate(form.token.data,organisation_id,'clock_correction',target,state)
        try:
            a,b=access.local_time(form.effective_in.data,zone),access.local_time(form.effective_out.data,zone)
            if b<=a or b>now() or a.year<2000:raise ValueError('Use verified past times with end after start.')
            if shift and not (due-timedelta(days=1)<=a<=due+timedelta(days=1)):raise ValueError('Approved start must correspond to this selected shift occurrence.')
            # Lock all attendance changes for this AIT identity across homes, but
            # return no other-home names or records through this workspace.
            clash=db.session.scalar(sql('''SELECT EXISTS(SELECT 1 FROM {schema}.retirement_staff_clock c
             LEFT JOIN LATERAL(SELECT effective_in,effective_out FROM {schema}.retirement_clock_correction x WHERE x.clock_id=c.id ORDER BY id DESC LIMIT 1) x ON true
             WHERE c.user_id=:uid AND c.id<>:id AND COALESCE(x.effective_in,c.clocked_in_at)<:b
             AND COALESCE(x.effective_out,c.clocked_out_at,'infinity'::timestamptz)>:a)'''),dict(uid=uid,id=clock_id or 0,a=a,b=b))
            manual=db.session.scalar(sql('''SELECT EXISTS(SELECT 1 FROM (SELECT DISTINCT ON(x.organisation_id,x.shift_id,x.scheduled_at) x.* FROM {schema}.retirement_clock_correction x WHERE x.clock_id IS NULL ORDER BY x.organisation_id,x.shift_id,x.scheduled_at,x.id DESC) x
             JOIN {schema}.retirement_staff s ON s.id=x.staff_id AND s.organisation_id=x.organisation_id
             WHERE x.user_id=:uid AND NOT(x.organisation_id=:home AND x.shift_id IS NOT DISTINCT FROM :shift AND x.scheduled_at IS NOT DISTINCT FROM :due)
              AND x.effective_in<:b AND x.effective_out>:a)'''),dict(uid=uid,home=organisation_id,shift=shift_id,due=due,a=a,b=b))
            if clash or manual:raise ValueError('Approved times overlap another attendance interval. Review the existing records first.')
            correction=db.session.scalar(sql('INSERT INTO {schema}.retirement_clock_correction(organisation_id,staff_id,clock_id,shift_id,scheduled_at,effective_in,effective_out,reason,approved_by_user_id,capture_key,user_id,staff_name,professional_kind) VALUES(:home,:staff,:clock,:shift,:due,:a,:b,:reason,:uid,:key,:staff_uid,:staff_name,:kind) RETURNING id'),dict(home=organisation_id,staff=staff_id,clock=clock_id,shift=shift_id,due=due,a=a,b=b,reason=form.reason.data,uid=current_user.id,key=key,staff_uid=uid,staff_name=original['staff_name'] if original else shift['staff_name'],kind=original['professional_kind'] if original else shift['professional_kind']))
            if original and original['finalised_at'] is None:
                db.session.execute(sql('UPDATE {schema}.retirement_staff_clock SET finalised_at=clock_timestamp() WHERE organisation_id=:home AND id=:id'),dict(home=organisation_id,id=clock_id))
            access.audit(organisation_id,key,'approve_clock_correction',correction,dict(clock_id=clock_id,shift_id=shift_id,staff_id=staff_id,reason=form.reason.data));db.session.commit();flash('Approved correction saved separately. Original punches and proximity evidence remain unchanged.','success')
            return redirect(url_for('retire_bp.attendance',organisation_id=organisation_id))
        except ValueError as error:db.session.rollback();form.effective_out.errors.append(str(error))
        except (IntegrityError,OperationalError):conflict()
    return render_template('program_retire/clock_form.html',organisation=home,workspace_title='Approve Attendance Correction',form=form,mode='correction',time_zone=zone,original=original,history=history if not clock_id else [])
