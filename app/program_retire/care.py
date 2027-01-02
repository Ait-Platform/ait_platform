"""Resident-specific duties, professional-only originals and separate operator actions."""
from datetime import date,datetime,time,timedelta,timezone
from uuid import uuid4
from flask import abort,flash,redirect,render_template,request,url_for
from flask_login import current_user,login_required
from flask_wtf import FlaskForm
from wtforms import BooleanField,DateField,DateTimeLocalField,HiddenField,IntegerField,SelectField,SelectMultipleField,StringField,TextAreaField
from wtforms.validators import DataRequired,Length,NumberRange,Optional
from sqlalchemy.exc import IntegrityError,OperationalError
from app.extensions import db
from app.models.retire import RetirementOrganisation as Home,utcnow
from . import retire_bp,care_access as access,care_data as data
from .home_access import home_administrator_required
from .payment_storage import sql


class AssignmentForm(FlaskForm):
    staff_id=SelectField('Staff / professional',coerce=int,validators=[DataRequired()])
    residents=SelectMultipleField('Assigned residents',coerce=int,validators=[DataRequired()])
    duty=StringField('Duty',validators=[DataRequired(),Length(max=200)])
    service_kind=SelectField('Service',choices=list(access.SERVICES),validators=[DataRequired()])
    can_document=BooleanField('Explicitly authorise professional documentation for these residents')
    first_due=DateTimeLocalField('First scheduled visit',format='%Y-%m-%dT%H:%M',validators=[DataRequired()])
    time_zone=StringField('IANA time zone',default='UTC',validators=[DataRequired(),Length(max=80)])
    frequency_unit=SelectField('Frequency',choices=[('once','One visit'),('days','Every N days'),('weeks','Every N weeks'),('months','Every N calendar months')])
    frequency_value=IntegerField('N',default=1,validators=[DataRequired(),NumberRange(min=1,max=3650)])
    end_date=DateField('End date (optional)',validators=[Optional()])
    token=HiddenField(validators=[DataRequired()])


class CloseForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    confirm=BooleanField('I confirm closure; earlier missed visits and originals remain recorded',validators=[DataRequired()])
    reason=StringField('Closure / amendment reason',validators=[DataRequired(),Length(max=1000)])


class VisitForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    actual_at=DateTimeLocalField('Actual visit date and time',format='%Y-%m-%dT%H:%M',validators=[DataRequired()])
    observations=TextAreaField('Observations — private',validators=[Optional(),Length(max=20000)])
    services=TextAreaField('Services provided — private',validators=[Optional(),Length(max=20000)])
    recommendations=TextAreaField('Recommendations — private',validators=[Optional(),Length(max=10000)])
    follow_up=TextAreaField('Follow-up requirements — private',validators=[Optional(),Length(max=10000)])
    follow_up_due=DateField('Next visit / follow-up date (operator-visible)',validators=[Optional()])
    share=BooleanField('I authorise the following recommendation for operator action')
    operator_recommendation=TextAreaField('Operator-authorised recommendation only',validators=[Optional(),Length(max=4000)])
    confirm=BooleanField('I confirm this actual service record and its privacy selections',validators=[DataRequired()])


class AddendumForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    text=TextAreaField('Private addendum / correction (original remains unchanged)',validators=[DataRequired(),Length(max=20000)])
    follow_up_state=SelectField('Follow-up status',choices=[('unchanged','No change'),('closed','Professional confirms follow-up completed'),('open','Follow-up remains open')])


class ActionForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    action_text=TextAreaField('Operational action taken',validators=[DataRequired(),Length(max=4000)])
    status=SelectField('Operator action status',choices=[('open','Open'),('in_progress','In progress'),('resolved','Operator action completed')])
    next_action_date=DateField('Next operator action date',validators=[Optional()])
    confirm=BooleanField('This is an operational action, not a confidential clinical or social work note',validators=[DataRequired()])


def window():
    today=utcnow().date();first=today.replace(day=1)
    return data.dates(request.args.get('from',first.isoformat()),request.args.get('to',today.isoformat()))


def due_value():
    try:due=datetime.fromisoformat(request.args.get('due',''))
    except ValueError:abort(400,description='Select a saved duty occurrence.')
    if due.tzinfo is None:abort(400)
    return due.astimezone(timezone.utc)


def failure():
    db.session.rollback();abort(409,description='Conflicting or repeated Save. Retrieve the original record; no partial change was retained.')


@retire_bp.route('/organisations/<int:organisation_id>/care/assignments/add',methods=['GET','POST'])
@home_administrator_required
def care_assignment_add(organisation_id):
    access.require_ready();home=access.operator_home(organisation_id);form=AssignmentForm()
    staff=list(db.session.execute(sql("SELECT s.id,s.name,p.professional_kind FROM {schema}.retirement_staff s JOIN {schema}.retirement_staff_profile p ON p.staff_id=s.id AND p.organisation_id=s.organisation_id WHERE s.organisation_id=:home AND s.status='Active' ORDER BY s.name,s.id"),dict(home=organisation_id)).mappings())
    form.staff_id.choices=[(0,'Select Staff')]+[(s['id'],s['name']+' - '+dict(access.PROFESSIONS)[s['professional_kind']]) for s in staff]
    form.residents.choices=[(r['id'],r['reference']+' - '+r['name']) for r in db.session.execute(sql("SELECT id,reference,trim(first_names||' '||COALESCE(surname,'')) AS name FROM {schema}.retirement_resident WHERE organisation_id=:home ORDER BY reference"),dict(home=organisation_id)).mappings()]
    if request.method=='GET':
        form.token.data=access.token(organisation_id,'add_assignment','new')
        form.first_due.data=utcnow().replace(tzinfo=None,second=0,microsecond=0)
        if request.args.get('staff_id',type=int) in dict(form.staff_id.choices):form.staff_id.data=request.args.get('staff_id',type=int)
        follow=request.args.get('follow_up_visit',type=int)
        if follow:
            visit=data.visit(organisation_id,follow);old=data.assignment(organisation_id,visit['assignment_id'])
            form.staff_id.data=old['staff_id'];form.residents.data=[old['resident_id']];form.service_kind.data=old['service_kind'];form.can_document.data=old['can_document']
            form.duty.data='Follow-up service';form.time_zone.data=old['time_zone']
            if visit['follow_up_due']:form.first_due.data=datetime.combine(visit['follow_up_due'],old['first_due'].astimezone(access.zone(old['time_zone'])).time().replace(tzinfo=None))
    if form.validate_on_submit():
        key=access.validate(form.token.data,organisation_id,'add_assignment','new')
        try:
            first=access.local_time(form.first_due.data,form.time_zone.data)
            if not 2000<=form.first_due.data.year<=2100:raise ValueError('Choose a supported schedule year.')
            if form.end_date.data and form.end_date.data<form.first_due.data.date():raise ValueError('End date cannot precede the first scheduled visit.')
            profile=access.profile(organisation_id,form.staff_id.data,True)
            expected={'nurse':'nursing','social_worker':'social_work','other':'professional'}
            if form.can_document.data and (not profile or not profile['verified_at'] or expected.get(profile['professional_kind'])!=form.service_kind.data):raise ValueError('Professional documentation requires verified matching capacity. Staff roles alone do not grant clinical access.')
            ids=[]
            for resident_id in sorted(set(form.residents.data)):
                duplicate=db.session.scalar(sql('SELECT count(*) FROM {schema}.retirement_care_assignment WHERE organisation_id=:home AND staff_id=:staff AND resident_id=:resident AND duty=:duty AND first_due=:first AND closed_at IS NULL'),dict(home=organisation_id,staff=form.staff_id.data,resident=resident_id,duty=form.duty.data,first=first))
                if duplicate:raise ValueError('This resident duty/schedule is already captured. Retrieve the existing assignment.')
                ids.append(db.session.scalar(sql('''INSERT INTO {schema}.retirement_care_assignment(organisation_id,staff_id,resident_id,duty,service_kind,can_document,first_due,time_zone,frequency_unit,frequency_value,end_date,created_by_user_id)
                 VALUES(:home,:staff,:resident,:duty,:service,:document,:first,:zone,:unit,:frequency,:end,:actor) RETURNING id'''),dict(home=organisation_id,staff=form.staff_id.data,resident=resident_id,duty=form.duty.data,service=form.service_kind.data,document=form.can_document.data,first=first,zone=form.time_zone.data,unit=form.frequency_unit.data,frequency=form.frequency_value.data,end=form.end_date.data,actor=current_user.id)))
            access.audit(organisation_id,key,'assign_resident_duties','batch:'+key,dict(assignment_ids=ids,staff_id=form.staff_id.data,resident_ids=sorted(set(form.residents.data))))
            db.session.commit();flash('Duties and configurable schedule saved. No service completion was generated.','success')
            return redirect(url_for('retire_bp.care_monitor',organisation_id=organisation_id))
        except ValueError as error:db.session.rollback();form.duty.errors.append(str(error))
        except (IntegrityError,OperationalError):failure()
        except Exception:db.session.rollback();raise
    return render_template('program_retire/care_form.html',workspace_title='Assign Resident Duties',organisation=home,form=form,mode='assignment')


@retire_bp.route('/organisations/<int:organisation_id>/care/assignments/<int:assignment_id>/close',methods=['GET','POST'])
@home_administrator_required
def care_assignment_close(organisation_id,assignment_id):
    access.require_ready();home=access.operator_home(organisation_id);duty=data.assignment(organisation_id,assignment_id,lock=request.method=='POST')
    if duty['closed_at']:abort(409,description='This assignment is already closed; its history remains available.')
    form=CloseForm();state=access.version(duty)
    if request.method=='GET':form.token.data=access.token(organisation_id,'close_assignment',assignment_id,state)
    if form.validate_on_submit():
        key=access.validate(form.token.data,organisation_id,'close_assignment',assignment_id,state)
        try:
            db.session.execute(sql('UPDATE {schema}.retirement_care_assignment SET closed_at=:now,closed_by_user_id=:uid,close_reason=:reason WHERE organisation_id=:home AND id=:id'),dict(now=utcnow(),uid=current_user.id,reason=form.reason.data,home=organisation_id,id=assignment_id))
            access.audit(organisation_id,key,'close_assignment',assignment_id,dict(reason=form.reason.data));db.session.commit();flash('Assignment closed. Earlier visits, missed occurrences and original records remain. Create an amended assignment separately.','success')
            return redirect(url_for('retire_bp.care_monitor',organisation_id=organisation_id))
        except (IntegrityError,OperationalError):failure()
        except Exception:db.session.rollback();raise
    return render_template('program_retire/care_form.html',workspace_title='Close / Amend Duty',organisation=home,form=form,mode='close')


@retire_bp.get('/organisations/<int:organisation_id>/staff/duties')
@login_required
def staff_duties(organisation_id):
    mode=request.args.get('view','duties')
    if mode not in ('duties','schedule','completed'):abort(404)
    access.require_ready();staff=access.staff_for(organisation_id);home=db.session.get(Home,organisation_id);start,end=window()
    try:rows=data.register(organisation_id,start,end,staff['id'])
    except ValueError as error:abort(409,description=str(error))
    if mode=='completed':rows=[r for r in rows if r['visit'] and r['completed_in_period']]
    elif mode=='duties':rows=[r for r in rows if r['status']!='Completed']
    return render_template('program_retire/care_register.html',workspace_title='Staff Dashboard',organisation=home,rows=rows,start=start,end=end,operator=False,view=mode)


@retire_bp.get('/organisations/<int:organisation_id>/care')
@home_administrator_required
def care_monitor(organisation_id):
    home=access.operator_home(organisation_id);available=access.ready();start,end=window();rows=[]
    if available:
        try:rows=data.register(organisation_id,start,end,request.args.get('staff_id',type=int))
        except ValueError as error:abort(409,description=str(error))
    return render_template('program_retire/care_register.html',workspace_title='Care & Wellbeing',organisation=home,rows=rows,start=start,end=end,operator=True,available=available,view='monitor')


@retire_bp.route('/organisations/<int:organisation_id>/care/assignments/<int:assignment_id>/record',methods=['GET','POST'])
@login_required
def care_record(organisation_id,assignment_id):
    access.require_ready();staff=access.staff_for(organisation_id,lock=request.method=='POST');duty=data.assignment(organisation_id,assignment_id,staff['id'],request.method=='POST')
    if duty['closed_at']:abort(403)
    if duty['can_document']:
        staff=access.staff_for(organisation_id,clinical=True)
        if {'nurse':'nursing','social_worker':'social_work','other':'professional'}.get(staff['professional_kind'])!=duty['service_kind']:abort(403)
    due=access.require_occurrence(duty,due_value());target=str(assignment_id)+':'+access.stamp(due);state=access.version(duty)
    if db.session.scalar(sql('SELECT count(*) FROM {schema}.retirement_care_visit WHERE organisation_id=:home AND assignment_id=:id AND scheduled_at=:due'),dict(home=organisation_id,id=assignment_id,due=due)):abort(409,description='This encounter is already saved. Retrieve the original and append an addendum; do not recapture it.')
    resident=db.session.execute(sql("SELECT reference,trim(first_names||' '||COALESCE(surname,'')) AS name FROM {schema}.retirement_resident WHERE id=:id AND organisation_id=:home"),dict(id=duty['resident_id'],home=organisation_id)).mappings().one()
    form=VisitForm()
    if request.method=='GET':form.token.data=access.token(organisation_id,'record_visit',target,state);form.actual_at.data=utcnow().astimezone(access.zone(duty['time_zone'])).replace(tzinfo=None,second=0,microsecond=0)
    if any(k in request.form for k in ('resident_id','staff_id','professional_user_id')):abort(400)
    if form.validate_on_submit():
        key=access.validate(form.token.data,organisation_id,'record_visit',target,state)
        try:
            actual=access.local_time(form.actual_at.data,duty['time_zone'])
            if actual>utcnow():raise ValueError('An actual service cannot be in the future.')
            if form.actual_at.data.date()<duty['first_due'].astimezone(access.zone(duty['time_zone'])).date():raise ValueError('Actual date cannot precede this resident assignment.')
            if duty['end_date'] and form.actual_at.data.date()>duty['end_date']:raise ValueError('Actual date is outside this assignment; ask the operator to review the schedule.')
            private=None;shared=None
            if duty['can_document']:
                if not (form.services.data or '').strip():raise ValueError('Record the services actually provided.')
                if form.follow_up_due.data and form.follow_up_due.data<form.actual_at.data.date():raise ValueError('Follow-up date cannot precede the actual visit.')
                if form.share.data and not (form.operator_recommendation.data or '').strip():raise ValueError('Enter the operational recommendation you explicitly authorise for the operator.')
                if not form.share.data and (form.operator_recommendation.data or '').strip():raise ValueError('Confirm sharing or clear the operator recommendation.')
                shared=form.operator_recommendation.data.strip() if form.share.data else None
                fields={k:getattr(form,k).data or '' for k in ('observations','services','recommendations','follow_up')}
                fields['_context']=dict(assignment=assignment_id,due=access.stamp(due),actual=access.stamp(actual))
                private=access.protect(organisation_id,duty['resident_id'],staff['id'],fields)
            elif any(getattr(form,k).data for k in ('observations','services','recommendations','follow_up','operator_recommendation','follow_up_due','share')):raise ValueError('This general duty does not authorise clinical documentation.')
            visit_id=db.session.scalar(sql('''INSERT INTO {schema}.retirement_care_visit(organisation_id,resident_id,staff_id,assignment_id,scheduled_at,actual_at,professional_user_id,professional_name,
             professional_capacity,registration_number,service_kind,clinical,private_payload,operator_recommendation,follow_up_due,capture_key)
             VALUES(:home,:resident,:staff,:assignment,:scheduled,:actual,:uid,:name,:capacity,:registration,:service,:clinical,:private,:shared,:followup,:key) RETURNING id'''),dict(home=organisation_id,resident=duty['resident_id'],staff=staff['id'],assignment=assignment_id,scheduled=due,actual=actual,uid=current_user.id,name=(current_user.name or staff['name'])[:200],capacity=staff['professional_capacity'],registration=staff['registration_number'],service=duty['service_kind'],clinical=duty['can_document'],private=private,shared=shared,followup=form.follow_up_due.data if duty['can_document'] else None,key=key))
            access.audit(organisation_id,key,'record_visit',visit_id,dict(assignment_id=assignment_id,resident_id=duty['resident_id'],staff_id=staff['id'],scheduled=access.stamp(due),actual=access.stamp(actual),clinical=duty['can_document'],operator_sharing=bool(shared)))
            db.session.commit();flash('Visit saved. Private originals are retained; only explicitly shared recommendations are visible to the operator.','success')
            return redirect(url_for('retire_bp.staff_duties',organisation_id=organisation_id,view='completed'))
        except ValueError as error:db.session.rollback();form.actual_at.errors.append(str(error))
        except (IntegrityError,OperationalError):failure()
        except Exception:db.session.rollback();raise
    return render_template('program_retire/care_form.html',workspace_title='Record Actual Visit',organisation=db.session.get(Home,organisation_id),form=form,mode='visit',duty=duty,resident=resident,staff=staff)


@retire_bp.route('/organisations/<int:organisation_id>/care/visits/<int:visit_id>/private',methods=['GET','POST'])
@login_required
def care_private(organisation_id,visit_id):
    staff=access.staff_for(organisation_id,clinical=True,lock=True);visit=data.visit(organisation_id,visit_id,staff['id'])
    if not visit['clinical'] or visit['professional_user_id']!=current_user.id:abort(403)
    form=AddendumForm();state=access.version(visit)
    if request.method=='GET':form.token.data=access.token(organisation_id,'addendum',visit_id,state)
    if form.validate_on_submit():
        key=access.validate(form.token.data,organisation_id,'addendum',visit_id,state)
        try:
            closed=None if form.follow_up_state.data=='unchanged' else form.follow_up_state.data=='closed'
            payload=access.protect(organisation_id,visit['resident_id'],staff['id'],dict(text=form.text.data,visit=visit_id))
            db.session.execute(sql('INSERT INTO {schema}.retirement_care_addendum(organisation_id,resident_id,staff_id,visit_id,author_user_id,private_payload,follow_up_closed,capture_key) VALUES(:home,:resident,:staff,:visit,:uid,:payload,:closed,:key)'),dict(home=organisation_id,resident=visit['resident_id'],staff=staff['id'],visit=visit_id,uid=current_user.id,payload=payload,closed=closed,key=key))
            access.audit(organisation_id,key,'private_addendum',visit_id,dict(follow_up_closed=closed));db.session.commit();flash('Addendum saved; the original is unchanged.','success')
            return redirect(url_for('retire_bp.care_private',organisation_id=organisation_id,visit_id=visit_id))
        except (IntegrityError,OperationalError):failure()
        except Exception:db.session.rollback();raise
    cipher=db.session.scalar(sql('SELECT private_payload FROM {schema}.retirement_care_visit WHERE organisation_id=:home AND id=:id'),dict(home=organisation_id,id=visit_id))
    private=access.reveal(cipher,organisation_id,visit['resident_id'],staff['id'])
    if private.get('_context')!=dict(assignment=visit['assignment_id'],due=access.stamp(visit['scheduled_at']),actual=access.stamp(visit['actual_at'])):abort(503,description='Private record context could not be verified; the original is preserved.')
    addenda=[]
    for row in db.session.execute(sql('SELECT private_payload,recorded_at FROM {schema}.retirement_care_addendum WHERE organisation_id=:home AND visit_id=:id AND author_user_id=:uid ORDER BY id'),dict(home=organisation_id,id=visit_id,uid=current_user.id)).mappings():
        value=access.reveal(row['private_payload'],organisation_id,visit['resident_id'],staff['id'])
        if value.get('visit')!=visit_id:abort(503)
        addenda.append(dict(text=value['text'],recorded_at=row['recorded_at']))
    # Fail closed if the confidential-read audit cannot be retained. No narrative
    # or ciphertext is copied into this security record.
    try:access.audit(organisation_id,str(uuid4()),'read_private',visit_id,dict(resident_id=visit['resident_id'],staff_id=staff['id']));db.session.commit()
    except Exception:db.session.rollback();abort(503,description='Private access audit could not be retained. No record is displayed.')
    return render_template('program_retire/care_private.html',workspace_title='Private Professional Record',organisation=db.session.get(Home,organisation_id),form=form,visit=visit,private=private,addenda=addenda)


@retire_bp.route('/organisations/<int:organisation_id>/care/assignments/<int:assignment_id>/action',methods=['GET','POST'])
@home_administrator_required
def care_action(organisation_id,assignment_id):
    access.require_ready();home=access.operator_home(organisation_id);duty=data.assignment(organisation_id,assignment_id,lock=request.method=='POST');due=access.require_occurrence(duty,due_value())
    visit=next((r for r in data.visits(organisation_id) if r['assignment_id']==assignment_id and r['scheduled_at']==due),None)
    previous=[r for r in data.action_rows(organisation_id) if r['assignment_id']==assignment_id and r['scheduled_at']==due]
    target=str(assignment_id)+':'+access.stamp(due);state=access.version(dict(visit=visit,actions=previous,assignment=duty));form=ActionForm()
    if request.method=='GET':form.token.data=access.token(organisation_id,'operator_action',target,state)
    if form.validate_on_submit():
        key=access.validate(form.token.data,organisation_id,'operator_action',target,state)
        try:
            action_id=db.session.scalar(sql('''INSERT INTO {schema}.retirement_care_action(organisation_id,resident_id,staff_id,visit_id,assignment_id,scheduled_at,action_text,status,next_action_date,actor_user_id,capture_key)
             VALUES(:home,:resident,:staff,:visit,:assignment,:due,:text,:status,:next,:uid,:key) RETURNING id'''),dict(home=organisation_id,resident=duty['resident_id'],staff=duty['staff_id'],visit=visit['id'] if visit else None,assignment=assignment_id,due=due,text=form.action_text.data,status=form.status.data,next=form.next_action_date.data,uid=current_user.id,key=key))
            access.audit(organisation_id,key,'operator_action',action_id,dict(assignment_id=assignment_id,visit_id=visit['id'] if visit else None,status=form.status.data));db.session.commit();flash('Operator action recorded separately. Professional originals and service completion remain unchanged.','success')
            return redirect(url_for('retire_bp.care_monitor',organisation_id=organisation_id))
        except (IntegrityError,OperationalError):failure()
        except Exception:db.session.rollback();raise
    return render_template('program_retire/care_form.html',workspace_title='Operator Action',organisation=home,form=form,mode='action',visit=visit,actions=previous)
