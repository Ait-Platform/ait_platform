"""Permanent home-owned resident register. Expected contributions are not payments."""
import re
from decimal import Decimal
from flask import abort,flash,g,redirect,render_template,request,url_for
from flask_login import current_user
from flask_wtf import FlaskForm
from sqlalchemy.exc import IntegrityError,OperationalError
from sqlalchemy import and_,or_,false
from wtforms import BooleanField,DateField,HiddenField,IntegerField,SelectField,StringField
from wtforms.validators import DataRequired,Length,NumberRange,Optional
from cryptography.fernet import InvalidToken
from app.extensions import db
from app.franchise_crypto import encrypt_private,decrypt_private,ProfileProtectionError
from app.models.retire import utcnow
from app.models.retire_resident import RetirementResident as Resident,RetirementResidentOutputEmail as EmailReceipt
from . import retire_bp
from .payment_storage import sql,SCHEMA
from .resident_access import resident_access
from .resident_identity import age_on,demographic_key,normal_identity,normal_name,protected_digest,sa_identity,today

STATUSES=('Active','Inactive','Discharged','Deceased')
SEXES=('Female','Male','Other','Not stated')


class ResidentForm(FlaskForm):
    first_names=StringField('First Names',filters=[normal_name],validators=[DataRequired(),Length(max=200)])
    surname=StringField('Surname',filters=[normal_name],validators=[DataRequired(),Length(max=200)])
    identity_kind=SelectField('Identity Document',choices=[('none','Not available'),('sa_id','South African ID'),('passport','Passport')])
    identity_number=StringField('ID / Passport Number',validators=[Optional(),Length(max=100)])
    date_of_birth=DateField('Date of Birth',validators=[Optional()])
    age=IntegerField('Age',validators=[Optional(),NumberRange(min=0,max=150)])
    sex=SelectField('Sex',choices=[(value,value) for value in SEXES],default='Not stated')
    admission_date=DateField('Admission Date',validators=[DataRequired()])
    monthly_contribution=StringField('Monthly Contribution',validators=[DataRequired(),Length(max=32)])
    status=SelectField('Status',choices=[(value,value) for value in STATUSES],default='Active')
    dob_confirmed=BooleanField('I confirm the full birth year; the ID does not encode its century')
    currency_confirmed=BooleanField('I confirm the contribution amount in the home currency shown')
    revision=HiddenField(validators=[DataRequired()])
    capture_currency=HiddenField()


def schema_ready():
    required={Resident.__tablename__:set(Resident.__table__.columns.keys()),EmailReceipt.__tablename__:set(EmailReceipt.__table__.columns.keys())}
    found={name:set() for name in required}
    for table,column in db.session.execute(sql('SELECT table_name,column_name FROM information_schema.columns WHERE table_schema=:schema AND table_name=ANY(:names)'),dict(schema=SCHEMA,names=list(required))):found[table].add(column)
    return all(columns<=found[table] for table,columns in required.items())


def require_schema():
    if not schema_ready():abort(503,description='Resident Management requires separately approved migration rcm_resident_register_010. No resident, wallet or subscription records were changed.')


def home_currency(home):
    from .home_setup import home_country
    from app.payments.pricing import currency_for_country_code
    country=home_country(home)
    return country,currency_for_country_code(country) if country else None


def register_data(home):
    country,currency=home_currency(home)
    columns=(Resident.id,Resident.reference,Resident.first_names,Resident.surname,Resident.date_of_birth,Resident.manual_age,Resident.sex,
        Resident.admission_date,Resident.monthly_contribution,Resident.contribution_currency,Resident.status,Resident.revision)
    rows=[];totals={};active=0;on=today()
    for item in db.session.query(*columns).filter(Resident.organisation_id==home.id).order_by(Resident.id):
        amount=item.monthly_contribution
        rows.append(dict(id=item.id,reference=item.reference,name=item.first_names+' '+item.surname,
            age=age_on(item.date_of_birth,on) if item.date_of_birth else item.manual_age,sex=item.sex,
            admission_date=item.admission_date.isoformat(),admission_display=item.admission_date.strftime('%d/%m/%Y'),contribution=format(amount,'.2f'),currency=item.contribution_currency,status=item.status,revision=item.revision))
        if item.status=='Active':
            active+=1;totals[item.contribution_currency]=totals.get(item.contribution_currency,Decimal('0.00'))+amount
    if not totals and currency:totals[currency]=Decimal('0.00')
    return dict(home_id=home.id,home_name=home.name,country=country,currency=currency,as_of=on.isoformat(),rows=rows,active_count=active,
        totals=[dict(currency=key,amount=format(value,'.2f')) for key,value in sorted(totals.items())],currency_review=any(row['currency']!=currency for row in rows))


@retire_bp.app_template_filter('rcm_money')
def money_display(value):
    return format(Decimal(str(value)),',.2f')


def money_value(value):
    value=(value or '').strip()
    if not re.fullmatch(r'[0-9]{1,12}(?:[.,][0-9]{1,2})?',value):raise ValueError('Enter a non-negative amount with no more than two decimal places, without thousands separators.')
    return Decimal(value.replace(',','.'))


def validate_capture(form,home,row,currency):
    values={};valid=True
    def error(field,message):
        nonlocal valid
        getattr(form,field).errors.append(message);valid=False
    if not currency:error('monthly_contribution','Set the home country and currency in Home Setup before saving contributions.')
    if form.capture_currency.data!=(currency or ''):error('monthly_contribution','The home currency changed while this form was open. Close and reopen the resident before saving.')
    try:values['monthly_contribution']=money_value(form.monthly_contribution.data)
    except ValueError as problem:error('monthly_contribution',str(problem))
    if row and row.contribution_currency!=currency and not form.currency_confirmed.data:
        error('currency_confirmed','The home currency has changed. Confirm this amount in '+str(currency)+'; no conversion is automatic.')
    raw=normal_identity(form.identity_number.data)
    kind=form.identity_kind.data
    unchanged=not raw and row and row.identity_ciphertext and kind==row.identity_kind
    if unchanged:raw=decrypt_private(row.identity_ciphertext)
    if kind=='none':
        if raw or row and row.identity_ciphertext:error('identity_kind','Retain the saved document type, or choose a document type and enter its replacement number.')
        raw=''
    elif not raw:error('identity_number','Enter the document number, or choose Not available for manual capture.')
    born=form.date_of_birth.data
    if kind=='sa_id' and raw:
        try:
            candidates,sex=sa_identity(raw)
            if born is None:born=candidates[-1];form.date_of_birth.data=born
            if born not in candidates:error('date_of_birth','The birth date must match the ID date digits. Confirm the correct century.')
            if form.sex.data not in ('Not stated',sex):error('sex','The selected sex differs from the ID. Check the document number.')
            else:form.sex.data=sex
            if (not row or not unchanged or born!=row.date_of_birth) and not form.dob_confirmed.data:
                error('dob_confirmed','Confirm the full birth year before saving the ID-derived date.')
        except ValueError as problem:error('identity_number',str(problem))
    if born and (born>today() or not 0<=age_on(born)<=150):error('date_of_birth','Enter a valid birth date, not in the future, with age no greater than 150.')
    if born and form.admission_date.data and born>form.admission_date.data:error('admission_date','Admission cannot precede the date of birth.')
    values.update(first_names=form.first_names.data,surname=form.surname.data,identity_kind=kind,date_of_birth=born,
        manual_age=None if born else form.age.data,sex=form.sex.data,admission_date=form.admission_date.data,
        contribution_currency=currency,status=form.status.data)
    values['demographic_digest']=demographic_key(home.id,values['first_names'],values['surname'],born)
    values['identity_digest']=protected_digest(home.id,'identity',raw) if raw else None
    values['identity_ciphertext']=row.identity_ciphertext if unchanged else encrypt_private(raw) if raw else None
    values['identity_last4']=raw[-4:] if raw else None
    same_demographic=Resident.demographic_digest==values['demographic_digest']
    if values['identity_digest']:
        # Distinct supplied document numbers can distinguish legitimate namesakes.
        same_demographic=and_(same_demographic,Resident.identity_digest.is_(None))
    duplicates=Resident.query.filter_by(organisation_id=home.id).filter(or_(same_demographic,Resident.identity_digest==values['identity_digest'] if values['identity_digest'] else false()))
    if row:duplicates=duplicates.filter(Resident.id!=row.id)
    if duplicates.first():error('first_names','A resident with these identity details or matching name and birth date is already registered in this home. Open the existing record.')
    return values,valid


@retire_bp.get('/organisations/<int:organisation_id>/residents')
@resident_access
def resident_register(organisation_id):
    ready=schema_ready()
    return render_template('program_retire/residents.html',organisation=g.retirement_organisation,ready=ready,capture=False,
        report=register_data(g.retirement_organisation) if ready else None)


@retire_bp.route('/organisations/<int:organisation_id>/residents/add',methods=['GET','POST'])
@retire_bp.route('/organisations/<int:organisation_id>/residents/<int:resident_id>/edit',methods=['GET','POST'])
@resident_access
def resident_capture(organisation_id,resident_id=None):
    require_schema();home=g.retirement_organisation
    country,currency=home_currency(home)
    query=Resident.query.filter_by(organisation_id=organisation_id,id=resident_id) if resident_id is not None else None
    row=(query.with_for_update().populate_existing() if request.method=='POST' else query).first_or_404() if query is not None else None
    form=ResidentForm()
    if request.method=='GET':
        form.capture_currency.data=currency or ''
        if row:
            for field in ('first_names','surname','identity_kind','date_of_birth','sex','admission_date','status'):getattr(form,field).data=getattr(row,field)
            form.age.data=age_on(row.date_of_birth) if row.date_of_birth else row.manual_age
            form.monthly_contribution.data=format(row.monthly_contribution,'.2f')
            form.revision.data=str(row.revision);form.dob_confirmed.data=True
        else:
            form.revision.data='0';form.admission_date.data=today();form.monthly_contribution.data='0.00'
            form.identity_kind.data='sa_id' if country=='ZA' else 'passport'
    if form.validate_on_submit():
        try:
            if form.revision.data!=str(row.revision if row else 0):abort(409,description='This resident was changed in another session. Reload before saving.')
            values,valid=validate_capture(form,home,row,currency)
            if valid:
                now=utcnow()
                if row is None:
                    row=Resident(organisation_id=organisation_id,created_at=now,created_by_user_id=current_user.id,revision=1)
                    db.session.add(row)
                else:row.revision+=1
                for field,value in values.items():setattr(row,field,value)
                row.updated_at=now;row.updated_by_user_id=current_user.id
                db.session.commit()
                flash('Saved successfully.','success')
                return redirect(url_for('retire_bp.resident_register',organisation_id=organisation_id))
        except ValueError as problem:
            db.session.rollback();form.identity_number.errors.append(str(problem))
        except (ProfileProtectionError,InvalidToken):
            db.session.rollback();form.identity_number.errors.append('Secure identity storage is unavailable. No changes were saved; contact AIT Admin.')
        except IntegrityError as problem:
            db.session.rollback()
            constraint=getattr(getattr(problem.orig,'diag',None),'constraint_name','') or ''
            if resident_id is None:row=None
            if constraint in ('uq_rcm_resident_identity','uq_rcm_resident_demographic'):
                form.first_names.errors.append('This resident is already registered in the selected home. Open the existing record.')
            else:abort(409,description='Resident details could not be saved. Reload and check the entered values; existing records were preserved.')
        except OperationalError as problem:
            db.session.rollback()
            if getattr(problem.orig,'pgcode',None) in ('55P03','40P01','40001'):abort(409,description='Another update is in progress. Reload and try again.')
            raise
        except Exception:
            db.session.rollback();raise
    return render_template('program_retire/residents.html',organisation=home,ready=True,capture=True,form=form,resident=row,
        currency=currency,currency_changed=bool(row and row.contribution_currency!=currency),today=today().isoformat())
