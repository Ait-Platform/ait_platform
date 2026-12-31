"""Permanent home-owned resident register. Expected contributions are not payments."""
import re
from decimal import Decimal
from uuid import uuid4
from itsdangerous import URLSafeTimedSerializer,BadSignature
from flask import abort,current_app,flash,g,redirect,render_template,request,url_for
from flask_login import current_user
from flask_wtf import FlaskForm
from sqlalchemy.exc import IntegrityError,OperationalError
from wtforms import BooleanField,DateField,HiddenField,IntegerField,SelectField,StringField
from wtforms.validators import DataRequired,Length,NumberRange,Optional
from app.extensions import db
from app.franchise_crypto import encrypt_private,ProfileProtectionError
from app.models.retire import utcnow
from app.models.retire_resident import RetirementResident as Resident,RetirementResidentOutputEmail as EmailReceipt,RetirementResidentCapture as CaptureReceipt
from . import retire_bp
from .payment_storage import sql,SCHEMA
from .resident_access import resident_access
from .resident_identity import age_on,demographic_key,normal_identity,normal_name,protected_digest,sa_identity,today

STATUSES=('Active','Inactive','Discharged','Deceased')
SEXES=('Female','Male','Other','Not stated')


class ResidentForm(FlaskForm):
    first_names=StringField('First Names',filters=[normal_name],validators=[DataRequired(),Length(max=200)])
    surname=StringField('Surname',filters=[normal_name],validators=[Optional(),Length(max=200)])
    identity_kind=SelectField('Identity Document',choices=[('none','Not available'),('sa_id','South African ID'),('passport','Passport')],default='none',validators=[Optional()])
    identity_number=StringField('ID / Passport Number',validators=[Optional(),Length(max=100)])
    date_of_birth=DateField('Date of Birth',validators=[Optional()])
    age=IntegerField('Age',validators=[Optional(),NumberRange(min=0,max=150)])
    sex=SelectField('Sex',choices=[('','Not available')]+[(value,value) for value in SEXES],default='',validators=[Optional()])
    admission_date=DateField('Admission Date',validators=[Optional()])
    monthly_contribution=StringField('Monthly Contribution',validators=[Optional(),Length(max=32)])
    status=SelectField('Status',choices=[(value,value) for value in STATUSES],default='Active',validators=[Optional()])
    currency_confirmed=BooleanField('I confirm the contribution amount in the home currency shown')
    revision=HiddenField(validators=[DataRequired()])
    capture_currency=HiddenField()
    capture_token=HiddenField()


def schema_ready():
    required={Resident.__tablename__:set(Resident.__table__.columns.keys()),EmailReceipt.__tablename__:set(EmailReceipt.__table__.columns.keys())}
    found={name:set() for name in required}
    for table,column in db.session.execute(sql('SELECT table_name,column_name FROM information_schema.columns WHERE table_schema=:schema AND table_name=ANY(:names)'),dict(schema=SCHEMA,names=list(required))):found[table].add(column)
    return all(columns<=found[table] for table,columns in required.items())


def optional_schema_ready():
    nullable=set(db.session.scalars(sql("SELECT column_name FROM information_schema.columns WHERE table_schema=:schema AND table_name='retirement_resident' AND is_nullable='YES'"),dict(schema=SCHEMA)))
    if not {'surname','demographic_digest','sex','admission_date','monthly_contribution','contribution_currency'}<=nullable:return False
    checks=dict(db.session.execute(sql("SELECT conname,pg_get_constraintdef(oid,true) FROM pg_constraint WHERE conrelid=to_regclass(:table) AND contype='c'"),dict(table=SCHEMA+'.retirement_resident')).all())
    if 'ck_rcm_resident_contribution_currency' not in checks or 'surname is null' not in checks.get('ck_rcm_resident_name','').lower() or '<>' not in checks.get('ck_rcm_resident_identity_pair',''):return False
    columns=set(db.session.scalars(sql("SELECT column_name FROM information_schema.columns WHERE table_schema=:schema AND table_name='retirement_resident_capture'"),dict(schema=SCHEMA)))
    return set(CaptureReceipt.__table__.columns.keys())<=columns


def named_reference_ready():
    return bool(db.session.scalar(sql("""SELECT EXISTS(SELECT 1 FROM information_schema.columns
        WHERE table_schema=:schema AND table_name='retirement_resident' AND column_name='reference' AND is_generated='NEVER')
        AND EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass(:table)
            AND tgname='rcm_resident_assign_reference' AND tgtype=7 AND tgenabled IN ('O','A') AND NOT tgisinternal)"""),
        dict(schema=SCHEMA,table=SCHEMA+'.retirement_resident')))


def capture_signer(quick=False):return URLSafeTimedSerializer(current_app.secret_key,salt='ait-rcm-resident-quick-v1' if quick else 'ait-rcm-resident-capture-v1')


def new_capture_token(home_id,quick=False):return capture_signer(quick).dumps(dict(home=home_id,user=current_user.id,nonce=uuid4().hex))


def capture_claim(home_id,token,quick=False):
    try:claim=capture_signer(quick).loads(token or '',max_age=86400)
    except BadSignature:abort(400,description='This resident capture form expired or changed. Reopen it; no new resident was saved.')
    if claim.get('home')!=home_id or claim.get('user')!=current_user.id:abort(403)
    nonce=claim.get('nonce')
    if not isinstance(nonce,str) or not re.fullmatch('[0-9a-f]{32}',nonce):abort(400)
    return nonce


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
    rows=[];totals={};active=0;unknown=0;on=today()
    for item in db.session.query(*columns).filter(Resident.organisation_id==home.id).order_by(Resident.id):
        amount=item.monthly_contribution
        rows.append(dict(id=item.id,reference=item.reference,name=' '.join(value for value in (item.first_names,item.surname) if value),
            age=age_on(item.date_of_birth,on) if item.date_of_birth else item.manual_age,sex=item.sex or '',
            admission_date=item.admission_date.isoformat() if item.admission_date else None,
            admission_display=item.admission_date.strftime('%d/%m/%Y') if item.admission_date else '',
            contribution=format(amount,'.2f') if amount is not None else None,currency=item.contribution_currency,status=item.status,revision=item.revision))
        if item.status=='Active':
            active+=1
            if amount is None:unknown+=1
            else:totals[item.contribution_currency]=totals.get(item.contribution_currency,Decimal('0.00'))+amount
    if not totals and not active and currency:totals[currency]=Decimal('0.00')
    return dict(home_id=home.id,home_name=home.name,country=country,currency=currency,as_of=on.isoformat(),rows=rows,active_count=active,unknown_contributions=unknown,
        totals=[dict(currency=key,amount=format(value,'.2f')) for key,value in sorted(totals.items(),key=lambda item:item[0] or '')],
        currency_review=any(row['contribution'] is not None and row['currency']!=currency for row in rows))


@retire_bp.app_template_filter('rcm_money')
def money_display(value):
    return '' if value is None or value=='' else format(Decimal(str(value)),',.2f')


def money_value(value):
    value=(value or '').strip()
    if not value:return None
    if not re.fullmatch(r'[0-9]{1,12}(?:[.,][0-9]{1,2})?',value):raise ValueError('Enter a non-negative amount with no more than two decimal places, without thousands separators.')
    return Decimal(value.replace(',','.'))


def validate_capture(form,home,row,currency):
    values={};valid=True
    def error(field,message):
        nonlocal valid
        getattr(form,field).errors.append(message);valid=False
    try:amount=money_value(form.monthly_contribution.data)
    except ValueError as problem:amount=None;error('monthly_contribution',str(problem))
    effective_currency=currency
    if amount is not None:
        if form.capture_currency.data!=(currency or ''):error('monthly_contribution','The home currency changed while this form was open. Close and reopen the resident before saving a contribution.')
        if not effective_currency and row and amount==row.monthly_contribution:effective_currency=row.contribution_currency
        if not effective_currency:error('monthly_contribution','Confirm the home country/currency before supplying an amount, or leave the contribution blank.')
        if row and row.monthly_contribution is not None and row.contribution_currency!=effective_currency and not form.currency_confirmed.data:
            if amount==row.monthly_contribution:effective_currency=row.contribution_currency
            else:error('currency_confirmed','The home currency changed. Confirm the changed amount in '+str(effective_currency)+'; no conversion is automatic.')
    raw=normal_identity(form.identity_number.data)
    kind=form.identity_kind.data or 'none'
    born=form.date_of_birth.data;sex=form.sex.data or None
    if raw:
        if kind=='none':kind='sa_id' if re.fullmatch('[0-9]{13}',raw) else 'passport';form.identity_kind.data=kind
        if kind=='sa_id':
            try:
                candidates,sex=sa_identity(raw)
                born=born if born in candidates else candidates[-1]
                form.date_of_birth.data=born;form.sex.data=sex
            except ValueError as problem:error('identity_number',str(problem))
        values.update(identity_kind=kind,identity_digest=protected_digest(home.id,'identity',raw),identity_ciphertext=encrypt_private(raw),identity_last4=raw[-4:])
    elif row and row.identity_ciphertext:
        # Blank retains protected saved identity without decrypting/revalidating it.
        values.update(identity_kind=row.identity_kind,identity_digest=row.identity_digest,identity_ciphertext=row.identity_ciphertext,identity_last4=row.identity_last4)
    else:values.update(identity_kind=kind,identity_digest=None,identity_ciphertext=None,identity_last4=None)
    if born and (born>today() or not 0<=age_on(born)<=150):error('date_of_birth','Enter a valid birth date, not in the future, with age no greater than 150.')
    if born and form.admission_date.data and born>form.admission_date.data:error('admission_date','Admission cannot precede the date of birth.')
    surname=form.surname.data or None
    values.update(first_names=form.first_names.data,surname=surname,date_of_birth=born,manual_age=None if born else form.age.data,sex=sex,
        admission_date=form.admission_date.data,monthly_contribution=amount,
        contribution_currency=effective_currency if amount is not None else row.contribution_currency if row else currency,
        status=form.status.data or 'Active',demographic_digest=demographic_key(home.id,form.first_names.data,surname,born) if surname and born else None)
    same_person=Resident.query.filter_by(organisation_id=home.id)
    if row:same_person=same_person.filter(Resident.id!=row.id)
    if values['identity_digest'] and same_person.filter(Resident.identity_digest==values['identity_digest']).first():
        error('identity_number','This document number is already registered in this home. Open the existing resident.')
    similar=bool(values['demographic_digest'] and same_person.filter(Resident.demographic_digest==values['demographic_digest']).first())
    # Name/DOB similarity is not proof that two incomplete residents are one person.
    return values,valid,similar


@retire_bp.get('/organisations/<int:organisation_id>/residents')
@resident_access
def resident_register(organisation_id):
    ready=schema_ready()
    return render_template('program_retire/residents.html',organisation=g.retirement_organisation,ready=ready,capture=False,
        report=register_data(g.retirement_organisation) if ready else None,named_references=named_reference_ready() if ready else False)


@retire_bp.route('/organisations/<int:organisation_id>/residents/add',methods=['GET','POST'])
@retire_bp.route('/organisations/<int:organisation_id>/residents/<int:resident_id>/edit',methods=['GET','POST'])
@resident_access
def resident_capture(organisation_id,resident_id=None):
    require_schema();home=g.retirement_organisation
    country,currency=home_currency(home)
    optional_ready=optional_schema_ready()
    query=Resident.query.filter_by(organisation_id=organisation_id,id=resident_id) if resident_id is not None else None
    row=(query.with_for_update().populate_existing() if request.method=='POST' else query).first_or_404() if query is not None else None
    form=ResidentForm()
    if request.method=='GET':
        form.capture_currency.data=currency or ''
        if row:
            for field in ('first_names','surname','identity_kind','date_of_birth','sex','admission_date','status'):getattr(form,field).data=getattr(row,field)
            form.age.data=age_on(row.date_of_birth) if row.date_of_birth else row.manual_age
            form.monthly_contribution.data=format(row.monthly_contribution,'.2f') if row.monthly_contribution is not None else ''
            form.revision.data=str(row.revision)
        else:
            form.revision.data='0';form.monthly_contribution.data='';form.identity_kind.data='none'
            form.capture_token.data=new_capture_token(organisation_id)
    if form.validate_on_submit():
        try:
            if form.revision.data!=str(row.revision if row else 0):abort(409,description='This resident was changed in another session. Reload before saving.')
            nonce=None
            if row is None and optional_ready:
                nonce=capture_claim(organisation_id,form.capture_token.data)
                prior=CaptureReceipt.query.filter_by(request_key=nonce,organisation_id=organisation_id,user_id=current_user.id).first()
                if prior:
                    flash('This capture was already saved. Its existing resident has been retrieved; use Save to amend it.','info')
                    return redirect(url_for('retire_bp.resident_capture',organisation_id=organisation_id,resident_id=prior.resident_id))
            values,valid,similar=validate_capture(form,home,row,currency)
            if valid and not optional_ready and (any(values[key] is None for key in ('surname','demographic_digest','sex','admission_date','monthly_contribution','contribution_currency')) or values['identity_kind']!='none' and values['identity_ciphertext'] is None):
                form.first_names.errors.append('Saving incomplete information requires prepared migration rcm_resident_optional_011. No record was changed; existing complete records remain available.')
                valid=False
            if valid:
                now=utcnow()
                if row is None:
                    row=Resident(organisation_id=organisation_id,created_at=now,created_by_user_id=current_user.id,revision=1)
                    db.session.add(row)
                else:row.revision+=1
                for field,value in values.items():setattr(row,field,value)
                row.updated_at=now;row.updated_by_user_id=current_user.id
                if nonce:
                    db.session.flush()
                    db.session.add(CaptureReceipt(request_key=nonce,organisation_id=organisation_id,resident_id=row.id,user_id=current_user.id,created_at=now))
                db.session.commit()
                flash('Saved successfully.','success')
                if similar:flash('Another resident has a similar name and birth date. The records remain separate; review identity details when available.','warning')
                return redirect(url_for('retire_bp.resident_register',organisation_id=organisation_id))
        except ValueError as problem:
            db.session.rollback();form.identity_number.errors.append(str(problem))
        except ProfileProtectionError:
            db.session.rollback();form.identity_number.errors.append('Secure identity storage is unavailable. No changes were saved; contact AIT Admin.')
        except IntegrityError as problem:
            db.session.rollback()
            constraint=getattr(getattr(problem.orig,'diag',None),'constraint_name','') or ''
            if resident_id is None:row=None
            if constraint=='uq_rcm_resident_identity':
                form.identity_number.errors.append('This document number is already registered in the selected home. Open the existing resident.')
            elif constraint=='uq_rcm_resident_demographic':
                form.first_names.errors.append('The older name/birth-date uniqueness rule requires migration 011 to save a distinct similar resident. No existing record was changed.')
            else:abort(409,description='Resident details could not be saved. Reload and check the entered values; existing records were preserved.')
        except OperationalError as problem:
            db.session.rollback()
            if getattr(problem.orig,'pgcode',None) in ('55P03','40P01','40001'):abort(409,description='Another update is in progress. Reload and try again.')
            raise
        except Exception:
            db.session.rollback();raise
    return render_template('program_retire/residents.html',organisation=home,ready=True,capture=True,form=form,resident=row,
        currency=currency,currency_changed=bool(row and row.monthly_contribution is not None and row.contribution_currency!=currency),optional_ready=optional_ready,today=today().isoformat())
