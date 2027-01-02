"""Administrator-only Accounts hub: explicit Save, home isolation and durable audit."""
from datetime import date
from decimal import Decimal
from uuid import uuid4,UUID
import hashlib
import json
from flask import abort,current_app,flash,g,redirect,render_template,request,url_for
from flask_login import current_user
from flask_wtf import FlaskForm
from itsdangerous import URLSafeTimedSerializer,BadSignature
from sqlalchemy.exc import IntegrityError,OperationalError
from wtforms import BooleanField,DateField,HiddenField,SelectField,StringField
from wtforms.validators import DataRequired,Length,Optional
from app.extensions import db
from app.models.retire import utcnow
from . import retire_bp
from .authority import owner_for
from .home_access import home_administrator_required
from .payment_storage import sql
from .residents import money_value
from . import accounts_data as data


class EntryForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    category=SelectField('Category',validators=[DataRequired()])
    payment_date=DateField('Payment date',validators=[DataRequired()])
    resident_id=SelectField('Resident',coerce=int,validators=[Optional()])
    allocation_period=StringField('Contribution / rent month',validators=[Optional(),Length(max=7)])
    description=StringField('Description / custom category',validators=[Optional(),Length(max=500)])
    reference=StringField('Payment reference',validators=[Optional(),Length(max=200)])
    amount=StringField('Actual amount paid / received',validators=[DataRequired(),Length(max=32)])
    reason=StringField('Correction reason',validators=[Optional(),Length(max=1000)])
    received_confirm=BooleanField('I confirm this amount was actually received')


class RemoveForm(FlaskForm):
    token=HiddenField(validators=[DataRequired()])
    confirm=BooleanField('I confirm removal from current totals; the original transaction and audit history will be retained',validators=[DataRequired()])
    reason=StringField('Reason',validators=[DataRequired(),Length(max=1000)])


def financial_home(home_id,consistent=False):
    lock=consistent or request.method=='POST'
    if lock:
        db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
        db.session.execute(sql("SET LOCAL statement_timeout='60s'"))
    return owner_for(home_id,lock=lock)


def period_arg():return data.period_value(request.args.get('period',date.today().strftime('%Y-%m')))
def serial(value):return json.dumps(value,sort_keys=True,default=str)
def version(value):return hashlib.sha256(serial(value).encode()).hexdigest()
def signer():return URLSafeTimedSerializer(current_app.secret_key,salt='ait-rcm-accounts-v1')


def capture(home,period,action,object_key,state):
    return signer().dumps(dict(user=current_user.id,home=home.id,period=str(period),action=action,object=str(object_key),state=state,currency=data.currency_for(home,period),nonce=str(uuid4())))


def validate_capture(token,home,period,action,object_key,state):
    try:claim=signer().loads(token or '',max_age=7200)
    except BadSignature:abort(400,description='The financial form expired or changed. Reload; no record was saved.')
    expected=dict(user=current_user.id,home=home.id,period=str(period),action=action,object=str(object_key),state=state,currency=data.currency_for(home,period))
    if any(claim.get(key)!=value for key,value in expected.items()):abort(409,description='The financial context or record changed. Reload before saving.')
    try:nonce=str(UUID(claim['nonce']))
    except (ValueError,KeyError,TypeError):abort(400)
    existing=db.session.scalar(sql('SELECT count(*) FROM {schema}.retirement_account_event WHERE request_key=:key'),dict(key=nonce))
    if existing:abort(409,description='This Save was already recorded. Retrieve the saved register instead of submitting again.')
    return nonce


def audit(home,key,action,object_key,before,after,reason=''):
    db.session.execute(sql('''INSERT INTO {schema}.retirement_account_event(organisation_id,request_key,action,object_key,before_data,after_data,reason,recorded_by_user_id)
      VALUES(:home,:key,:action,:object,CAST(:before AS jsonb),CAST(:after AS jsonb),:reason,:uid)'''),
      dict(home=home.id,key=key,action=action,object=str(object_key),before=serial(before),after=serial(after),reason=reason or None,uid=current_user.id))


def month_state(home,period):
    return version(dict(month=dict(data.month_row(home.id,period) or {}),residents=data.expected_rows(home.id,period),rent=data.rent_at(home.id,period,data.currency_for(home,period))))


def budget_state(home,period):
    return version([dict(r) for r in db.session.execute(sql('SELECT * FROM {schema}.retirement_account_budget WHERE organisation_id=:home AND period=:period ORDER BY category'),dict(home=home.id,period=period)).mappings()])


def rent_state(home,period):
    return version(dict(rows=[dict(r) for r in db.session.execute(sql('SELECT * FROM {schema}.retirement_account_rent WHERE organisation_id=:home ORDER BY id'),dict(home=home.id)).mappings()],budget=budget_state(home,period)))


def put_budget(home,period,category,amount):
    db.session.execute(sql('''INSERT INTO {schema}.retirement_account_budget(organisation_id,period,category,amount)
     VALUES(:home,:period,:category,:amount) ON CONFLICT(organisation_id,period,category)
     DO UPDATE SET amount=EXCLUDED.amount,revision=retirement_account_budget.revision+1'''),dict(home=home.id,period=period,category=category,amount=amount))


def save_month(home,period):
    if data.month_row(home.id,period):abort(409,description='This month is already saved; historical expected contributions are preserved.')
    currency=data.currency_for(home,period);rows=data.expected_rows(home.id,period)
    for row in rows:
        if row['amount'] is not None and row.get('contribution_currency')!=currency:abort(409,description='Review the Resident Register currency before saving this month. No conversion is assumed.')
    db.session.execute(sql('INSERT INTO {schema}.retirement_account_month(organisation_id,period,currency,created_by_user_id) VALUES(:home,:period,:currency,:uid)'),dict(home=home.id,period=period,currency=currency,uid=current_user.id))
    for row in rows:
        db.session.execute(sql('''INSERT INTO {schema}.retirement_account_charge(organisation_id,period,resident_id,reference,resident_name,amount)
         VALUES(:home,:period,:resident,:reference,:name,:amount)'''),dict(home=home.id,period=period,resident=row['resident_id'],reference=row['reference'],name=row['resident_name'],amount=row['amount']))
    put_budget(home,period,'rent',data.rent_at(home.id,period,currency))
    return dict(period=str(period),currency=currency,resident_count=len(rows),expected_amounts=rows)


@retire_bp.route('/organisations/<int:organisation_id>/accounts',methods=['GET','POST'])
@home_administrator_required
def accounts_hub(organisation_id):
    workspace=request.args.get('workspace','')
    if workspace not in ('','income','expenditure','summary'):abort(404)
    period=period_arg();home=financial_home(organisation_id,consistent=bool(workspace));available=data.ready()
    if request.method=='POST':
        data.require_ready();action=request.form.get('action','')
        if action not in ('month','budget','rent'):abort(400)
        state=month_state(home,period) if action=='month' else budget_state(home,period) if action=='budget' else rent_state(home,period)
        key=validate_capture(request.form.get('token'),home,period,action,period,state)
        try:
            if action=='month':
                after=save_month(home,period);audit(home,key,'save_month',period,{},after)
            elif action=='budget':
                if not data.month_row(home.id,period):abort(409,description='Save the month in Income before saving a budget.')
                before=[dict(r) for r in db.session.execute(sql('SELECT * FROM {schema}.retirement_account_budget WHERE organisation_id=:home AND period=:period'),dict(home=home.id,period=period)).mappings()]
                after={}
                for category,_ in data.INCOME[1:]+data.EXPENSE[1:]:
                    after[category]=money_value(request.form.get('budget_'+category,''));put_budget(home,period,category,after[category])
                audit(home,key,'save_budget',period,before,after)
            else:
                amount=money_value(request.form.get('rent_amount',''))
                if amount is None:raise ValueError('Enter the monthly rent commitment; enter 0 to stop future commitments.')
                currency=data.currency_for(home,period);before=data.rent_at(home.id,period,currency)
                db.session.execute(sql('INSERT INTO {schema}.retirement_account_rent(organisation_id,effective_period,amount,currency,recorded_by_user_id) VALUES(:home,:period,:amount,:currency,:uid)'),dict(home=home.id,period=period,amount=amount,currency=currency,uid=current_user.id))
                if data.month_row(home.id,period):put_budget(home,period,'rent',amount)
                audit(home,key,'amend_rent',period,dict(amount=before),dict(effective_period=str(period),amount=amount,currency=currency))
            db.session.commit();flash('Saved successfully.','success')
            return redirect(url_for('retire_bp.accounts_hub',organisation_id=home.id,workspace=workspace or 'income',period=period.strftime('%Y-%m')))
        except ValueError as error:db.session.rollback();flash(str(error),'error')
        except (IntegrityError,OperationalError):db.session.rollback();abort(409,description='Conflicting financial Save. Reload and retrieve saved records; no partial transaction was retained.')
        except Exception:db.session.rollback();raise
    context=dict(organisation=home,workspace=workspace,workspace_title='Accounts',period=period.strftime('%Y-%m'),available=available)
    if available and workspace:
        currency=data.currency_for(home,period);report=data.monthly_report(home,period)
        context.update(currency=currency,report=report,contributions=data.contributions(home,period),saved_month=bool(data.month_row(home.id,period)),
            prior_balances=data.prior_balances(home,period) if workspace=='income' else [],income_entries=data.entries(home.id,period,'income'),expense_entries=data.entries(home.id,period,'expense'),
            budget_options=data.INCOME[1:]+data.EXPENSE[1:],budget_values={r['category']:r['amount'] for r in db.session.execute(sql('SELECT category,amount FROM {schema}.retirement_account_budget WHERE organisation_id=:home AND period=:period'),dict(home=home.id,period=period)).mappings()},
            month_token=capture(home,period,'month',period,month_state(home,period)),budget_token=capture(home,period,'budget',period,budget_state(home,period)),rent_token=capture(home,period,'rent',period,rent_state(home,period)))
    return render_template('program_retire/accounts.html',**context)


def entry_row(home_id,entry_id,lock=False):
    return db.session.execute(sql('SELECT * FROM {schema}.retirement_account_entry WHERE organisation_id=:home AND id=:id'+(' FOR UPDATE' if lock else '')),dict(home=home_id,id=entry_id)).mappings().one_or_none()


@retire_bp.route('/organisations/<int:organisation_id>/accounts/<kind>/add',methods=['GET','POST'],defaults={'entry_id':None})
@retire_bp.route('/organisations/<int:organisation_id>/accounts/<kind>/<int:entry_id>/edit',methods=['GET','POST'])
@home_administrator_required
def account_entry(organisation_id,kind,entry_id):
    if kind not in ('income','expense'):abort(404)
    data.require_ready();period=period_arg();home=financial_home(organisation_id);currency=data.currency_for(home,period)
    row=entry_row(home.id,entry_id,request.method=='POST') if entry_id else None
    if entry_id and (not row or row['kind']!=kind or row['period']!=period or row['voided_at']):abort(404)
    form=EntryForm();form.category.choices=list(data.INCOME if kind=='income' else data.EXPENSE)
    residents=[dict(r) for r in db.session.execute(sql("SELECT id,reference,trim(first_names||' '||COALESCE(surname,'')) AS name,monthly_contribution,contribution_currency FROM {schema}.retirement_resident WHERE organisation_id=:home ORDER BY reference"),dict(home=home.id)).mappings()]
    form.resident_id.choices=[(0,'Select Resident')]+[(r['id'],r['reference']+' - '+r['name']) for r in residents]
    form.amount.label.text='Amount Received' if kind=='income' else 'Amount Paid'
    form.payment_date.label.text='Receipt Date' if kind=='income' else 'Payment Date'
    form.reference.label.text='Receipt Reference' if kind=='income' else 'Payment Reference'
    state=str(row['revision']) if row else 'new'
    if request.method=='GET':
        form.token.data=capture(home,period,'entry',entry_id or 0,state)
        if row:
            for field in ('category','payment_date','description','reference','amount','resident_id'):getattr(form,field).data=row[field] if row[field] is not None else 0 if field=='resident_id' else ''
            form.allocation_period.data=row['allocation_period'].strftime('%Y-%m') if row['allocation_period'] else ''
        else:
            form.category.data='contributions' if kind=='income' else 'utilities'
            if kind=='income' and request.args.get('other')=='1':form.category.data='donations'
            form.payment_date.data=date.today() if date.today().replace(day=1)==period else period
            form.allocation_period.data=period.strftime('%Y-%m') if form.category.data=='contributions' else ''
    valid=form.validate_on_submit()
    if request.method=='POST' and kind=='income' and not form.received_confirm.data:
        form.received_confirm.errors.append('Confirm the actual receipt before saving.')
    if valid and not form.errors:
        key=validate_capture(form.token.data,home,period,'entry',entry_id or 0,state)
        try:
            if form.payment_date.data>date.today():raise ValueError('Future scheduled payments are not actual cash. Record a payment after it occurs.')
            if form.payment_date.data.replace(day=1)!=period:raise ValueError('Select the payment month in Accounts before capturing this date.')
            if not data.month_row(home.id,period):raise ValueError('Save the expected month in Income first. No payment has been recorded.')
            amount=money_value(form.amount.data)
            if amount is None or amount<=0:raise ValueError('Enter an actual amount greater than zero.')
            category=form.category.data;resident=form.resident_id.data if category=='contributions' else None
            allocation=data.period_value(form.allocation_period.data) if category in ('contributions','rent') else None
            if category=='contributions':
                if not resident:raise ValueError('Select an existing resident.')
                charge_currency=db.session.scalar(sql('SELECT m.currency FROM {schema}.retirement_account_charge c JOIN {schema}.retirement_account_month m USING(organisation_id,period) WHERE c.organisation_id=:home AND c.period=:period AND c.resident_id=:resident'),dict(home=home.id,period=allocation,resident=resident))
                if not charge_currency:raise ValueError('Save that contribution month in Income before allocating this receipt.')
                if charge_currency!=currency:raise ValueError('The contribution month uses a different saved currency. No conversion or cross-currency allocation is assumed.')
            if category=='rent':
                allocated_month=data.month_row(home.id,allocation)
                if allocated_month and allocated_month['currency']!=currency:raise ValueError('The rent month uses another saved currency. No conversion is assumed.')
                data.rent_at(home.id,allocation,currency)
            description=(form.description.data or '').strip()
            if category.startswith('custom') and not description:raise ValueError('Enter the custom category description.')
            reference=(form.reference.data or '').strip()
            if kind=='income' and not reference:raise ValueError('Enter the receipt/payment reference.')
            if row and not (form.reason.data or '').strip():raise ValueError('Enter a correction reason for an existing transaction.')
            if reference:
                duplicate=db.session.scalar(sql('''SELECT count(*) FROM {schema}.retirement_account_entry WHERE organisation_id=:home AND kind=:kind
                  AND category=:category AND payment_date=:date AND amount=:amount AND reference=:reference AND resident_id IS NOT DISTINCT FROM :resident
                  AND allocation_period IS NOT DISTINCT FROM :allocation AND id<>:id AND voided_at IS NULL'''),dict(home=home.id,kind=kind,category=category,date=form.payment_date.data,amount=amount,reference=reference,resident=resident,allocation=allocation,id=entry_id or 0))
                if duplicate:raise ValueError('This payment is already captured. Retrieve its saved entry instead of recording it again.')
            values=dict(home=home.id,period=period,kind=kind,category=category,date=form.payment_date.data,resident=resident,allocation=allocation,description=description or data.LABELS[category],reference=reference or None,amount=amount,currency=currency,uid=current_user.id,now=utcnow())
            if row:
                values['id']=entry_id
                db.session.execute(sql('''UPDATE {schema}.retirement_account_entry SET category=:category,payment_date=:date,resident_id=:resident,allocation_period=:allocation,
                 description=:description,reference=:reference,amount=:amount,updated_at=:now,updated_by_user_id=:uid,revision=revision+1 WHERE organisation_id=:home AND id=:id'''),values)
            else:
                entry_id=db.session.scalar(sql('''INSERT INTO {schema}.retirement_account_entry(organisation_id,period,kind,category,payment_date,resident_id,allocation_period,description,reference,amount,currency,created_by_user_id,updated_by_user_id)
                 VALUES(:home,:period,:kind,:category,:date,:resident,:allocation,:description,:reference,:amount,:currency,:uid,:uid) RETURNING id'''),values)
            audit(home,key,'edit_entry' if row else 'add_entry',entry_id,dict(row) if row else {},dict(entry_row(home.id,entry_id)),form.reason.data)
            db.session.commit();flash('Saved successfully.','success')
            return redirect(url_for('retire_bp.accounts_hub',organisation_id=home.id,workspace='income' if kind=='income' else 'expenditure',period=period.strftime('%Y-%m')))
        except ValueError as error:db.session.rollback();form.amount.errors.append(str(error))
        except (IntegrityError,OperationalError):db.session.rollback();abort(409,description='Conflicting or duplicate transaction. Reload and retrieve existing records; no partial Save was retained.')
        except Exception:db.session.rollback();raise
    return render_template('program_retire/account_entry.html',workspace_title=('Edit ' if row else 'Add ')+('Receipt' if kind=='income' else 'Expense'),organisation=home,form=form,kind=kind,period=period.strftime('%Y-%m'),currency=currency,is_edit=bool(row),resident_contributions={str(r['id']):dict(amount=format(r['monthly_contribution'],'.2f') if r['monthly_contribution'] is not None else None,currency=r['contribution_currency']) for r in residents})


@retire_bp.route('/organisations/<int:organisation_id>/accounts/entries/<int:entry_id>/remove',methods=['GET','POST'])
@home_administrator_required
def account_remove(organisation_id,entry_id):
    data.require_ready();home=financial_home(organisation_id);row=entry_row(home.id,entry_id,request.method=='POST')
    if not row or row['voided_at']:abort(404)
    period=row['period'];form=RemoveForm()
    if request.method=='GET':form.token.data=capture(home,period,'remove',entry_id,str(row['revision']))
    if form.validate_on_submit():
        key=validate_capture(form.token.data,home,period,'remove',entry_id,str(row['revision']))
        try:
            db.session.execute(sql('UPDATE {schema}.retirement_account_entry SET voided_at=:now,voided_by_user_id=:uid,updated_at=:now,updated_by_user_id=:uid,revision=revision+1 WHERE organisation_id=:home AND id=:id'),dict(now=utcnow(),uid=current_user.id,home=home.id,id=entry_id))
            audit(home,key,'void_entry',entry_id,dict(row),dict(entry_row(home.id,entry_id)),form.reason.data);db.session.commit();flash('Removed from current totals; original history retained.','success')
            return redirect(url_for('retire_bp.accounts_hub',organisation_id=home.id,workspace='income' if row['kind']=='income' else 'expenditure',period=period.strftime('%Y-%m')))
        except (IntegrityError,OperationalError):db.session.rollback();abort(409,description='The financial record changed. Reload before removing it.')
        except Exception:db.session.rollback();raise
    return render_template('program_retire/account_remove.html',workspace_title='Remove Transaction',organisation=home,row=row,form=form)
