"""Single home identity capture; commercial credit remains verified-payment only."""
from flask import abort, redirect, url_for, request, session
from flask_login import current_user, login_required
from flask_wtf import FlaskForm
from wtforms import StringField, SelectField, SubmitField, HiddenField
from wtforms.validators import DataRequired, Length
from app.extensions import db
from . import retire_bp
from .payment_storage import sql


def normalise(name):
    return ' '.join(name.split()).casefold()


def lock_name(name):
    db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
    db.session.execute(sql('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'), {'key':'rcm-home-name:'+normalise(name)})


def matching_homes(name):
    if db.session.scalar(sql("SELECT to_regprocedure('public.rcm_home_name_key(text)') IS NOT NULL")):
        return [dict(row) for row in db.session.execute(sql('SELECT id,name,owner_user_id FROM {schema}.retirement_organisation WHERE {schema}.rcm_home_name_key(name) COLLATE "C"={schema}.rcm_home_name_key(:name) COLLATE "C"'),dict(name=name)).mappings()]
    key=normalise(name)
    return [dict(row) for row in db.session.execute(sql('SELECT id,name,owner_user_id FROM {schema}.retirement_organisation')).mappings() if normalise(row['name'])==key]


def reserved_purchase_name(name):
    # Existing in-flight purchases keep their name reservation. Free setup does
    # not require purchase configuration or create/reassociate any order.
    from .payment_storage import ready
    if not ready():return False
    names=db.session.scalars(sql("SELECT home_name FROM {schema}.retirement_registration_order WHERE status!='paid'"))
    return any(normalise(value)==normalise(name) for value in names)


def home_order(home):
    """Resolve only the owner's exact identity. Never transfer an existing order."""
    from .payments import ready
    if not ready(): return None
    orders=[dict(row) for row in db.session.execute(sql('SELECT * FROM {schema}.retirement_registration_order WHERE owner_user_id=:uid'), {'uid':home.owner_user_id}).mappings()
            if row['organisation_id']==home.id or (row['organisation_id'] is None and row['pricing_values'].get('_setup_home_id')==home.id)]
    if len(orders)==1:return orders[0]
    activation=db.session.scalar(sql('SELECT activation_reference FROM {schema}.retirement_home_wallet WHERE organisation_id=:home'),dict(home=home.id))
    original=[row for row in orders if row['reference']==activation]
    if len(original)==1:return original[0]
    pending=[row for row in orders if row['status']!='paid']
    return pending[0] if len(pending)==1 else None


def home_country(home):
    country=db.session.scalar(sql("SELECT to_jsonb(h)->>'home_country_code' FROM {schema}.retirement_organisation h WHERE id=:home"),dict(home=home.id))
    if country:return country
    order=home_order(home)
    return order['country_code'] if order else None


def selected_setter_country():
    """Only this authenticated setter's explicitly selected reference country."""
    value=session.get('rcm_setter_country')
    if not isinstance(value,dict) or set(value)!={'user_id','country'} or value['user_id']!=current_user.id:return None
    from app.payments.pricing import countries_from_ref_with_names
    return next((country for country in countries_from_ref_with_names() if country['code']==value['country']),None)


class HomeCountryForm(FlaskForm):
    new_home=HiddenField(default='1')
    country=SelectField('Country',validators=[DataRequired()])
    submit=SubmitField('Continue')


class HomeSetupForm(FlaskForm):
    new_home=HiddenField(default='1')
    name=StringField('Retirement Home Name',filters=[lambda v:' '.join(v.split()) if v else v],validators=[DataRequired(),Length(max=200)])
    country_code=HiddenField('Selected Country',validators=[DataRequired()])
    submit=SubmitField('Save Home')


@retire_bp.route('/setup-home',methods=['GET','POST'])
@login_required
def setup_home():
    if request.method=='POST':
        abort(409,description='Home capture is now in Home Administration. Reload Add Home before saving; no home or token allocation was created.')
    from .home_access import administrator_homes
    explicit_new=request.args.get('new')=='1'
    view='add' if explicit_new or not administrator_homes() else 'register'
    return redirect(url_for('retire_bp.home_administration',view=view))
