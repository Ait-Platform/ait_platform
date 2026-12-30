"""Edit the selected home only; never creates homes, orders, grants or subscriptions."""
import hashlib
import json
from flask import abort, flash, g, redirect, render_template, request, url_for
from flask_wtf import FlaskForm
from sqlalchemy.exc import IntegrityError
from wtforms import HiddenField, SelectField, StringField, TextAreaField, SubmitField
from wtforms.validators import DataRequired, Length, Optional, Email
from app.extensions import db
from . import retire_bp
from .home_access import home_administrator_required
from .payment_storage import sql, SCHEMA

PROFILE_FIELDS=('address','contact_person','telephone','email')


def profile_ready():
    columns=set(db.session.scalars(sql("SELECT column_name FROM information_schema.columns WHERE table_schema=:schema AND table_name='retirement_organisation'"),dict(schema=SCHEMA)))
    return set(PROFILE_FIELDS+('home_country_code',))<=columns


def read_profile(home):
    from .home_setup import home_country
    row=dict(db.session.execute(sql("SELECT name,to_jsonb(h)->>'address' AS address,to_jsonb(h)->>'contact_person' AS contact_person,to_jsonb(h)->>'telephone' AS telephone,to_jsonb(h)->>'email' AS email FROM {schema}.retirement_organisation h WHERE id=:home"),dict(home=home.id)).mappings().one())
    row['country_code']=home_country(home) or ''
    return {key:value or '' for key,value in row.items()}


def profile_version(profile):
    return hashlib.sha256(json.dumps(profile,sort_keys=True).encode()).hexdigest()


class ProfileForm(FlaskForm):
    name=StringField('Retirement Home Name',filters=[lambda value:' '.join(value.split()) if value else value],validators=[DataRequired(),Length(max=200)])
    address=TextAreaField('Address',validators=[Optional(),Length(max=4000)])
    country_code=SelectField('Country',validators=[DataRequired()])
    contact_person=StringField('Contact Person',validators=[Optional(),Length(max=200)])
    telephone=StringField('Telephone',validators=[Optional(),Length(max=50)])
    email=StringField('Email',validators=[Optional(),Length(max=254),Email()])
    version=HiddenField(validators=[DataRequired()])
    submit=SubmitField('Save Changes')


@retire_bp.route('/organisations/<int:organisation_id>/home',methods=['GET','POST'])
@home_administrator_required
def edit_home(organisation_id):
    from .home_setup import lock_name,matching_homes,reserved_purchase_name
    from .authority import owner_for
    from app.payments.pricing import countries_from_ref_with_names
    home=g.retirement_organisation
    profile=read_profile(home)
    available=profile_ready()
    form=ProfileForm(data=profile)
    countries=countries_from_ref_with_names()
    form.country_code.choices=[('','Select Country')]+[(row['code'],row['name']) for row in countries]
    if profile['country_code'] and profile['country_code'] not in dict(form.country_code.choices):
        form.country_code.choices.append((profile['country_code'],profile['country_code']))
    if request.method=='GET':form.version.data=profile_version(profile)
    if form.validate_on_submit():
        if not available:
            abort(503,description='Home contact editing awaits separately approved migration 009. No changes were saved.')
        try:
            locked=owner_for(organisation_id,lock=True)
            current=read_profile(locked)
            if form.version.data!=profile_version(current):
                abort(409,description='Home details changed in another session. Reload before saving.')
            lock_name(form.name.data)
            if any(row['id']!=organisation_id for row in matching_homes(form.name.data)):
                form.name.errors.append('This home name is already registered. Names ignore case and redundant spaces.')
            elif form.name.data!=current['name'] and reserved_purchase_name(form.name.data):
                form.name.errors.append('An existing purchase reserves this name. No home details were changed.')
            else:
                values={field:getattr(form,field).data or None for field in PROFILE_FIELDS}
                values.update(name=form.name.data,country=form.country_code.data,home=organisation_id)
                db.session.execute(sql('UPDATE {schema}.retirement_organisation SET name=:name,home_country_code=:country,address=:address,contact_person=:contact_person,telephone=:telephone,email=:email WHERE id=:home'),values)
                db.session.commit()
                flash('Saved successfully.','success')
                return redirect(url_for('retire_bp.dashboard',organisation_id=organisation_id))
            db.session.rollback()
        except IntegrityError as error:
            db.session.rollback()
            if getattr(getattr(error.orig,'diag',None),'table_name',None)=='retirement_home_name_claim':
                form.name.errors.append('This home name is already registered.')
            else:raise
        except Exception:
            db.session.rollback()
            raise
    return render_template('program_retire/home_profile.html',organisation=home,form=form,profile_ready=available)
