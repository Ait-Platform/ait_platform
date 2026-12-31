"""Shared home profile fields and legacy navigation into one Home Administration workspace."""
import hashlib
import json
from flask import abort, redirect, request, url_for
from flask_wtf import FlaskForm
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
    row=dict(db.session.execute(sql("""SELECT name,to_jsonb(h)->>'address' AS address,to_jsonb(h)->>'contact_person' AS contact_person,
        to_jsonb(h)->>'telephone' AS telephone,to_jsonb(h)->>'email' AS email,
        to_jsonb(h)->>'operating_entity_id' AS operating_entity_id,to_jsonb(h)->>'property_tenure' AS property_tenure,
        to_jsonb(h)->>'property_owners' AS property_owners,to_jsonb(h)->>'property_ownership_details' AS property_ownership_details
        FROM {schema}.retirement_organisation h WHERE id=:home"""),dict(home=home.id)).mappings().one())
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
    if request.method=='POST':
        abort(409,description='Home Setup has moved into Home Administration. Reload the complete form before saving; no details were changed.')
    return redirect(url_for('retire_bp.home_administration',view='edit',home_id=organisation_id,return_home_id=organisation_id))
