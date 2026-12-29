"""Single home identity capture; commercial credit remains verified-payment only."""
from flask import abort, flash, redirect, render_template, url_for, request, session
from flask_login import current_user, login_required
from flask_wtf import FlaskForm
from wtforms import StringField, SelectField, SubmitField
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
    key=normalise(name)
    return [dict(row) for row in db.session.execute(sql('SELECT id,name,owner_user_id FROM {schema}.retirement_organisation')).mappings() if normalise(row['name'])==key]


def home_order(home):
    """Resolve only the owner's exact identity. Never transfer an existing order."""
    from .payments import ready
    if not ready(): return None
    orders=[dict(row) for row in db.session.execute(sql('SELECT * FROM {schema}.retirement_registration_order WHERE owner_user_id=:uid'), {'uid':home.owner_user_id}).mappings()
            if row['organisation_id']==home.id or (row['organisation_id'] is None and row['pricing_values'].get('_setup_home_id')==home.id)]
    return orders[0] if len(orders)==1 else None


class HomeSetupForm(FlaskForm):
    name=StringField('Retirement Home Name',filters=[lambda v:' '.join(v.split()) if v else v],validators=[DataRequired(),Length(max=200)])
    country=SelectField('Country',validators=[DataRequired()])
    submit=SubmitField('Save Home')


@retire_bp.route('/setup-home',methods=['GET','POST'])
@login_required
def setup_home():
    from .payments import require_ready, available_countries, configured_quote, quoted_tokens, start_registration
    from .home_access import require_member_schema
    from .routes import _create_home_for_founder
    require_ready(); require_member_schema(association_writes=False)
    form=HomeSetupForm();form.country.choices=[('','Select Country')]+[(c['code'],c['name']) for c in available_countries()]
    if request.method=='GET' and session.get('rcm_country') in dict(form.country.choices):form.country.data=session['rcm_country']
    if form.validate_on_submit():
        try:
            lock_name(form.name.data)
            if matching_homes(form.name.data):
                form.name.errors.append('This retirement home name is already registered. Open My Retirement Homes or use Join a Home.')
            else:
                order_id=start_registration(form.name.data,commit=False)
                from .payments import order_for
                order=order_for(order_id,lock=True)
                if order['status']!='draft':abort(409,description='An existing payment is in progress. Check its status before continuing.')
                if order['country_code'] and order['country_code']!=form.country.data:abort(409,description='This saved home already has a country. Resume its existing commercial registration.')
                quote=configured_quote(form.country.data);quote['tokens']=quoted_tokens(quote)
                home=_create_home_for_founder(form.name.data,commit=False)
                db.session.execute(sql('UPDATE {schema}.retirement_registration_order SET '+','.join(k+'=:'+k for k in quote)+' WHERE id=:id'),dict(quote,id=order_id))
                # Explicit server-only identity link in existing JSON storage; paid FK stays null until verification.
                db.session.execute(sql("UPDATE {schema}.retirement_registration_order SET pricing_values=jsonb_set(pricing_values,'{_setup_home_id}',to_jsonb(CAST(:home AS integer))) WHERE id=:id"),dict(home=home.id,id=order_id))
                db.session.commit()
                flash('Home saved successfully. You are its home administrator. Commercial activation is separate.','success')
                return redirect(url_for('retire_bp.dashboard',organisation_id=home.id))
        except Exception:
            db.session.rollback();raise
    return render_template('program_retire/home_capture.html',form=form)
