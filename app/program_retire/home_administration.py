"""One home register/capture workspace; shared legal data never grants access."""
from flask import abort, flash, jsonify, redirect, render_template, request, session, url_for
from flask_login import current_user, login_required
from flask_wtf import FlaskForm
from sqlalchemy.exc import IntegrityError
from wtforms import HiddenField, SelectField, StringField, TextAreaField
from wtforms.validators import DataRequired, Email, Length, Optional

from app.extensions import db
from app.models.retire import RetirementOrganisation as Home
from . import retire_bp, home_entities
from .authority import owner_for
from .home_access import accessible_home_ids, administrator_homes
from .home_profile import PROFILE_FIELDS, ProfileForm, profile_ready, profile_version, read_profile
from .home_setup import home_country, lock_name, matching_homes, reserved_purchase_name, selected_setter_country
from .payment_storage import sql


class HomeForm(ProfileForm):
    entity_choice = SelectField('Operating Entity', validators=[Optional()])
    entity_name = StringField('Operating Entity Name', filters=[lambda value: ' '.join(value.split()) if value else ''], validators=[Optional(), Length(max=200)])
    entity_type = SelectField('Entity Type', choices=[('', 'Not captured')]+[(v,v) for v in home_entities.ENTITY_TYPES], validators=[Optional()])
    registration_number = StringField('Registration Number (if applicable)', validators=[Optional(), Length(max=100)])
    entity_country_code = SelectField('Registration Country', validators=[Optional()])
    entity_revision = HiddenField()
    edit_entity = HiddenField(default='0')
    property_tenure = SelectField('Property Tenure', choices=[('', 'Not captured')]+[(v,v) for v in home_entities.TENURES], validators=[Optional()])
    property_owners = TextAreaField('Registered Property Owner(s)', validators=[Optional(), Length(max=2000)])
    property_ownership_details = TextAreaField('Property Ownership / Lease Details', validators=[Optional(), Length(max=4000)])


class DirectorForm(FlaskForm):
    entity_id = HiddenField(validators=[DataRequired()])
    entity_revision = HiddenField(validators=[DataRequired()])
    director_id = HiddenField()
    revision = HiddenField(default='0')
    full_name = StringField('Full Name', filters=[lambda value: ' '.join(value.split()) if value else ''], validators=[DataRequired(), Length(max=200)])
    capacity = SelectField('Capacity', choices=[(v,v) for v in home_entities.CAPACITIES], default='Director', validators=[DataRequired()])
    telephone = StringField('Telephone', validators=[Optional(), Length(max=50)])
    email = StringField('Email', validators=[Optional(), Length(max=254), Email()])


class RemoveDirectorForm(FlaskForm):
    entity_id = HiddenField(validators=[DataRequired()])
    entity_revision = HiddenField(validators=[DataRequired()])
    director_id = HiddenField(validators=[DataRequired()])
    revision = HiddenField(validators=[DataRequired()])
    confirmation = HiddenField(validators=[DataRequired()])


def context_home(owned):
    allowed = accessible_home_ids()
    chosen = request.args.get('return_home_id', type=int)
    if chosen not in allowed:
        selected = session.get('rcm_selected_home')
        chosen = selected.get('home_id') if isinstance(selected,dict) and selected.get('user_id') == current_user.id else None
    if chosen not in allowed:
        chosen = owned[0]['id'] if owned else None
    return Home.query.filter_by(id=chosen).first() if chosen in allowed else None


def choice_country(context, owned):
    if context:
        value = home_country(context)
        if value:
            return value
    if owned:
        value = home_country(Home.query.filter_by(id=owned[0]['id']).first())
        if value:
            return value
    selected = selected_setter_country()
    return selected['code'] if selected else ''


def entity_options(current, enabled):
    options = [('', 'Not captured')]
    if enabled:
        options.append(('new', 'New operating entity'))
        options.extend((str(row['id']),home_entities.label(row)) for row in home_entities.managed_entities())
        if current and str(current['id']) not in dict(options):
            options.append((str(current['id']),home_entities.label(current)+' (shared, read-only)'))
    return options


@retire_bp.route('/home-administration', methods=['GET','POST'])
@login_required
def home_administration():
    from app.payments.pricing import countries_from_ref_with_names
    owned = administrator_homes()
    view = request.args.get('view','register')
    if view not in ('register','add','edit'):
        abort(404)
    if request.method == 'POST' and view == 'register':
        abort(405)
    if request.method == 'POST':
        db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
    home = owner_for(request.args.get('home_id',type=int),lock=request.method=='POST') if view == 'edit' else None
    context = home or context_home(owned)
    close_url = url_for('retire_bp.dashboard',organisation_id=context.id) if context else url_for('auth_bp.bridge_dashboard')
    enabled = home_entities.ready()
    available = profile_ready()
    countries = countries_from_ref_with_names()
    country_choices = [('', 'Select Country')]+[(row['code'],row['name']) for row in countries]
    profile = read_profile(home) if home else {}
    entity = home_entities.read_entity(int(profile['operating_entity_id']),home=home) if enabled and profile.get('operating_entity_id') else None
    form = HomeForm()
    form.country_code.choices = list(country_choices)
    form.entity_country_code.choices = list(country_choices)
    if profile.get('country_code') and profile['country_code'] not in dict(form.country_code.choices):
        form.country_code.choices.append((profile['country_code'],profile['country_code']))
    if entity and entity['country_code'] not in dict(form.entity_country_code.choices):
        form.entity_country_code.choices.append((entity['country_code'],entity['country_code']))
    form.entity_choice.choices = entity_options(entity,enabled)
    if request.method == 'GET':
        for key in ('name','address','country_code','contact_person','telephone','email','property_tenure','property_owners','property_ownership_details'):
            if key in profile:
                getattr(form,key).data = profile[key]
        form.version.data = profile_version(profile) if home else 'new'
        if not home:
            suggested = choice_country(context,owned)
            form.country_code.data = suggested if suggested in dict(country_choices) else ''
        form.entity_country_code.data = entity['country_code'] if entity else form.country_code.data
        if entity:
            form.entity_choice.data = str(entity['id'])
            form.entity_revision.data = str(entity['revision'])
            form.entity_name.data = entity['name'] or ''
            form.entity_type.data = entity['entity_type'] or ''
            form.registration_number.data = entity['registration_number'] or ''
    if request.method == 'POST' and not enabled:
        extra = ('entity_choice','entity_name','entity_type','registration_number','entity_country_code','property_tenure','property_owners','property_ownership_details')
        if any((request.form.get(key) or '').strip() for key in extra) or request.form.get('edit_entity') == '1':
            abort(503,description='Operating entity/property capture awaits approved migration 013. No supplied details were discarded or saved.')
    if form.validate_on_submit():
        if not available:
            abort(503,description='Home profile storage is unavailable. No changes were saved.')
        try:
            db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
            if home:
                current = read_profile(owner_for(home.id,lock=True))
                if form.version.data != profile_version(current):
                    abort(409,description='Home details changed in another session. Reload before saving.')
            else:
                from .free_access import require
                require('setup')
                if form.version.data != 'new':
                    abort(409,description='This is not a new-home capture form. Reload Add Home.')
            lock_name(form.name.data)
            if any(row['id'] != (home.id if home else None) for row in matching_homes(form.name.data)):
                form.name.errors.append('This home name already exists. Retrieve its saved details from Home Register.')
            elif (not home or form.name.data != profile['name']) and reserved_purchase_name(form.name.data):
                form.name.errors.append('An existing registration reserves this home name. No records were changed.')
            else:
                entity_id = home_entities.save_entity(form,home) if enabled else None
                if home is None:
                    from .routes import _create_home_for_founder
                    saved = _create_home_for_founder(form.name.data,commit=False)
                else:
                    saved = home
                values = {key:getattr(form,key).data or None for key in PROFILE_FIELDS}
                values.update(name=form.name.data,country=form.country_code.data,home=saved.id)
                db.session.execute(sql('''UPDATE {schema}.retirement_organisation SET name=:name,home_country_code=:country,
                    address=:address,contact_person=:contact_person,telephone=:telephone,email=:email WHERE id=:home'''),values)
                if enabled:
                    db.session.execute(sql('''UPDATE {schema}.retirement_organisation SET operating_entity_id=:entity,
                        property_tenure=:tenure,property_owners=:owners,property_ownership_details=:details WHERE id=:home'''),
                        dict(entity=entity_id,tenure=form.property_tenure.data or None,owners=form.property_owners.data or None,
                            details=form.property_ownership_details.data or None,home=saved.id))
                if home is None:
                    db.session.execute(sql('INSERT INTO {schema}.retirement_home_wallet(organisation_id,balance,activated_at,activation_reference) VALUES(:home,0,NULL,NULL)'),dict(home=saved.id))
                    from .subscriptions import enrol
                    enrol(saved.id)
                db.session.commit()
                session['rcm_selected_home'] = dict(user_id=current_user.id,home_id=saved.id)
                session['rcm_setter_country'] = dict(user_id=current_user.id,country=form.country_code.data)
                flash('Saved successfully.','success')
                return redirect(url_for('retire_bp.home_administration',view='edit',home_id=saved.id,return_home_id=saved.id))
            db.session.rollback()
        except ValueError as error:
            db.session.rollback(); form.entity_choice.errors.append(str(error))
        except IntegrityError as error:
            db.session.rollback()
            constraint = getattr(getattr(error.orig,'diag',None),'constraint_name','') or ''
            if 'entity_registration' in constraint:
                form.entity_choice.errors.append('This operating entity registration already exists. Select it to reuse its details.')
            elif getattr(getattr(error.orig,'diag',None),'table_name','') == 'retirement_home_name_claim':
                form.name.errors.append('This home name already exists. Retrieve it from Home Register.')
            else:
                raise
        except Exception:
            db.session.rollback(); raise
    # Re-read only the selected entity after a failed save; never expose rolled-back IDs.
    selected = form.entity_choice.data or ''
    if enabled and selected.isdigit():
        entity = home_entities.read_entity(int(selected),home=home)
    elif selected in ('','new'):
        entity = None
    details = home_entities.public_details(entity) if entity else None
    register = []
    if view == 'register':
        register = [dict(**row,country=home_country(Home.query.filter_by(id=row['id']).first()) or '') for row in owned]
    return render_template('program_retire/home_administration.html',workspace_title='Home Administration',
        organisation=context,home=home,view=view,form=form,homes=register,close_url=close_url,
        return_home_id=context.id if context else None,extended_ready=enabled,profile_ready=available,
        entity_details=details,director_form=DirectorForm(),remove_director_form=RemoveDirectorForm())


@retire_bp.get('/home-administration/entities/<int:entity_id>')
@login_required
def operating_entity_details(entity_id):
    if not home_entities.ready():
        abort(503,description='Operating entity storage requires approved migration 013.')
    home_id = request.args.get('home_id',type=int)
    home = owner_for(home_id) if home_id else None
    return jsonify(home_entities.public_details(home_entities.read_entity(entity_id,home=home)))


def director_context(form):
    if not home_entities.ready():
        abort(503,description='Director capture requires approved migration 013.')
    home = owner_for(request.args.get('home_id',type=int),lock=True)
    profile = read_profile(home)
    if not profile.get('operating_entity_id') or form.entity_id.data != str(profile['operating_entity_id']):
        abort(409,description='The home operating entity changed. Reload before editing its register.')
    entity = home_entities.read_entity(int(profile['operating_entity_id']),home=home,lock=True)
    if not entity['can_edit']:
        abort(403)
    if form.entity_revision.data != str(entity['revision']):
        abort(409,description='The shared operating entity changed. Reload before editing directors/proprietors.')
    return home,entity


@retire_bp.post('/home-administration/directors/save')
@login_required
def save_director():
    form = DirectorForm()
    if not form.validate_on_submit():
        abort(400,description='Check the director name, capacity and optional contact fields. No records were saved.')
    try:
        db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
        home,entity = director_context(form)
        values = dict(entity=entity['id'],name=form.full_name.data,capacity=form.capacity.data,
            telephone=form.telephone.data or None,email=form.email.data or None,uid=current_user.id)
        if form.director_id.data:
            if not form.director_id.data.isdigit():
                abort(400)
            director = db.session.execute(sql('SELECT * FROM {schema}.retirement_entity_director WHERE id=:id AND entity_id=:entity AND removed_at IS NULL FOR UPDATE'),dict(id=int(form.director_id.data),entity=entity['id'])).mappings().one_or_none()
            if director is None:
                abort(404)
            if form.revision.data != str(director['revision']):
                abort(409,description='This director entry changed. Reload before editing.')
            values['id'] = director['id']
            db.session.execute(sql('''UPDATE {schema}.retirement_entity_director SET full_name=:name,capacity=:capacity,
                telephone=:telephone,email=:email,revision=revision+1,updated_at=now(),updated_by_user_id=:uid
                WHERE id=:id AND entity_id=:entity'''),values)
        else:
            db.session.execute(sql('''INSERT INTO {schema}.retirement_entity_director(entity_id,full_name,capacity,telephone,email,created_by_user_id,updated_by_user_id)
                VALUES(:entity,:name,:capacity,:telephone,:email,:uid,:uid)'''),values)
        db.session.execute(sql('UPDATE {schema}.retirement_operating_entity SET revision=revision+1,updated_at=now(),updated_by_user_id=:uid WHERE id=:id'),dict(id=entity['id'],uid=current_user.id))
        db.session.commit(); flash('Saved successfully. Director details do not grant system access.','success')
    except IntegrityError:
        db.session.rollback(); abort(409,description='This director/capacity is already captured for the entity. Retrieve the existing entry.')
    except Exception:
        db.session.rollback(); raise
    return redirect(url_for('retire_bp.home_administration',view='edit',home_id=home.id,return_home_id=home.id))


@retire_bp.post('/home-administration/directors/remove')
@login_required
def remove_director():
    form = RemoveDirectorForm()
    if not form.validate_on_submit() or form.confirmation.data != 'REMOVE' or not (form.director_id.data or '').isdigit():
        abort(400,description='Confirm the director removal explicitly. No records were changed.')
    try:
        db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
        home,entity = director_context(form)
        director = db.session.execute(sql('SELECT id,revision FROM {schema}.retirement_entity_director WHERE id=:id AND entity_id=:entity AND removed_at IS NULL FOR UPDATE'),dict(id=int(form.director_id.data),entity=entity['id'])).mappings().one_or_none()
        if director is None:
            abort(404)
        if form.revision.data != str(director['revision']):
            abort(409,description='This director entry changed. Reload before removing.')
        db.session.execute(sql('UPDATE {schema}.retirement_entity_director SET removed_at=now(),removed_by_user_id=:uid,updated_at=now(),updated_by_user_id=:uid,revision=revision+1 WHERE id=:id AND entity_id=:entity'),dict(id=director['id'],entity=entity['id'],uid=current_user.id))
        db.session.execute(sql('UPDATE {schema}.retirement_operating_entity SET revision=revision+1,updated_at=now(),updated_by_user_id=:uid WHERE id=:id'),dict(id=entity['id'],uid=current_user.id))
        db.session.commit(); flash('Removed from the current register. Historical records and system access are unchanged.','success')
    except Exception:
        db.session.rollback(); raise
    return redirect(url_for('retire_bp.home_administration',view='edit',home_id=home.id,return_home_id=home.id))
