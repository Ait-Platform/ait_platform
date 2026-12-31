"""Shared RCM legal records. Directors/property owners are not AIT access grants."""
from flask import abort
from flask_login import current_user
from app.extensions import db
from .payment_storage import sql, SCHEMA

ENTITY_TYPES = ('NPC','Private Company','Sole Proprietor','Partnership','Trust','Other')
CAPACITIES = ('Director','Proprietor','Trustee','Member','Other')
TENURES = ('Owned','Leased','Other')
HOME_FIELDS = ('operating_entity_id','property_tenure','property_owners','property_ownership_details')


def ready():
    required = {
        'retirement_organisation': set(HOME_FIELDS),
        'retirement_operating_entity': {'id','managed_by_user_id','name','entity_type','registration_number','registration_key','country_code','revision','created_at','updated_at','created_by_user_id','updated_by_user_id'},
        'retirement_entity_director': {'id','entity_id','full_name','name_key','capacity','telephone','email','revision','removed_at','removed_by_user_id','created_at','updated_at','created_by_user_id','updated_by_user_id'},
    }
    found = {table: set() for table in required}
    for table, column in db.session.execute(sql('SELECT table_name,column_name FROM information_schema.columns WHERE table_schema=:schema AND table_name=ANY(:tables)'), dict(schema=SCHEMA,tables=list(required))):
        found[table].add(column)
    if not all(columns <= found[table] for table, columns in required.items()):
        return False
    indexes = all(db.session.scalar(sql('SELECT to_regclass(:name) IS NOT NULL'),dict(name=SCHEMA+'.'+name))
        for name in ('uq_rcm_entity_registration','uq_rcm_entity_director_active'))
    triggers = db.session.scalar(sql('''SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=:schema AND NOT t.tgisinternal AND t.tgenabled='O'
        AND ((c.relname='retirement_operating_entity' AND t.tgname='rcm_entity_permanent_identity')
          OR (c.relname='retirement_entity_director' AND t.tgname='rcm_director_permanent_identity'))'''),dict(schema=SCHEMA))
    return indexes and triggers == 2


def managed_entities():
    return [dict(row) for row in db.session.execute(sql('SELECT id,name,entity_type,registration_number,country_code FROM {schema}.retirement_operating_entity WHERE managed_by_user_id=:uid ORDER BY lower(COALESCE(name,\'\')),id'),dict(uid=current_user.id)).mappings()]


def label(entity):
    return (entity['name'] or 'Operating entity #'+str(entity['id'])) + (' — '+entity['registration_number'] if entity.get('registration_number') else '') + (' ('+entity['country_code']+')' if entity.get('country_code') else '')


def read_entity(entity_id, home=None, lock=False):
    query = 'SELECT * FROM {schema}.retirement_operating_entity WHERE id=:id'+(' FOR UPDATE' if lock else '')
    row = db.session.execute(sql(query),dict(id=entity_id)).mappings().one_or_none()
    if row is None:
        abort(404)
    entity = dict(row)
    owns = entity['managed_by_user_id'] == current_user.id
    # A current home administrator may retrieve only its already linked external
    # entity, never browse or attach another user's unrelated legal record.
    linked = home is not None and db.session.scalar(sql("SELECT (to_jsonb(h)->>'operating_entity_id')::bigint FROM {schema}.retirement_organisation h WHERE id=:home"),dict(home=home.id)) == entity_id
    if not owns and not linked:
        abort(403)
    entity['can_edit'] = owns
    return entity


def directors(entity_id):
    return [dict(row) for row in db.session.execute(sql('SELECT id,full_name,capacity,telephone,email,revision FROM {schema}.retirement_entity_director WHERE entity_id=:entity AND removed_at IS NULL ORDER BY id'),dict(entity=entity_id)).mappings()]


def public_details(entity):
    return {**{key:entity[key] for key in ('id','name','entity_type','registration_number','country_code','revision','can_edit')},
        'directors':directors(entity['id'])}


def save_entity(form, home):
    choice = form.entity_choice.data or ''
    if not choice:
        return None
    if choice == 'new':
        if not any((form.entity_name.data,form.entity_type.data,form.registration_number.data)):
            raise ValueError('Enter an operating entity name, type or registration number, or select Not captured.')
        entity = None
        country = form.entity_country_code.data or form.country_code.data
    else:
        entity = read_entity(int(choice),home=home,lock=True)
        if form.edit_entity.data != '1':
            return entity['id']
        if not entity['can_edit']:
            abort(403)
        if form.entity_revision.data != str(entity['revision']):
            abort(409,description='Shared operating entity details changed. Reload before saving; no home or entity changes were committed.')
        country = form.entity_country_code.data or entity['country_code']
    # Serialise this actor's registry edits as well as database uniqueness.
    db.session.execute(sql('SELECT pg_advisory_xact_lock(hashtextextended(:key,0))'),dict(key='rcm-entity-registry:'+str(current_user.id)))
    registration = (form.registration_number.data or '').strip() or None
    if entity is None and form.entity_name.data:
        similar = db.session.scalar(sql('''SELECT id FROM {schema}.retirement_operating_entity
            WHERE managed_by_user_id=:uid AND country_code=:country
            AND {schema}.rcm_home_name_key(name) COLLATE "C"={schema}.rcm_home_name_key(:name) COLLATE "C"
            AND (registration_number IS NULL OR :registration IS NULL) LIMIT 1'''),
            dict(uid=current_user.id,country=country,name=form.entity_name.data,registration=registration))
        if similar:
            raise ValueError('A matching entity is already partially captured. Select it and use Edit Entity to complete the details instead of duplicating it.')
    if registration:
        duplicate = db.session.scalar(sql("""SELECT id FROM {schema}.retirement_operating_entity
            WHERE managed_by_user_id=:uid AND country_code=:country
            AND registration_key=NULLIF(regexp_replace(upper(:number),'[^A-Z0-9]','','g'),'')
            AND id<>:exclude"""),dict(uid=current_user.id,country=country,number=registration,exclude=entity['id'] if entity else 0))
        if duplicate:
            raise ValueError('This registration is already captured. Select the existing operating entity to reuse its details and directors.')
    values = dict(name=form.entity_name.data or None,kind=form.entity_type.data or None,registration=registration,country=country,uid=current_user.id)
    if entity is None:
        return db.session.scalar(sql('''INSERT INTO {schema}.retirement_operating_entity
            (managed_by_user_id,name,entity_type,registration_number,country_code,created_by_user_id,updated_by_user_id)
            VALUES(:uid,:name,:kind,:registration,:country,:uid,:uid) RETURNING id'''),values)
    values.update(id=entity['id'],revision=entity['revision'])
    db.session.execute(sql('''UPDATE {schema}.retirement_operating_entity SET name=:name,entity_type=:kind,
        registration_number=:registration,country_code=:country,revision=revision+1,updated_at=now(),updated_by_user_id=:uid
        WHERE id=:id AND revision=:revision'''),values)
    return entity['id']
