"""Resident/home/staff authority and private record protection; never inferred from admin."""
from datetime import datetime,timezone,date,timedelta
from calendar import monthrange
from zoneinfo import ZoneInfo,ZoneInfoNotFoundError
from uuid import uuid4,UUID
import hashlib,json
from flask import abort,current_app,g,request
from flask_login import current_user
from itsdangerous import URLSafeTimedSerializer,BadSignature
from cryptography.fernet import InvalidToken
from app.extensions import db
from app.franchise_crypto import encrypt_private,decrypt_private,ProfileProtectionError
from app.models.retire import STAFF_ROLE_CODES
from .authority import owner_for
from .payment_storage import sql

EMPLOYMENT=(('full_time','Full-time'),('part_time','Part-time'),('contracted','Contracted professional / service provider'))
PROFESSIONS=(('none','Not a clinical professional'),('nurse','Nurse'),('social_worker','Social worker'),('other','Other authorised professional'))
SERVICES=(('general','General resident duty'),('nursing','Nursing service'),('social_work','Social work service'),('professional','Other professional service'))
TABLES=('retirement_staff_profile','retirement_care_assignment','retirement_care_visit','retirement_care_addendum','retirement_care_action','retirement_care_audit','retirement_care_output_email')


def ready():
    cached=getattr(g,'rcm_care_ready',None)
    if cached is not None:return cached
    required={TABLES[0]:{'staff_id','organisation_id','employment_type','professional_kind','professional_capacity','registration_number','verified_at','verified_by_user_id','revision'},
      TABLES[1]:{'id','organisation_id','staff_id','resident_id','duty','service_kind','can_document','first_due','time_zone','frequency_unit','frequency_value','end_date','closed_at','closed_by_user_id','close_reason','created_at','created_by_user_id'},
      TABLES[2]:{'id','organisation_id','resident_id','staff_id','assignment_id','scheduled_at','actual_at','professional_user_id','professional_name','professional_capacity','registration_number','service_kind','clinical','private_payload','operator_recommendation','follow_up_due','recorded_at','capture_key'},
      TABLES[3]:{'id','organisation_id','resident_id','staff_id','visit_id','author_user_id','private_payload','follow_up_closed','recorded_at','capture_key'},
      TABLES[4]:{'id','organisation_id','resident_id','staff_id','visit_id','assignment_id','scheduled_at','action_text','status','next_action_date','actor_user_id','recorded_at','capture_key'},
      TABLES[5]:{'id','organisation_id','actor_user_id','action','object_key','details','recorded_at','capture_key'},
      TABLES[6]:{'request_key','organisation_id','user_id','report_digest','status','created_at','finished_at'}}
    found={t:set() for t in required}
    for table,column in db.session.execute(sql("SELECT table_name,column_name FROM information_schema.columns WHERE table_schema='public' AND table_name=ANY(:tables)"),dict(tables=list(required))):found[table].add(column)
    result=all(names<=found[t] for t,names in required.items())
    if result:
        names=['rcm_care_visit_history','rcm_care_addendum_history','rcm_care_action_history','rcm_care_audit_history','rcm_staff_profile_scope_guard','rcm_care_assignment_guard','rcm_care_visit_scope_guard','rcm_care_addendum_author_guard','rcm_care_action_scope_guard']
        result=db.session.scalar(sql("SELECT count(*) FROM pg_trigger WHERE NOT tgisinternal AND tgenabled='O' AND tgname=ANY(:names) AND tgrelid IN (SELECT oid FROM pg_class WHERE relnamespace='public'::regnamespace AND relname=ANY(:tables))"),dict(names=names,tables=list(required)))==9
    g.rcm_care_ready=result;return result


def require_ready():
    if not ready():abort(503,description='Professional staff, duties and care storage await separately approved migration 017. No records have been changed.')


def settings():
    db.session.execute(sql("SET LOCAL TIME ZONE 'UTC'"))
    if request.method=='POST':
        db.session.execute(sql("SET LOCAL lock_timeout='5s'"));db.session.execute(sql("SET LOCAL statement_timeout='60s'"))


def operator_home(home_id):
    settings();return owner_for(home_id,lock=request.method=='POST')


def profile(home_id,staff_id,lock=False):
    if not ready():return None
    row=db.session.execute(sql('SELECT * FROM {schema}.retirement_staff_profile WHERE organisation_id=:home AND staff_id=:staff'+(' FOR UPDATE' if lock else '')),dict(home=home_id,staff=staff_id)).mappings().one_or_none()
    return dict(row) if row else None


def staff_for(home_id,clinical=False,lock=False):
    if not current_user.is_authenticated:abort(401)
    require_ready();settings()
    statement='''SELECT s.id,s.name,s.status,s.ait_user_id,p.professional_kind,p.professional_capacity,p.registration_number,p.verified_at,
      EXISTS(SELECT 1 FROM {schema}.retirement_membership m JOIN {schema}.retirement_relationship rel ON rel.membership_id=m.id
       JOIN {schema}.retirement_staff_role_assignment d ON d.relationship_id=rel.id JOIN {schema}.retirement_role role ON role.id=d.role_id
       WHERE m.organisation_id=s.organisation_id AND m.user_id=:uid AND m.association_approved_at IS NOT NULL AND (m.status IS NULL OR m.status='active')
       AND rel.kind='staff' AND rel.withdrawn_at IS NULL AND d.withdrawn_at IS NULL AND role.code='care_staff') AS care_role
      FROM {schema}.retirement_staff s JOIN {schema}.retirement_staff_profile p ON p.staff_id=s.id AND p.organisation_id=s.organisation_id
      WHERE s.organisation_id=:home AND s.ait_user_id=:uid AND s.status='Active'
       AND EXISTS(SELECT 1 FROM {schema}.retirement_membership m JOIN {schema}.retirement_relationship rel ON rel.membership_id=m.id
        JOIN {schema}.retirement_staff_role_assignment d ON d.relationship_id=rel.id JOIN {schema}.retirement_role role ON role.id=d.role_id
        WHERE m.organisation_id=s.organisation_id AND m.user_id=:uid AND m.association_approved_at IS NOT NULL AND (m.status IS NULL OR m.status='active')
         AND rel.kind='staff' AND rel.withdrawn_at IS NULL AND d.withdrawn_at IS NULL AND role.code=ANY(:roles))'''
    args=dict(home=home_id,uid=current_user.id,roles=list(STAFF_ROLE_CODES))
    row=db.session.execute(sql(statement),args).mappings().one_or_none()
    if not row:abort(403)
    if lock:
        db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
        db.session.execute(sql("SET LOCAL statement_timeout='30s'"))
        db.session.execute(sql('SELECT id FROM {schema}.retirement_organisation WHERE id=:home FOR UPDATE'),dict(home=home_id)).one()
        row=db.session.execute(sql(statement),args).mappings().one_or_none()
        if not row:abort(403)
    if clinical and not (row['care_role'] and row['verified_at'] and row['professional_kind']!='none'):abort(403)
    return dict(row)


def stamp(value):return value.astimezone(timezone.utc).isoformat()
def version(value):return hashlib.sha256(json.dumps(value,sort_keys=True,default=str).encode()).hexdigest()
def signer():return URLSafeTimedSerializer(current_app.secret_key,salt='ait-rcm-staff-care-v1')


def token(home_id,operation,target,state='new'):
    return signer().dumps(dict(user=current_user.id,home=home_id,operation=operation,target=str(target),state=state,key=str(uuid4())))


def validate(token_value,home_id,operation,target,state='new'):
    try:claim=signer().loads(token_value or '',max_age=7200)
    except BadSignature:abort(409,description='This form expired or changed. Reload before saving.')
    if any(claim.get(k)!=v for k,v in dict(user=current_user.id,home=home_id,operation=operation,target=str(target),state=state).items()):abort(409,description='The home, account or record changed. Reload before saving.')
    try:key=str(UUID(claim['key']))
    except (ValueError,KeyError,TypeError):abort(400)
    if db.session.scalar(sql('SELECT count(*) FROM {schema}.retirement_care_audit WHERE capture_key=:key'),dict(key=key)):abort(409,description='This Save was already recorded; retrieve the saved record.')
    return key


def audit(home_id,key,operation,target,details):
    # Never pass private clinical narrative or decrypted payload into this log.
    db.session.execute(sql('INSERT INTO {schema}.retirement_care_audit(organisation_id,actor_user_id,action,object_key,details,capture_key) VALUES(:home,:uid,:action,:target,CAST(:details AS jsonb),:key)'),dict(home=home_id,uid=current_user.id,action=operation,target=str(target),details=json.dumps(details,sort_keys=True,default=str),key=key))


def zone(name):
    try:return ZoneInfo(name)
    except (ZoneInfoNotFoundError,ValueError,TypeError):raise ValueError('Enter a valid IANA time zone, for example UTC or Africa/Johannesburg.')


def local_time(value,time_zone):
    tz=zone(time_zone)
    if value.tzinfo is not None:return value.astimezone(timezone.utc)
    a=value.replace(tzinfo=tz,fold=0);b=value.replace(tzinfo=tz,fold=1)
    if a.utcoffset()!=b.utcoffset() or a.astimezone(timezone.utc).astimezone(tz).replace(tzinfo=None)!=value:
        raise ValueError('This local time is ambiguous or unavailable during a clock change. Use an unambiguous time.')
    return a.astimezone(timezone.utc)


def scheduled(assignment,through):
    anchor=assignment['first_due'].astimezone(zone(assignment['time_zone'])).replace(tzinfo=None)
    for n in range(5001):
        if n==5000:abort(409,description='This schedule exceeds the display limit. Close/amend the old schedule; no occurrences were silently omitted.')
        value=n*assignment['frequency_value'];unit=assignment['frequency_unit']
        if unit=='once' and n:return
        if unit in ('days','weeks'):local=anchor+timedelta(days=value*(7 if unit=='weeks' else 1))
        elif unit=='months':
            index=anchor.year*12+anchor.month-1+value;y,m=divmod(index,12);m+=1
            local=anchor.replace(year=y,month=m,day=min(anchor.day,monthrange(y,m)[1]))
        else:local=anchor
        due=local_time(local,assignment['time_zone'])
        if due>through or (assignment['end_date'] and local.date()>assignment['end_date']) or (assignment['closed_at'] and due>assignment['closed_at']):return
        yield due


def require_occurrence(assignment,due):
    if due.tzinfo is None:abort(400)
    due=due.astimezone(timezone.utc)
    if not any(value==due for value in scheduled(assignment,due)):abort(404)
    return due


def protect(home_id,resident_id,staff_id,fields):
    try:return encrypt_private(json.dumps(dict(home=home_id,resident=resident_id,staff=staff_id,fields=fields),sort_keys=True))
    except ProfileProtectionError:abort(503,description='Private record protection is unavailable. No care record was saved.')


def reveal(ciphertext,home_id,resident_id,staff_id):
    try:
        value=json.loads(decrypt_private(ciphertext))
        if (value.get('home'),value.get('resident'),value.get('staff'))!=(home_id,resident_id,staff_id):raise ValueError()
        return value['fields']
    except (ProfileProtectionError,InvalidToken,ValueError,KeyError,TypeError):abort(503,description='This private record cannot be securely retrieved. The original is preserved; contact AIT Admin.')
