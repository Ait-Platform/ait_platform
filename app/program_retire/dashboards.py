"""One request-cached dashboard context service; selections never grant access."""
from flask import abort,g,redirect,render_template,request,session,url_for
from flask_login import current_user,login_required
from app.extensions import db
from app.models.retire import STAFF_ROLE_CODES,RetirementOrganisation as Home
from . import retire_bp
from .home_access import administrator_homes,member_schema_ready
from .payment_storage import sql

LABELS={'administrator':'Administrator','staff':'Staff','resident':'Resident','family_representative':'Family / Representative','prospective_resident':'Prospective Resident','visitor':'Visitor'}
PERSONAL={'resident':('Personal Accounts','Care & Wellbeing','Meals','Activities','Assistance'),
 'family_representative':('Linked Resident Information','Family Communication','Assistance'),
 'prospective_resident':('Accommodation Information','Fees Information','Admission Enquiries'),
 'visitor':('General Information','Visiting Arrangements')}
DUTIES={'facility_manager':('Resident Management','Accommodation','Care & Wellbeing','Meals & Kitchen','Accounts','Operations','Management Dashboard'),
 'administration_reception':('Resident Management','Operations'),'care_staff':('Care & Wellbeing',),
 'finance':('Accounts',),'kitchen_catering':('Meals & Kitchen',)}


def contexts():
 cached=getattr(g,'rcm_dashboard_contexts',None)
 if cached is not None:return cached
 homes={row['id']:dict(id=row['id'],name=row['name'],roles={'administrator':[]},membership_id=None) for row in administrator_homes()}
 if member_schema_ready(True,association_writes=False):
  rows=db.session.execute(sql('''SELECT h.id,h.name,m.id AS membership_id,rel.kind,role.code
   FROM {schema}.retirement_membership m JOIN {schema}.retirement_organisation h ON h.id=m.organisation_id
   JOIN {schema}.retirement_relationship rel ON rel.membership_id=m.id AND rel.withdrawn_at IS NULL
   LEFT JOIN {schema}.retirement_staff_role_assignment a ON a.relationship_id=rel.id AND a.withdrawn_at IS NULL
   LEFT JOIN {schema}.retirement_role role ON role.id=a.role_id
   WHERE m.user_id=:uid AND m.association_approved_at IS NOT NULL AND (m.status IS NULL OR m.status='active')
   ORDER BY h.name,h.id,rel.kind,role.code'''),dict(uid=current_user.id)).mappings()
  for row in rows:
   if row['kind'] not in LABELS or row['kind']=='administrator':continue
   if row['kind']=='staff' and row['code'] not in STAFF_ROLE_CODES:continue
   home=homes.setdefault(row['id'],dict(id=row['id'],name=row['name'],roles={},membership_id=row['membership_id']))
   home['membership_id']=row['membership_id'];roles=home['roles'].setdefault(row['kind'],[])
   if row['code'] in STAFF_ROLE_CODES and row['code'] not in roles:roles.append(row['code'])
 g.rcm_dashboard_contexts=homes
 return homes


def pending_homes():
 # Preserve legacy membership requests and retrieve directed relationship kinds;
 # a display label never grants a role or changes a request.
 rows={row['id']:dict(row,requested_kinds=['staff'] if row['requested_role_code'] in STAFF_ROLE_CODES else []) for row in db.session.execute(sql('''SELECT h.id,h.name,m.status,role.code AS requested_role_code
  FROM {schema}.retirement_membership m JOIN {schema}.retirement_organisation h ON h.id=m.organisation_id
  LEFT JOIN {schema}.retirement_role role ON role.id=m.requested_role_id
  WHERE m.user_id=:uid ORDER BY h.name'''),dict(uid=current_user.id)).mappings()} if member_schema_ready(association_writes=False) else {}
 from .join_requests import ready
 if ready():
  for row in db.session.execute(sql('''SELECT DISTINCT h.id,h.name,r.relationship_kind,'Pending administrator approval'::text AS status
   FROM {schema}.retirement_join_request r JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id
   JOIN {schema}.retirement_organisation h ON h.id=r.organisation_id WHERE w.user_id=:uid
   ORDER BY h.name,h.id,r.relationship_kind'''),dict(uid=current_user.id)).mappings():
   home=rows.setdefault(row['id'],dict(id=row['id'],name=row['name'],status=row['status'],requested_kinds=[]))
   if row['relationship_kind'] not in home['requested_kinds']:home['requested_kinds'].append(row['relationship_kind'])
 for home in rows.values():
  home['applicant_role']=', '.join(LABELS[kind] for kind in home['requested_kinds'] if kind in LABELS)
 return [row for key,row in rows.items() if key not in contexts()]


def selection():
 chosen=request.args.get('home_id',type=int);items=contexts()
 if chosen is not None and chosen not in items:abort(403)
 return render_template('program_retire/dashboard_selection.html',workspace_title='My Retirement Homes',
  homes=[row for key,row in sorted(items.items(),key=lambda item:(item[1]['name'].casefold(),item[0])) if chosen is None or key==chosen],
  pending=pending_homes(),labels=LABELS,is_administrator=any('administrator' in row['roles'] for row in items.values()))


def destination():
 items=contexts()
 if len(items)==1:
  home=next(iter(items.values()))
  if len(home['roles'])==1:return redirect(url_for('retire_bp.dashboard',organisation_id=home['id'],role=next(iter(home['roles']))))
 return redirect(url_for('retire_bp.my_homes'))


def dashboard(home_id):
 items=contexts();home=items.get(home_id)
 if home is None:
  if request.args.get('role'):abort(403)
  return redirect(url_for('retire_bp.my_homes'))
 role=request.args.get('role') or None
 if role is None:
  saved=session.get('rcm_selected_role')
  if isinstance(saved,dict) and saved.get('user_id')==current_user.id and saved.get('home_id')==home_id and saved.get('role') in home['roles']:role=saved['role']
 if role is None:
  if len(home['roles'])!=1:return redirect(url_for('retire_bp.my_homes',home_id=home_id))
  role=next(iter(home['roles']))
 if role not in home['roles']:abort(403)
 session['rcm_selected_home']=dict(user_id=current_user.id,home_id=home_id)
 session['rcm_selected_role']=dict(user_id=current_user.id,home_id=home_id,role=role)
 from .routes import MODULES
 modules=MODULES if role=='administrator' else tuple(dict.fromkeys(name for duty in home['roles'][role] for name in DUTIES.get(duty,()))) if role=='staff' else PERSONAL[role]
 tiles=[]
 for name in modules:
  href=None
  if name=='Resident Management' and (role=='administrator' or set(home['roles'][role])&{'facility_manager','administration_reception'}):href=url_for('retire_bp.resident_register',organisation_id=home_id)
  elif name=='Accounts' and role=='administrator':href=url_for('retire_bp.accounts_hub',organisation_id=home_id)
  elif name=='Staff Management' and role=='administrator':href=url_for('retire_bp.staff_register',organisation_id=home_id)
  elif name=='Family / Representative Access' and role=='administrator':href=url_for('retire_bp.access_requests',organisation_id=home_id,kind='family_representative')
  if name=='Care & Wellbeing' and role=='administrator':href=url_for('retire_bp.care_monitor',organisation_id=home_id)
  tiles.append(dict(name=name,href=href))
 if role=='staff':
  tiles=[dict(name=label,href=url_for('retire_bp.staff_duties',organisation_id=home_id,view=view)) for view,label in (('duties','My Duties'),('schedule','Visit Schedule'),('completed','Completed Duties'))]
 linked=[]
 from .access_requests import extended_ready
 if role in ('resident','family_representative') and extended_ready():
  from .representative_access import scope_ready,PERMISSIONS
  if role=='resident' or scope_ready():
   scope_join='JOIN {schema}.retirement_representative_scope scope ON scope.link_id=link.id' if role=='family_representative' else ''
   permissions='scope.permissions' if role=='family_representative' else "ARRAY[]::text[]"
   linked=[dict(row) for row in db.session.execute(sql('''SELECT r.reference,r.first_names,r.surname,'''+permissions+''' AS permissions
    FROM {schema}.retirement_resident_access_link link '''+scope_join+'''
    JOIN {schema}.retirement_relationship rel ON rel.id=link.relationship_id AND rel.withdrawn_at IS NULL
    JOIN {schema}.retirement_membership m ON m.id=rel.membership_id
    JOIN {schema}.retirement_resident r ON r.id=link.resident_id AND r.organisation_id=link.organisation_id
    WHERE link.organisation_id=:home AND m.organisation_id=:home AND link.revoked_at IS NULL AND rel.kind=:kind AND m.user_id=:uid
    AND m.association_approved_at IS NOT NULL AND (m.status IS NULL OR m.status='active') ORDER BY r.reference'''),dict(home=home_id,kind=role,uid=current_user.id)).mappings()]
  if role=='family_representative':
   allowed={code for person in linked for code in person['permissions']}
   tiles=[dict(name=label,href=None) for code,label in PERMISSIONS if code in allowed]
 return render_template('program_retire/dashboard.html',workspace_title=LABELS[role]+' Dashboard',organisation=home,
  homes=list(items.values()),role=role,role_label=LABELS[role],role_labels=LABELS,role_choices=home['roles'],tiles=tiles,linked_residents=linked)


@retire_bp.get('/homes/<int:home_id>/information')
def home_information(home_id):
 from .home_access import registered_homes
 homes=registered_homes(home_id=home_id,accepting=True)
 if not homes:abort(404)
 role=request.args.get('role','prospective_resident')
 if role not in ('prospective_resident','visitor'):abort(400)
 # General enquiries are public, read-only and never expose private contact,
 # resident, staffing, wallet or subscription records returned by other services.
 return render_template('program_retire/home_information.html',workspace_title=LABELS[role],home_name=homes[0]['name'],topics=PERSONAL[role])
