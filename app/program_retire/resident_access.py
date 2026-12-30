"""Resident data requires explicit home administration or current manager/reception authority."""
from functools import wraps
from flask import abort,g,request
from flask_login import current_user,login_required
from app.extensions import db
from app.models.retire import RetirementOrganisation as Home,RetirementMembership as Member,RetirementRelationship as Relationship,RetirementStaffRoleAssignment as Assignment,RetirementRole as Role
from .home_access import commercial_admin,member_schema_ready
from .authority import is_owner

RESIDENT_ROLES=('facility_manager','administration_reception')


def authorised(home_id,lock=False):
    if commercial_admin(home_id,lock=lock):return True
    if not member_schema_ready(association_writes=False):return False
    query=Member.query.filter_by(organisation_id=home_id,user_id=current_user.id)
    if lock:query=query.with_for_update().populate_existing()
    member=query.first()
    if is_owner(member):return True
    if not member or member.association_approved_at is None or member.status not in (None,'active') or not member_schema_ready(True,association_writes=False):return False
    roles=db.session.query(Assignment.id).join(Relationship,Relationship.id==Assignment.relationship_id).join(Role,Role.id==Assignment.role_id).filter(
        Relationship.membership_id==member.id,Relationship.kind=='staff',Relationship.withdrawn_at.is_(None),Assignment.withdrawn_at.is_(None),Role.code.in_(RESIDENT_ROLES))
    if lock:roles=roles.with_for_update(of=(Relationship,Assignment))
    return roles.first() is not None


def resident_access(view):
    @wraps(view)
    @login_required
    def wrapped(organisation_id,*args,**kwargs):
        home=Home.query.filter_by(id=organisation_id)
        if request.method=='POST':
            from .payment_storage import sql
            db.session.execute(sql("SET LOCAL lock_timeout='5s'"))
            home=home.with_for_update().populate_existing()
        home=home.first_or_404()
        if not authorised(organisation_id,lock=request.method=='POST'):abort(403)
        g.retirement_organisation=home
        return view(organisation_id,*args,**kwargs)
    return wrapped
