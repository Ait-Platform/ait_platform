"""Explicit operator grant to an existing AIT account; general joining stays suspended."""
import json
from flask import abort,flash,redirect,render_template,request,url_for
from flask_login import current_user
from flask_wtf import FlaskForm
from wtforms import BooleanField,HiddenField,IntegerField,SelectMultipleField,StringField
from wtforms.validators import DataRequired,Email,Length,NumberRange,Optional
from sqlalchemy.exc import IntegrityError,OperationalError
from app.extensions import db
from app.models.auth import User
from app.models.retire import RetirementMembership as Member,RetirementRelationship as Relationship,RetirementRole as Role,RetirementStaffRoleAssignment as Duty,STAFF_ROLE_CODES,utcnow
from . import retire_bp,care_access as care
from .authority import mutate,revision
from .home_access import home_administrator_required
from .payment_storage import sql


class StaffAccessForm(FlaskForm):
    user_id=IntegerField('Existing AIT User ID',validators=[DataRequired(),NumberRange(min=1)])
    registered_email=StringField('Registered email (new link verification)',validators=[Optional(),Email(),Length(max=254)])
    duties=SelectMultipleField('Authorised staff duties',coerce=int,validators=[DataRequired()])
    verified=BooleanField('I verified this account, identity, purpose and authority')
    reconsider=BooleanField('I explicitly reconsider the previous declined or disabled staff access')
    reason=StringField('Reason (optional)',validators=[Optional(),Length(max=1000)])
    token=HiddenField()


@retire_bp.route('/organisations/<int:organisation_id>/staff/<int:staff_id>/access',methods=['GET','POST'])
@home_administrator_required
def staff_access(organisation_id,staff_id):
    care.require_ready();home=care.operator_home(organisation_id)
    staff=db.session.execute(sql('SELECT * FROM {schema}.retirement_staff WHERE organisation_id=:home AND id=:id'+(' FOR UPDATE' if request.method=='POST' else '')),dict(home=organisation_id,id=staff_id)).mappings().one_or_none()
    if not staff:abort(404)
    form=StaffAccessForm();form.duties.choices=[(r.id,r.name) for r in Role.query.filter(Role.code.in_(STAFF_ROLE_CODES)).order_by(Role.id)]
    person=None;reconsider=False;member=None;state=None
    if request.method=='GET' and staff['ait_user_id']:form.user_id.data=staff['ait_user_id']
    if request.method=='POST':
        # Lookup does not grant authority or expose a directory of unrelated users.
        try:uid=int(request.form.get('user_id',''))
        except ValueError:uid=0
        person=db.session.get(User,uid) if uid>0 else None
        email=(form.registered_email.data or '').strip().casefold()
        if not person or not person.is_active or (staff['ait_user_id']!=uid and (not email or email!=(person.email or '').strip().casefold())):
            person=None;form.user_id.errors=['Account verification failed. Confirm the AIT User ID and registered email.']
        elif staff['ait_user_id'] not in (None,uid):
            person=None;form.user_id.errors=['This staff record is already linked. Preserve the original account and review its explicit withdrawal before replacement.']
        if person:
            member=Member.query.filter_by(organisation_id=organisation_id,user_id=uid).with_for_update().populate_existing().first()
            decline=db.session.scalar(sql("SELECT EXISTS(SELECT 1 FROM {schema}.retirement_join_request r JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id WHERE r.organisation_id=:home AND w.user_id=:uid AND r.relationship_kind='staff' AND r.decision='decline')"),dict(home=organisation_id,uid=uid))
            reconsider=bool((member and member.status in ('denied','disabled')) or decline)
            previous={k:getattr(member,k) for k in ('id','status','requested_role_id','approved_role_id','association_approved_at','association_approved_by_user_id','reviewed_at','reviewed_by_user_id','review_reason')} if member else None
            state=care.version(dict(staff=dict(staff),user=dict(id=person.id,name=person.name,active=person.is_active),member=previous,authority=revision(member.id) if member else 0))
            if request.form.get('action')=='lookup':
                if member:
                    form.duties.data=[r.role_id for r in Duty.query.join(Relationship,Relationship.id==Duty.relationship_id).filter(Relationship.membership_id==member.id,Relationship.kind=='staff',Relationship.withdrawn_at.is_(None),Duty.withdrawn_at.is_(None))]
                form.token.data=care.token(organisation_id,'grant_staff',staff_id,state)
            elif request.form.get('action')=='grant' and form.validate_on_submit():
                if not form.verified.data:form.verified.errors.append('Verify the displayed registered account before granting duties.')
                if reconsider and not form.reconsider.data:form.reconsider.errors.append('Explicit reconsideration is required.')
                if staff['status']!='Active':form.user_id.errors.append('Activate the staff record before granting access.')
                if not form.errors:
                    key=care.validate(form.token.data,organisation_id,'grant_staff',staff_id,state)
                    try:
                        now=utcnow();reason=json.dumps(dict(reason=form.reason.data or 'Explicit operator-authorised Staff account link and duty grant.',identity_verified=True,staff_id=staff_id,previous_membership=previous),default=str)
                        if member is None:
                            member=Member(organisation_id=organisation_id,user_id=uid,status=None,requested_at=now,association_approved_at=now,association_approved_by_user_id=current_user.id)
                            db.session.add(member)
                        elif member.status in ('pending','denied','disabled'):
                            member.status=None;member.requested_role_id=None;member.approved_role_id=None
                        if member.association_approved_at is None:member.association_approved_at=now;member.association_approved_by_user_id=current_user.id
                        db.session.flush()
                        mutate(organisation_id,member.id,revision(member.id),'grant_relationship',kind='staff',reason=reason,commit=False)
                        relationship=Relationship.query.filter_by(membership_id=member.id,kind='staff',withdrawn_at=None).one()
                        for role_id in sorted(set(form.duties.data)):
                            mutate(organisation_id,member.id,revision(member.id),'grant_role',target=relationship.id,role_id=role_id,reason=reason,commit=False)
                        if staff['ait_user_id'] is None:
                            db.session.execute(sql('UPDATE {schema}.retirement_staff SET ait_user_id=:uid,revision=revision+1,updated_at=:now,updated_by_user_id=:actor WHERE organisation_id=:home AND id=:staff'),dict(uid=uid,now=now,actor=current_user.id,home=organisation_id,staff=staff_id))
                        care.audit(organisation_id,key,'grant_staff_access',staff_id,dict(user_id=uid,role_ids=sorted(set(form.duties.data)),previous_membership=previous))
                        db.session.commit();flash('Staff access saved. Existing other relationships and home permissions are preserved. No tokens or payment were required.','success')
                        return redirect(url_for('retire_bp.staff_register',organisation_id=organisation_id))
                    except (IntegrityError,OperationalError):db.session.rollback();abort(409,description='Conflicting account or permission change. Reload; no partial grant was saved.')
                    except Exception:db.session.rollback();raise
            elif request.form.get('action') not in ('lookup','grant'):abort(400)
    return render_template('program_retire/staff_access.html',workspace_title='Staff Access',organisation=home,staff=staff,form=form,person=person,reconsider=reconsider)
