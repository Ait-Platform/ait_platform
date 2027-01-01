"""Bridge visibility is programme-specific; public RCM registration stays separate."""
from flask_login import current_user
from app.extensions import db
from .payment_storage import sql

VALID_ENROLMENTS=frozenset(('active','completed','paid'))


def bridge_entry_available(enrolments,subject_id):
 if any(row.subject_id==subject_id and str(row.status or '').strip().lower() in VALID_ENROLMENTS for row in enrolments):return True
 from .home_access import member_schema_ready,administrator_homes
 if member_schema_ready(association_writes=False):
  associated=db.session.scalar(sql('''SELECT EXISTS(SELECT 1 FROM {schema}.retirement_membership
   WHERE user_id=:uid AND association_approved_at IS NOT NULL AND (status IS NULL OR status='active'))'''),dict(uid=current_user.id))
  if associated:return True
  from .join_requests import ready
  if ready():
   pending=db.session.scalar(sql('''SELECT EXISTS(SELECT 1 FROM {schema}.retirement_join_request r
    JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id
    WHERE w.user_id=:uid AND COALESCE(to_jsonb(r)->>'decision',
     (SELECT a.decision FROM {schema}.retirement_association_review a WHERE a.organisation_id=r.organisation_id
      AND a.waiting_user_id=w.id ORDER BY a.version DESC LIMIT 1),'pending') NOT IN ('decline','not_ours'))
    OR EXISTS(SELECT 1 FROM {schema}.retirement_membership m WHERE m.user_id=:uid AND m.status='pending'
     AND NOT EXISTS(SELECT 1 FROM {schema}.retirement_join_request r JOIN {schema}.retirement_waiting_user w ON w.id=r.waiting_user_id
      WHERE r.organisation_id=m.organisation_id AND w.user_id=m.user_id))
    OR EXISTS(SELECT 1 FROM {schema}.retirement_waiting_user WHERE user_id=:uid AND discovery_consent)'''),dict(uid=current_user.id))
   if pending:return True
  elif db.session.scalar(sql("SELECT EXISTS(SELECT 1 FROM {schema}.retirement_membership WHERE user_id=:uid AND status='pending')"),dict(uid=current_user.id)):return True
 # Retain legitimate paid-home administrators whose historical setup did not
 # create a normal enrolment. Existing service rechecks saved home authority.
 return bool(administrator_homes())
