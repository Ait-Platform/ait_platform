"""Explicit resident-scoped representative grants; never home-wide accounting access."""
from flask import abort, g
from flask_login import current_user
from app.extensions import db
from .payment_storage import sql

PERMISSIONS = (
    ('financial_information', 'Authorised resident financial information'),
    ('care_information', 'Authorised resident care information'),
    ('activities_information', 'Resident activities information'),
    ('communication', 'Resident communication'),
)
PERMISSION_CODES = tuple(code for code, label in PERMISSIONS)


def scope_ready():
    cached = getattr(g, 'rcm_representative_scope_ready', None)
    if cached is not None:
        return cached
    columns = set(db.session.scalars(sql("""SELECT column_name FROM information_schema.columns
        WHERE table_schema='public' AND table_name='retirement_representative_scope'""")))
    ready = {'link_id', 'capacity', 'permissions', 'recorded_at', 'recorded_by_user_id'} <= columns
    if ready:
        ready = db.session.scalar(sql("""SELECT count(*) FROM pg_trigger WHERE
            tgrelid='public.retirement_representative_scope'::regclass AND NOT tgisinternal
            AND tgenabled='O' AND tgname='rcm_representative_scope_guard'""")) == 1
    g.rcm_representative_scope_ready = ready
    return ready


def require_resident_permission(home_id, resident_id, permission):
    """For representative-specific handlers, including future retrieval/output.

    A representative grant is never a staff duty, resident-register permission,
    home Accounts permission or authority over another resident/home.
    """
    if not current_user.is_authenticated or permission not in PERMISSION_CODES or not scope_ready():
        abort(403)
    allowed = db.session.scalar(sql("""SELECT EXISTS(SELECT 1
        FROM {schema}.retirement_representative_scope scope
        JOIN {schema}.retirement_resident_access_link link ON link.id=scope.link_id
        JOIN {schema}.retirement_relationship rel ON rel.id=link.relationship_id
        JOIN {schema}.retirement_membership m ON m.id=rel.membership_id
        WHERE link.organisation_id=:home AND link.resident_id=:resident
        AND m.organisation_id=:home AND m.user_id=:uid
        AND rel.kind='family_representative' AND rel.withdrawn_at IS NULL
        AND m.association_approved_at IS NOT NULL AND (m.status IS NULL OR m.status='active')
        AND link.revoked_at IS NULL AND :permission=ANY(scope.permissions))"""),
        dict(home=home_id, resident=resident_id, uid=current_user.id, permission=permission))
    if not allowed:
        abort(403)
