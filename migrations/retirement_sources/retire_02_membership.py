"""Retirement roles and memberships. SOURCE ONLY: provisioning requires approval.

Historical Alembic reconciliation is parked. Do not execute the historical chain.
Includes initial owner memberships for existing Stage 1 organisations.
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert

revision = "retire_02_membership"
down_revision = "retire_01_organisation"
branch_labels = None
depends_on = None

ROLES = (
    ("organisation_owner", "Organisation Admin / Owner"),
    ("facility_manager", "Facility Manager"),
    ("care_staff", "Care Staff"),
    ("administration_reception", "Administration / Reception"),
    ("finance", "Finance"),
    ("kitchen_catering", "Kitchen / Catering"),
)


class ProvisioningConflict(ValueError):
    """Existing Retirement data conflicts with the canonical establishment state."""


def establish_roles(connection, roles):
    """Validate/preserve existing codes; insert missing codes without fixed IDs.

    Caller must own a transaction and roll it back on ANY failure. No commit here.
    Conflict-safe insertion also handles another transaction inserting a missing code.
    """
    established = {}
    for code, name in ROLES:
        query = sa.select(roles).where(roles.c.code == code).with_for_update()
        row = connection.execute(query).mappings().one_or_none()
        if row is None:
            connection.execute(insert(roles).values(code=code, name=name)
                               .on_conflict_do_nothing(index_elements=[roles.c.code]))
            row = connection.execute(query).mappings().one()
        if row["name"] != name:
            raise ProvisioningConflict(f"Retirement role {code!r} has a conflicting name; refusing to overwrite it")
        established[code] = row["id"]
    return established


def backfill_owner_memberships(connection, organisations, members, owner_role_id):
    """Preserve valid owners, insert missing owners and reject conflicting state.

    owner_role_id must come from establish_roles, never a hard-coded number.
    Existing review metadata is preserved. New owner rows have no review metadata.
    Caller must roll back the entire provisioning transaction on any exception.
    """
    for organisation in connection.execute(sa.select(organisations).with_for_update()).mappings():
        organisation_id = organisation["id"]
        owner_user_id = organisation["owner_user_id"]
        query = sa.select(members).where(
            members.c.organisation_id == organisation_id,
            sa.or_(members.c.user_id == owner_user_id, members.c.approved_role_id == owner_role_id),
        ).with_for_update()
        existing = connection.execute(query).mappings().all()
        if any(row["user_id"] != owner_user_id for row in existing):
            raise ProvisioningConflict(f"Retirement organisation {organisation_id} has an owner role assigned to a non-owner")
        if not existing:
            connection.execute(insert(members).values(
                organisation_id=organisation_id, user_id=owner_user_id,
                status="active", approved_role_id=owner_role_id, requested_role_id=None,
                reviewed_at=None, reviewed_by_user_id=None, review_reason=None,
            ).on_conflict_do_nothing(index_elements=[members.c.organisation_id, members.c.user_id]))
            existing = connection.execute(query).mappings().all()
        if len(existing) != 1 or any(
            row["user_id"] != owner_user_id or row["status"] != "active"
            or row["approved_role_id"] != owner_role_id or row["requested_role_id"] is not None
            for row in existing
        ):
            raise ProvisioningConflict(f"Retirement organisation {organisation_id} has a conflicting owner membership; refusing to repair it")


def upgrade():
    roles = op.create_table(
        "retirement_role",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("code", sa.String(64), nullable=False),
        sa.Column("name", sa.String(100), nullable=False),
        sa.UniqueConstraint("code"),
    )
    members = op.create_table(
        "retirement_membership",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("organisation_id", sa.Integer(), sa.ForeignKey("retirement_organisation.id"), nullable=False),
        sa.Column("user_id", sa.Integer(), sa.ForeignKey("user.id"), nullable=False),
        sa.Column("requested_role_id", sa.Integer(), sa.ForeignKey("retirement_role.id")),
        sa.Column("approved_role_id", sa.Integer(), sa.ForeignKey("retirement_role.id")),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("requested_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("reviewed_at", sa.DateTime(timezone=True)),
        sa.Column("reviewed_by_user_id", sa.Integer(), sa.ForeignKey("user.id")),
        sa.Column("review_reason", sa.Text()),
        sa.UniqueConstraint("organisation_id", "user_id", name="uq_retirement_membership_org_user"),
        sa.CheckConstraint("status IN ('pending', 'active', 'denied', 'disabled')", name="ck_retirement_membership_status"),
        sa.CheckConstraint("status != 'active' OR approved_role_id IS NOT NULL", name="ck_retirement_membership_active_role"),
        sa.CheckConstraint("status NOT IN ('pending', 'denied') OR approved_role_id IS NULL", name="ck_retirement_membership_unapproved_role"),
    )
    op.create_index("ix_retirement_membership_org_status", "retirement_membership", ["organisation_id", "status"])
    op.create_index("ix_retirement_membership_user_id", "retirement_membership", ["user_id"])
    # Data establishment is reusable; schema creation above remains a one-time step.
    # Never invoke upgrade() to replay the historical migration chain.
    connection = op.get_bind()
    role_ids = establish_roles(connection, roles)
    organisations = sa.table("retirement_organisation", sa.column("id"), sa.column("owner_user_id"))
    backfill_owner_memberships(connection, organisations, members, role_ids["organisation_owner"])



def downgrade():
    op.drop_index("ix_retirement_membership_user_id", table_name="retirement_membership")
    op.drop_index("ix_retirement_membership_org_status", table_name="retirement_membership")
    op.drop_table("retirement_membership")
    op.drop_table("retirement_role")
