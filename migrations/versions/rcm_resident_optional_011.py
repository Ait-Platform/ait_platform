"""PREPARED ONLY: optional resident details, honest unknown contributions and Add/Save idempotency."""
from alembic import op
import sqlalchemy as sa
revision='rcm_resident_optional_011'
down_revision='rcm_resident_register_010'
branch_labels=None
depends_on=None

DDL="""
ALTER TABLE public.retirement_resident
 ALTER COLUMN surname DROP NOT NULL,
 ALTER COLUMN demographic_digest DROP NOT NULL,
 ALTER COLUMN sex DROP NOT NULL,
 ALTER COLUMN admission_date DROP NOT NULL,
 ALTER COLUMN monthly_contribution DROP NOT NULL,
 ALTER COLUMN contribution_currency DROP NOT NULL;
ALTER TABLE public.retirement_resident DROP CONSTRAINT ck_rcm_resident_name;
ALTER TABLE public.retirement_resident ADD CONSTRAINT ck_rcm_resident_name
 CHECK(length(trim(first_names))>0 AND (surname IS NULL OR length(trim(surname))>0));
ALTER TABLE public.retirement_resident DROP CONSTRAINT ck_rcm_resident_identity_pair;
ALTER TABLE public.retirement_resident ADD CONSTRAINT ck_rcm_resident_identity_pair
 CHECK((identity_ciphertext IS NULL)=(identity_digest IS NULL)
 AND (identity_ciphertext IS NULL)=(identity_last4 IS NULL)
 AND (identity_kind<>'none' OR identity_ciphertext IS NULL));
ALTER TABLE public.retirement_resident ADD CONSTRAINT ck_rcm_resident_contribution_currency
 CHECK(monthly_contribution IS NULL OR contribution_currency IS NOT NULL);
DROP INDEX public.uq_rcm_resident_demographic;
CREATE INDEX ix_rcm_resident_demographic ON public.retirement_resident(organisation_id,demographic_digest)
 WHERE demographic_digest IS NOT NULL;
CREATE TABLE public.retirement_resident_capture (
 request_key varchar(64) PRIMARY KEY,
 organisation_id integer NOT NULL REFERENCES public.retirement_organisation(id),
 resident_id bigint NOT NULL,
 user_id integer NOT NULL REFERENCES public."user"(id),
 created_at timestamptz NOT NULL DEFAULT now(),
 FOREIGN KEY(organisation_id,resident_id) REFERENCES public.retirement_resident(organisation_id,id)
);
"""


def upgrade():
    if not op.get_context().config.attributes.get('rcm_resident_optional_approved'):
        raise RuntimeError('011 is prepared only; verified identity, backup, exact ancestry and separate execution approval required')
    bind=op.get_bind()
    if bind.dialect.name!='postgresql':raise RuntimeError('PostgreSQL required')
    inspector=sa.inspect(bind)
    if not inspector.has_table('retirement_resident',schema='public'):raise RuntimeError('010 resident prerequisites missing')
    if inspector.has_table('retirement_resident_capture',schema='public'):raise RuntimeError('Existing/partial 011 schema requires review; never overwrite')
    columns={column['name']:column for column in inspector.get_columns('retirement_resident',schema='public')}
    required={'id','organisation_id','first_names','surname','demographic_digest','sex','admission_date','monthly_contribution','contribution_currency','identity_kind','identity_ciphertext','identity_digest','identity_last4'}
    if not required<=set(columns):raise RuntimeError('Resident columns differ from reviewed 010')
    for name in ('surname','demographic_digest','sex','admission_date','monthly_contribution','contribution_currency'):
        if columns[name]['nullable']:raise RuntimeError('Unexpected partial/changed optional schema; inspect without replay')
    checks={item['name'] for item in inspector.get_check_constraints('retirement_resident',schema='public')}
    if not {'ck_rcm_resident_name','ck_rcm_resident_identity_pair'}<=checks or 'ck_rcm_resident_contribution_currency' in checks:
        raise RuntimeError('Resident constraints require separate review')
    indexes={item['name'] for item in inspector.get_indexes('retirement_resident',schema='public')}
    if 'uq_rcm_resident_demographic' not in indexes or 'ix_rcm_resident_demographic' in indexes:raise RuntimeError('Existing/partial duplicate index state; stop for review')
    op.execute(sa.text(DDL))


def downgrade():raise RuntimeError('Forward-only: preserve incomplete residents and capture history')
