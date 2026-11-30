"""Permanent PM customer codes and protected lifecycle/test provenance. Forward only."""
from alembic import op
import sqlalchemy as sa
revision='pm_debtor_lifecycle_001'
down_revision='pm_soa_004'
depends_on='pm_tenant_002'
branch_labels=None


def upgrade():
    bind=op.get_bind()
    if bind.dialect.name!='postgresql':raise RuntimeError('PostgreSQL required')
    schema=bind.scalar(sa.text('SELECT current_schema()'))
    q=bind.dialect.identifier_preparer.quote
    for column in [sa.Column('customer_code',sa.String(32)),
        sa.Column('pm_archived_at',sa.DateTime(timezone=True)),
        sa.Column('pm_lifecycle_history',sa.JSON(),nullable=False,server_default=sa.text("'[]'")),
        sa.Column('pm_test_origin',sa.JSON())]:op.add_column('bil_tenant',column)
    # Fixed three-letter prefix + complete decimal PK is globally injective.
    op.execute("""UPDATE bil_tenant SET customer_code=
        rpad(left(upper(regexp_replace(coalesce(name,''),'[^[:alpha:]]','','g')),3),3,'X') ||
        CASE WHEN length(id::text)<3 THEN lpad(id::text,3,'0') ELSE id::text END""")
    op.alter_column('bil_tenant','customer_code',nullable=False)
    op.create_unique_constraint('uq_pm_customer_code','bil_tenant',['customer_code'])
    op.create_check_constraint('ck_pm_customer_code','bil_tenant',"customer_code ~ '^[[:alpha:]]{3}[0-9]{3,}$' AND customer_code=upper(customer_code) AND substring(customer_code FROM 4)::bigint=id")
    op.create_check_constraint('ck_pm_lifecycle_history','bil_tenant',"json_typeof(pm_lifecycle_history)='array'")
    # Old archival markers remain visible; date was never recorded, so do not invent one.
    fn=q(schema)+'.pm_customer_code_guard'
    op.execute("""CREATE FUNCTION """+fn+"""() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF TG_OP='INSERT' THEN
        NEW.customer_code := rpad(left(upper(regexp_replace(coalesce(NEW.name,''),'[^[:alpha:]]','','g')),3),3,'X') ||
          CASE WHEN length(NEW.id::text)<3 THEN lpad(NEW.id::text,3,'0') ELSE NEW.id::text END;
      ELSE
        IF NEW.customer_code IS DISTINCT FROM OLD.customer_code THEN
          RAISE EXCEPTION 'Assigned PM customer code is permanent';
        END IF;
        IF NOT (NEW.pm_lifecycle_history::jsonb @> OLD.pm_lifecycle_history::jsonb) THEN
          RAISE EXCEPTION 'PM lifecycle history is append-only';
        END IF;
        IF NEW.pm_test_origin::text IS DISTINCT FROM OLD.pm_test_origin::text THEN
          RAISE EXCEPTION 'Test provenance is assigned only at creation';
        END IF;
      END IF;
      RETURN NEW;
    END $$""")
    op.execute('CREATE TRIGGER pm_customer_code_guard BEFORE INSERT OR UPDATE ON bil_tenant FOR EACH ROW EXECUTE FUNCTION '+fn+'()')
    op.create_table('bil_pm_test_record',
        sa.Column('tenant_id',sa.Integer(),sa.ForeignKey('bil_tenant.id'),nullable=False),
        sa.Column('table_name',sa.String(64),nullable=False),
        sa.Column('record_id',sa.BigInteger(),nullable=False),
        sa.Column('fingerprint',sa.String(64),nullable=False),
        sa.PrimaryKeyConstraint('tenant_id','table_name','record_id'))
    # Audit survives test-only account removal. No FK to the deleted identity.
    op.create_table('bil_pm_test_cleanup',sa.Column('id',sa.String(36),primary_key=True),
        sa.Column('tenant_id',sa.Integer(),nullable=False),sa.Column('manager_id',sa.Integer(),nullable=False),
        sa.Column('admin_id',sa.Integer(),nullable=False),sa.Column('customer_code',sa.String(32),nullable=False),
        sa.Column('inventory',sa.JSON(),nullable=False),sa.Column('reason',sa.Text(),nullable=False),
        sa.Column('deleted_at',sa.DateTime(timezone=True),nullable=False,server_default=sa.func.now()))


def downgrade():
    raise RuntimeError('Forward-only: preserve permanent codes and lifecycle audit.')
