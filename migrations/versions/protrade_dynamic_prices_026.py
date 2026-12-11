"""Extend the existing Unified Price List for activity items and independent units."""
from alembic import op
import sqlalchemy as sa
revision='protrade_dynamic_prices_026'
down_revision='protrade_project_boq_025'
branch_labels=None
depends_on=None

def upgrade():
    # SQLAlchemy 2 connection options persist. DDL cannot use a server-side cursor.
    op.get_bind().execution_options(stream_results=False)
    op.add_column('protrade_boq_items',sa.Column('activity_code',sa.String(50),nullable=True))
    op.add_column('protrade_boq_items',sa.Column('unit_id',sa.String(24),nullable=True))
    units={'Each':'UNIT-001','m':'UNIT-002','m\u00b2':'UNIT-003','m\u00b3':'UNIT-004','Hour':'UNIT-005','Hours':'UNIT-006','Days':'UNIT-007','kg':'UNIT-008','t':'UNIT-009','Loads':'UNIT-010','Sum':'UNIT-011','Item':'UNIT-012','Bags':'UNIT-013','Litres':'UNIT-014'}
    for label,identifier in units.items():
        op.get_bind().execute(sa.text('UPDATE protrade_boq_items SET unit_id=:identifier WHERE unit=:label'),dict(identifier=identifier,label=label))
    op.drop_constraint('uq_protrade_boq_shop_trade_code','protrade_boq_items',type_='unique')
    op.create_unique_constraint('uq_protrade_boq_shop_trade_code_unit','protrade_boq_items',['shop_id','trade','code','unit'])
    op.drop_constraint('ck_protrade_boq_unit','protrade_boq_items',type_='check')
    op.create_check_constraint('ck_protrade_boq_unit','protrade_boq_items',"unit IN ('Each','m','m\u00b2','m\u00b3','Hour','Hours','Days','kg','t','Loads','Sum','Item','Bags','Litres')")
    op.create_index('ix_protrade_boq_activity_items','protrade_boq_items',['shop_id','activity_code'])
    op.execute(r"CREATE UNIQUE INDEX uq_protrade_boq_capture_description ON protrade_boq_items (shop_id,trade,activity_code,lower(trim(regexp_replace(description,'\s+',' ','g'))),unit) WHERE activity_code IS NOT NULL")

def downgrade():
    raise RuntimeError('Forward-only: independent unit rates and permanent captured item codes must be preserved.')
