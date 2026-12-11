"""Shared millimetre geometry and explicit live costing links; preserve legacy records."""
from pathlib import Path
from alembic import op

revision = 'protrade_geometry_027'
down_revision = 'protrade_dynamic_prices_026'
branch_labels = None
depends_on = None


def upgrade():
    connection = op.get_bind().execution_options(stream_results=False)
    connection.exec_driver_sql((Path(__file__).resolve().parents[1] / 'sql' / 'protrade_geometry_027_schema.sql').read_text(encoding='utf-8'))


def downgrade():
    raise RuntimeError('Forward-only: preserve permanent structural IDs and captured measurements.')
