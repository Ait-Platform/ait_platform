"""Add ProTrade Project BOQ measurement-based construction costing tables.

Additive, non-destructive PostgreSQL migration:
- Creates six isolated Project BOQ tables:
    1. ``protrade_project_boq`` — project header linked to user, optional business/shop/debtor.
    2. ``protrade_project_node`` — user-defined hierarchy (block / level / component).
    3. ``protrade_project_measurement`` — spreadsheet measurement schedule rows.
    4. ``protrade_project_activity`` — selected component activities.
    5. ``protrade_project_cost_item`` — measurement-linked or manual costing rows.
    6. ``protrade_project_boq_issue`` — immutable issued BOQ snapshots with DB trigger.
- Preserves all existing Standard BOQ, shop, debtor, quote, invoice, SOA, wallet,
  subscription, and Franchisee tables and rows completely untouched.
- Guarded downgrade refuses rollback if issued BOQ snapshots exist unless explicitly empty.
"""
from alembic import op
import sqlalchemy as sa

revision = "protrade_project_boq_025"
down_revision = "protrade_subscription_documents_024"
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql" or op.get_context().as_sql:
        raise RuntimeError("Run online on verified PostgreSQL")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '30s'")

    insp = sa.inspect(bind)
    has_business = insp.has_table("protrade_business")
    has_shops = insp.has_table("mech_shops")
    has_debtor = insp.has_table("debtor")

    if not insp.has_table("protrade_project_boq"):
        op.create_table(
            "protrade_project_boq",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("user_id", sa.Integer(), sa.ForeignKey("user.id", ondelete="RESTRICT"), nullable=False),
            sa.Column("business_id", sa.Integer(), nullable=True),
            sa.Column("shop_id", sa.Integer(), nullable=True),
            sa.Column("debtor_id", sa.Integer(), nullable=True),
            sa.Column("name", sa.String(160), nullable=False),
            sa.Column("project_code", sa.String(60), nullable=True),
            sa.Column("location", sa.String(255), nullable=True),
            sa.Column("description", sa.Text(), nullable=True),
            sa.Column("currency_code", sa.String(10), nullable=False, server_default="ZAR"),
            sa.Column("is_archived", sa.Boolean(), nullable=False, server_default=sa.text("false")),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.CheckConstraint("length(trim(name)) > 0", name="ck_pboq_project_name"),
        )
        op.create_index("ix_pboq_project_user_archived", "protrade_project_boq", ["user_id", "is_archived"])
        op.create_index("ix_pboq_project_user_business", "protrade_project_boq", ["user_id", "business_id"])
        if has_business:
            op.create_foreign_key(
                "fk_pboq_project_business_same_user",
                "protrade_project_boq",
                "protrade_business",
                ["business_id", "user_id"],
                ["id", "user_id"],
                ondelete="RESTRICT",
            )
        if has_shops:
            op.create_foreign_key(
                "fk_pboq_project_shop",
                "protrade_project_boq",
                "mech_shops",
                ["shop_id"],
                ["id"],
                ondelete="SET NULL",
            )
        if has_debtor:
            op.create_foreign_key(
                "fk_pboq_project_debtor",
                "protrade_project_boq",
                "debtor",
                ["debtor_id"],
                ["id"],
                ondelete="SET NULL",
            )

    if not insp.has_table("protrade_project_node"):
        op.create_table(
            "protrade_project_node",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("project_id", sa.Integer(), sa.ForeignKey("protrade_project_boq.id", ondelete="CASCADE"), nullable=False),
            sa.Column("user_id", sa.Integer(), sa.ForeignKey("user.id", ondelete="RESTRICT"), nullable=False),
            sa.Column("parent_id", sa.Integer(), sa.ForeignKey("protrade_project_node.id", ondelete="CASCADE"), nullable=True),
            sa.Column("node_type", sa.String(24), nullable=False),
            sa.Column("name", sa.String(160), nullable=False),
            sa.Column("shape_reference", sa.String(120), nullable=True),
            sa.Column("component_category", sa.String(60), nullable=True),
            sa.Column("sort_order", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("notes", sa.Text(), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.CheckConstraint("node_type IN ('block','level','component')", name="ck_pboq_node_type"),
            sa.CheckConstraint("length(trim(name)) > 0", name="ck_pboq_node_name"),
        )
        op.create_index("ix_pboq_node_project_parent", "protrade_project_node", ["project_id", "parent_id", "sort_order"])

    if not insp.has_table("protrade_project_measurement"):
        op.create_table(
            "protrade_project_measurement",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("project_id", sa.Integer(), sa.ForeignKey("protrade_project_boq.id", ondelete="CASCADE"), nullable=False),
            sa.Column("component_id", sa.Integer(), sa.ForeignKey("protrade_project_node.id", ondelete="CASCADE"), nullable=False),
            sa.Column("user_id", sa.Integer(), sa.ForeignKey("user.id", ondelete="RESTRICT"), nullable=False),
            sa.Column("reference", sa.String(160), nullable=False),
            sa.Column("description", sa.String(255), nullable=True),
            sa.Column("quantity", sa.Numeric(18, 6), nullable=False, server_default="1"),
            sa.Column("length_m", sa.Numeric(18, 6), nullable=True),
            sa.Column("width_m", sa.Numeric(18, 6), nullable=True),
            sa.Column("height_depth_m", sa.Numeric(18, 6), nullable=True),
            sa.Column("direct_linear_m", sa.Numeric(18, 6), nullable=True),
            sa.Column("direct_area_m2", sa.Numeric(18, 6), nullable=True),
            sa.Column("direct_volume_m3", sa.Numeric(18, 6), nullable=True),
            sa.Column("sort_order", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("notes", sa.Text(), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.CheckConstraint("length(trim(reference)) > 0", name="ck_pboq_meas_ref"),
            sa.CheckConstraint("quantity > 0", name="ck_pboq_meas_qty_pos"),
        )
        op.create_index("ix_pboq_meas_component", "protrade_project_measurement", ["project_id", "component_id", "sort_order"])

    if not insp.has_table("protrade_project_activity"):
        op.create_table(
            "protrade_project_activity",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("project_id", sa.Integer(), sa.ForeignKey("protrade_project_boq.id", ondelete="CASCADE"), nullable=False),
            sa.Column("component_id", sa.Integer(), sa.ForeignKey("protrade_project_node.id", ondelete="CASCADE"), nullable=False),
            sa.Column("user_id", sa.Integer(), sa.ForeignKey("user.id", ondelete="RESTRICT"), nullable=False),
            sa.Column("activity_code", sa.String(64), nullable=False),
            sa.Column("activity_name", sa.String(160), nullable=False),
            sa.Column("category", sa.String(60), nullable=False, server_default="general"),
            sa.Column("material_group", sa.String(160), nullable=True),
            sa.Column("unit", sa.String(32), nullable=False, server_default="m3"),
            sa.Column("is_custom", sa.Boolean(), nullable=False, server_default=sa.text("false")),
            sa.Column("sort_order", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.CheckConstraint("length(trim(activity_name)) > 0", name="ck_pboq_act_name"),
        )
        op.create_index("ix_pboq_act_component", "protrade_project_activity", ["project_id", "component_id", "sort_order"])

    if not insp.has_table("protrade_project_cost_item"):
        op.create_table(
            "protrade_project_cost_item",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("project_id", sa.Integer(), sa.ForeignKey("protrade_project_boq.id", ondelete="CASCADE"), nullable=False),
            sa.Column("component_id", sa.Integer(), sa.ForeignKey("protrade_project_node.id", ondelete="CASCADE"), nullable=False),
            sa.Column("activity_id", sa.Integer(), sa.ForeignKey("protrade_project_activity.id", ondelete="CASCADE"), nullable=False),
            sa.Column("measurement_id", sa.Integer(), sa.ForeignKey("protrade_project_measurement.id", ondelete="SET NULL"), nullable=True),
            sa.Column("user_id", sa.Integer(), sa.ForeignKey("user.id", ondelete="RESTRICT"), nullable=False),
            sa.Column("description", sa.String(255), nullable=True),
            sa.Column("unit", sa.String(32), nullable=False, server_default="m3"),
            sa.Column("quantity_mode", sa.String(32), nullable=False, server_default="manual"),
            sa.Column("allowance_factor", sa.Numeric(18, 6), nullable=True),
            sa.Column("sides_count", sa.Numeric(18, 6), nullable=True),
            sa.Column("extra_length_m", sa.Numeric(18, 6), nullable=True),
            sa.Column("extra_width_m", sa.Numeric(18, 6), nullable=True),
            sa.Column("extra_height_m", sa.Numeric(18, 6), nullable=True),
            sa.Column("manual_quantity", sa.Numeric(18, 6), nullable=True),
            sa.Column("rate_mode", sa.String(20), nullable=False, server_default="combined"),
            sa.Column("combined_rate", sa.Numeric(18, 4), nullable=True),
            sa.Column("material_rate", sa.Numeric(18, 4), nullable=True),
            sa.Column("labour_rate", sa.Numeric(18, 4), nullable=True),
            sa.Column("price_list_source", sa.String(80), nullable=True),
            sa.Column("material_spec", sa.String(160), nullable=True),
            sa.Column("notes", sa.Text(), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.CheckConstraint(
                "quantity_mode IN ('linear','area','volume','volume_allowance','surface_sides','activity_dimensions','manual')",
                name="ck_pboq_cost_qty_mode",
            ),
            sa.CheckConstraint("rate_mode IN ('combined','split')", name="ck_pboq_cost_rate_mode"),
        )
        op.create_index("ix_pboq_cost_component", "protrade_project_cost_item", ["project_id", "component_id", "activity_id"])
        op.create_index("ix_pboq_cost_measurement", "protrade_project_cost_item", ["measurement_id"])

    if not insp.has_table("protrade_project_boq_issue"):
        op.create_table(
            "protrade_project_boq_issue",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("project_id", sa.Integer(), sa.ForeignKey("protrade_project_boq.id", ondelete="RESTRICT"), nullable=False),
            sa.Column("user_id", sa.Integer(), sa.ForeignKey("user.id", ondelete="RESTRICT"), nullable=False),
            sa.Column("issue_number", sa.String(64), nullable=False),
            sa.Column("report_type", sa.String(40), nullable=False),
            sa.Column("scope_type", sa.String(40), nullable=False),
            sa.Column("scope_label", sa.String(255), nullable=False),
            sa.Column("currency_code", sa.String(10), nullable=False, server_default="ZAR"),
            sa.Column("total_cost", sa.Numeric(18, 2), nullable=False, server_default="0"),
            sa.Column("incomplete_count", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("snapshot_json", sa.Text(), nullable=False),
            sa.Column("issued_by_name", sa.String(160), nullable=True),
            sa.Column("issued_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("CURRENT_TIMESTAMP")),
            sa.UniqueConstraint("project_id", "issue_number", name="uq_pboq_issue_number"),
        )
        op.create_index("ix_pboq_issue_project", "protrade_project_boq_issue", ["project_id", "issued_at"])

    # Database-level immutability guard for issued Project BOQ snapshots.
    target_schema = bind.execute(sa.text("SELECT current_schema()")).scalar() or "public"
    qualified_fn = f'"{target_schema}".protrade_project_boq_issue_immutable_fn'
    op.execute(
        f"""
        CREATE OR REPLACE FUNCTION {qualified_fn}()
        RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION 'Issued Project BOQ snapshots are immutable and cannot be modified or deleted';
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        f"""
        DROP TRIGGER IF EXISTS protrade_project_boq_issue_immutable ON protrade_project_boq_issue;
        CREATE TRIGGER protrade_project_boq_issue_immutable
            BEFORE UPDATE OR DELETE ON protrade_project_boq_issue
            FOR EACH ROW
            EXECUTE FUNCTION {qualified_fn}();
        """
    )


def downgrade():
    bind = op.get_bind()
    if bind.dialect.name != "postgresql" or op.get_context().as_sql:
        raise RuntimeError("Run online on verified PostgreSQL")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("SET LOCAL statement_timeout = '30s'")

    insp = sa.inspect(bind)
    if insp.has_table("protrade_project_boq_issue"):
        issue_count = bind.execute(sa.text("SELECT COUNT(*) FROM protrade_project_boq_issue")).scalar() or 0
        if int(issue_count) > 0:
            raise RuntimeError(
                f"Refusing downgrade of protrade_project_boq_025: {issue_count} immutable issued BOQ snapshot(s) exist"
            )
        target_schema = bind.execute(sa.text("SELECT current_schema()")).scalar() or "public"
        qualified_fn = f'"{target_schema}".protrade_project_boq_issue_immutable_fn'
        op.execute("DROP TRIGGER IF EXISTS protrade_project_boq_issue_immutable ON protrade_project_boq_issue")
        op.execute(f"DROP FUNCTION IF EXISTS {qualified_fn}()")
        op.drop_table("protrade_project_boq_issue")

    for tbl in (
        "protrade_project_cost_item",
        "protrade_project_activity",
        "protrade_project_measurement",
        "protrade_project_node",
        "protrade_project_boq",
    ):
        if insp.has_table(tbl):
            op.drop_table(tbl)
