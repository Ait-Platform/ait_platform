# ProTrade shared measurement foundation

Capture once → Reuse measurements → Calculate quantities → Apply rates → Produce BOQ.

The existing Block → Level → Component → Activity → Item Costing hierarchy is
unchanged. Geometry attaches to an existing block, level or component. Cost items
may reuse geometry on their own component or its ancestors. Ownership is resolved
through the existing project, user and shop; clients cannot supply another shop.

New dimensions are millimetres. Decimal calculations convert to metres, square
metres and cubic metres only at the calculation boundary. Input/output displays
use two decimals, preserving untouched capture precision. Legacy metre-based
measurements, advanced formulas and manual costing remain unchanged.

## Geometry and inheritance

Divide a complex element into rectangles, right triangles, circles or lines.
Each section has a permanent identifier. Linear quantity means line length or
shape boundary; area and volume require their own complete dimensions. Circle
length is its diameter. Section counts default visibly to one. No missing
dimensions, reinforcement, structural grades or other specifications are inferred.

Sections are stitched by **declared measured quantities**, not an automatic
coordinate/spatial union. Alignment, shared boundaries and overlaps require human
review. The register warns about this limitation, missing dimensions/targets,
height inconsistencies and deductions exceeding gross. Arbitrary polygons,
coordinate-based intersection detection and drawing import are future extensions.

Gross additions, declared overlaps, deductions and net quantities stay separate.
Gross is the quotation default, including inherited additions/modifications;
neither overlaps nor deductions reduce it automatically. Net is available only
after explicit overlap review and complete inputs for that metric. It equals
gross minus declared overlap minus deductions; a negative net is incomplete.

Inherit at another level/node to retain a permanent structural UUID. A child
inherits current parent sections and height references. Additions append sections;
modifications target permanent inherited section IDs; deductions and overlaps are
separate measured sections. Parent changes recalculate descendants and linked
costs on read. Saved identity, node and parent association cannot be reassigned.
Optimistic revisions reject stale edits. No geometry deletion workflow is added.

Floor-to-floor, underside of slab, underside of beam and finished ceiling heights
are separately captured in mm. A section explicitly chooses a height reference
or an entered height/depth. Descendants may override height references. No height
is chosen automatically. Area classifications and configurable classification
exclusions produce a separate gross FAR classified-area subtotal; they do not
alter construction quantities or assert statutory FAR compliance. No site-area
ratio or jurisdiction-specific exclusions are assumed.

## Costing and progressive calculations

The optional Reuse geometry measurements control in blue Item Costing binds a
current metric through its independent unit: m → linear, m² → area, m³ → volume.
Gross is selected initially; net requires an explicit selection. Incomplete
geometry leaves linked quantities incomplete, never a silently estimated zero.
Rates and descriptions continue through the existing Unified Price List capture;
there is no second catalogue, historical rate lock or rate rewrite on geometry
save. Quantity and activity/project totals resolve live; issued snapshots remain
immutable. Output discloses basis, gross, declared overlap, deductions, net and
applicable warnings without exposing additional internal prices/specifications.

`boq_measurement_engine.py` is the pure shared Decimal engine.
`boq_geometry.py` owns persistence, ownership, inheritance capture and cost links.
Component extensions register an explicit calculator and required specifications
through `register_component_calculator`; `calculate_component` refuses incomplete
specifications. No component-specific engineering calculator is enabled yet.

Develop these progressively against actual BOQs: Earthworks excavation/filling/
compaction/removal; Foundations trenches/bases/concrete/steel/formwork; Columns
dimensions/heights/concrete/steel/formwork; Beams dimensions/concrete/steel/formwork;
Floor slabs concrete/reinforcement/formwork/damp-proofing; Retaining walls concrete/
reinforcement/waterproofing/drainage/backfill; Roof level slab/falls/screed/
waterproofing/insulation/parapets/drainage. Every extension needs explicit inputs,
unit/dimension validation, reuse/dependency checks and focused tests. Do not infer
engineering specifications or implement the whole table speculatively.

## Migration 027 — pending production execution

`protrade_geometry_027` follows `protrade_dynamic_prices_026`. It adds only
`protrade_boq_geometry`, `protrade_boq_geometry_cost_link`, their constraints,
indexes and ownership/immutable-identity trigger functions. Existing prices,
measurements and financial rows are not rewritten. The geometry UI remains gated
until both new tables are available; existing BOQ costing remains usable.

The schema source is `migrations/sql/protrade_geometry_027_schema.sql` and the
complete Render SQL is `docs/protrade_geometry_027_render.sql`. Separate read-only
verification is `docs/protrade_geometry_027_verify.sql`.

Production remains paused. Follow AGENT.md's verified production protocol,
including current authoritative DATABASE_URL, independent configured/driver host
and login/effective-role verification, all-head ancestry, backup and separate
execution authorisation. SQL alone cannot verify the configured/driver hostname.
The SQL editor login discrepancy must not be bypassed or corrected with SET ROLE.

From the deployed Render service shell, read-only preflight:

```sh
python scripts/protrade_geometry_027_execute.py --verify-only
```

After separate authorisation and a current confirmed backup, the operator may use:

```sh
python scripts/protrade_geometry_027_execute.py --backup-confirmed
```

This command allows only 027, requires 026 to be the current programme head,
preserves unrelated heads, checks the runtime service identity, applies DDL and
Alembic tracking in one transaction, rolls back failures, verifies before commit
and checks the committed schema. It never invokes the application factory.
Already-applied 027 is verified without writes. Review divergent/descendant heads
instead of stamping or weakening the plan guard. Never run both execution paths.

The SQL alternative requires the successful shell preflight and the same
independently verified session identity. Run the entire SQL file in one session
(`psql -v ON_ERROR_STOP=1` for psql). Errors abort its transaction; use ROLLBACK
before diagnosing/retrying. It is a no-op on a correctly recorded 027 and refuses
partial/untracked schema. Then run the separate verification file. Verification
must show 027, unchanged unrelated heads, enabled triggers, valid constraints/
indexes and zero ownership violations.

Focused checks cover engine precision/shapes/inheritance/FAR/warnings, actual
local PostgreSQL DDL and transaction rollback, ownership, stale saves, live cost
bindings, manual unbinding, the delivered SQL's revision/rerun body, Chromium
capture/filter/mobile behaviour and existing Price List/Output checks. The local
rehearsal uses a temporary schema with only trigger-function references qualified
for PostgreSQL's special pg_temp lookup rules. It is not a production clone or
production verification. No production connection/migration or full regression
was performed. Full regression is deferred until the measurement engine's
progressive component development is complete.
