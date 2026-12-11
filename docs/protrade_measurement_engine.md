# ProTrade shared measurement foundation

Capture once → Reuse measurements → Calculate quantities → Apply rates → Produce BOQ.

The existing Block → Level → Component → Activity → Item Costing hierarchy is
unchanged. Measurements open from the relevant Block, Level or Component in the Register.
There is no separate measurement item on the main BOQ menu. Opening a workspace
hides the Register; Close restores its block filter and scroll context. Saving
measurements reopens the saved layout and its calculated results. Geometry
attaches to an existing block, level or component. Cost items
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

The contextual Measurements control in blue Item Costing binds a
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
specifications. The Foundations take-off calculator is enabled for explicit rectangular trench
segments and column bases. Other component calculators remain pending. This is
quantity take-off, not structural design.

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

No additional schema changes were needed for the contextual/foundation workflow.
Per-item quantity choices are stored in the existing geometry JSON under a
server-managed cost_quantities map; the existing cost-link table still owns the
item-to-layout association and gross/net basis. Geometry edits preserve these
bindings and concurrent changes increment the existing revision.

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


## Contextual foundation workflow - 11 December 2026

Open **Measurements** beside the relevant Block, Level or Component. A Foundation /
Footings component starts new layouts in foundation mode; other contexts start in
general mode and can choose foundation measurement under Layout options. Existing
records retain their saved measurement type. Geometry UUIDs and section IDs stay
internal. Use editable references such as AB, BC, CD, EA and B1. Inherited-section
choices show these references, not identifiers. Height references, inheritance,
FAR exclusions and section operations remain under contextual options. Existing
unknown JSON fields and permanent identities survive editing.

Capture measured segment/base dimensions and counts once. Concrete, reinforcement,
formwork and backfill inputs are expanded only as needed. All new dimensions use
mm, with two-decimal displays and full saved precision. Results show Gross,
Overlap and Net separately; missing information appears in checks. Gross stays
the quotation default. Declared overlap and deduction sections need their own
measurements; review enables net. No geometric intersection is inferred.

| Quantity | Explicit calculation per segment/base, multiplied by count |
| --- | --- |
| Excavation, m3 | measured length x width x trench/pit depth / 1e9 |
| Concrete, m3 | concrete length x width x depth / 1e9 |
| Reinforcement, kg | sum of bar count x bar length(mm) / 1000 x specified kg/m |
| Formwork, m2 | formed length x formed height x explicit number of faces / 1e6 |
| Backfilling, m3 | excavation minus concrete minus explicitly entered other displaced volume |
| Column bases, Each | explicitly captured base counts |

Concrete length is separate unless the user explicitly selects Use segment length.
No steel density, kg/m3 factor, bar size/spacing, cover, bend/lap length, structural
specification, formwork sides, soil bulking or compaction allowance is assumed.
Bar groups have independent counts, lengths and specified kg/m. Bar counts and
formed faces are whole numbers. Enter other displacement explicitly, including
zero if none. Missing inputs leave the affected result incomplete. Negative
backfill or net quantities are flagged rather than priced. Concrete greater than
excavation is disclosed as a dimensional consistency warning.

Gross backfill is the physical residual before declared overlap/deduction
adjustments; it is not a deduction of overlaps from a quotation. FAR exclusions
remain independent of all construction quantities. Root results include combined
totals and separate trench/base quantities. The summary shows combined totals;
Trenches / Column bases expands the breakdown.

Ordinary items such as TLB hire retain editable unit, quantity and rate without
measurement controls. Applicable measurement controls appear for compatible units.
A clear item description takes precedence over the activity name. A unique relevant
layout automatically supplies gross quantities (including trench-only or base-only
quantities when explicitly named). With multiple possible layouts, choose one.
Ambiguous descriptions and blinding layers are not automatically mapped to another
concrete volume. The user can choose a different measured quantity or manual
quantity. Existing manual items are not silently converted during editing. kg/t
conversion is explicit and exact on the server. The existing Unified Price List
still owns descriptions, codes and independent unit rates; geometry changes do not
rewrite prices. Incomplete linked measurements never fall back to a stored manual
quantity. Existing consolidation and Output use the live quantity/rate calculation.

Focused verification covers these formulas, independent gross/overlap/net values,
missing specifications, multiple bar groups, inheritance, separate trench/base
scope, precision, contextual navigation, restored filter context, ordinary hire,
manual override, ambiguous layouts, live costing and unit conversion. Existing
Price List/Output and migration 027 checks remain included. No production changes
or full regression are part of this refinement.

Outstanding: automatic spatial overlap/intersection detection, coordinate-based
layout closure/union and drawing import; detailed foundation engineering design,
blinding-layer schedules and assumed reinforcement allowances are not provided.
Continue Earthworks and the other component calculators against actual BOQs.


Verification for this refinement: 71/71 unique focused checks passed across
`test_protrade_boq_direct_hub.py`, `test_protrade_boq_geometry.py`,
`test_protrade_foundation_measurements.py`, `test_protrade_boq_dynamic_prices.py`,
`test_protrade_output.py` and `test_protrade_geometry_027_verification.py`.
The final affected save/navigation suites passed 15/15 after the saved-layout
return refinement. Compilation and diff checks passed. No full regression or
production migration was run; migration 027 artefacts remain unchanged.
