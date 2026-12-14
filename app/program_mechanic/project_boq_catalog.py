"""Comprehensive construction activity checklist & catalogue for ProTrade Project BOQ.

Design principles:
- Serves both as a costing selection mechanism and a practical reminder of potentially
  overlooked construction activities.
- Comprehensive across foundations, retaining walls, columns, beams, slabs, masonry,
  roofing, finishes, plumbing, electrical, and general preliminaries.
- Non-compulsory: users may pick any subset, browse the complete catalogue regardless of
  component category, override units/calculation modes, or add custom activities.
- Never hardcodes engineering allowances (e.g. kg/m3), formwork sides, or prices.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Tuple

COMPONENT_CATEGORIES: List[Tuple[str, str]] = [
    ("earthworks", "Earthworks"),
    ("foundation", "Foundation / Footings"),
    ("retaining_wall", "Retaining Walls"),
    ("column", "Columns"),
    ("beam", "Beams & Lintels"),
    ("slab", "Slabs & Floors"),
    ("masonry", "Masonry & Brickwork"),
    ("roofing", "Roofing & Ceilings"),
    ("finishes", "Finishes & Joinery"),
    ("windows", "Windows & Glazing"),
    ("doors", "Doors & Frames"),
    ("waterproofing", "Waterproofing & Insulation"),
    ("external", "External Works & Completion"),
    ("plumbing", "Plumbing & Drainage"),
    ("electrical", "Electrical Installations"),
    ("general", "General Works & Preliminaries"),
]

COMPONENT_CATEGORY_LABELS: Dict[str, str] = dict(COMPONENT_CATEGORIES)

PROJECT_BOQ_UNITS: Tuple[str, ...] = (
    "m",
    "m²",
    "m³",
    "kg",
    "t",
    "Hours",
    "Days",
    "Each",
    "Item",
    "Sum",
    "Bags",
    "Litres",
    "Loads",
)

QUANTITY_MODE_CHOICES: List[Tuple[str, str]] = [
    ("linear", "Linear measurement (Qty × Length)"),
    ("area", "Area (Qty × Length × Width)"),
    ("volume", "Volume (Qty × Length × Width × Height/Depth)"),
    ("volume_allowance", "Volume × User-Defined Allowance (e.g. kg/m³)"),
    ("surface_sides", "Surface Area × Sides (Length × Height × Sides × Qty)"),
    ("activity_dimensions", "Activity-Specific Dimensions (e.g. Trench Width × Depth)"),
    ("manual", "Manual Quantity (e.g. Hours, Days, Count)"),
]

QUANTITY_MODE_LABELS: Dict[str, str] = dict(QUANTITY_MODE_CHOICES)

# Each entry: dict(code, name, category, unit, quantity_mode, material_spec, keywords)
# None of these carry hardcoded prices, allowances, or formwork sides.
ACTIVITY_CATALOGUE: List[Dict[str, str]] = [
    # --- Foundations (all 21 specified activities + user-defined custom) ---
    {"code": "FND-001", "name": "Site clearing", "category": "foundation", "unit": "m²", "quantity_mode": "area", "material_spec": ""},
    {"code": "FND-002", "name": "Setting out", "category": "foundation", "unit": "m", "quantity_mode": "linear", "material_spec": ""},
    {"code": "FND-003", "name": "Manual trench excavation", "category": "foundation", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": ""},
    {"code": "FND-004", "name": "Mechanical trench excavation", "category": "foundation", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": ""},
    {"code": "FND-005", "name": "Machine hire", "category": "foundation", "unit": "Hours", "quantity_mode": "manual", "material_spec": ""},
    {"code": "FND-006", "name": "Removal of excavated material", "category": "foundation", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": ""},
    {"code": "FND-007", "name": "Soil compaction", "category": "foundation", "unit": "m²", "quantity_mode": "area", "material_spec": ""},
    {"code": "FND-008", "name": "Imported filling", "category": "foundation", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": "Imported fill"},
    {"code": "FND-009", "name": "Soil treatment", "category": "foundation", "unit": "m²", "quantity_mode": "area", "material_spec": "Soil treatment"},
    {"code": "FND-010", "name": "Blinding concrete", "category": "foundation", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": "Blinding concrete"},
    {"code": "FND-011", "name": "Foundation concrete", "category": "foundation", "unit": "m³", "quantity_mode": "volume", "material_spec": "Concrete"},
    {"code": "FND-012", "name": "Reinforcement steel", "category": "foundation", "unit": "kg", "quantity_mode": "volume_allowance", "material_spec": "Reinforcement steel"},
    {"code": "FND-013", "name": "Binding wire", "category": "foundation", "unit": "kg", "quantity_mode": "manual", "material_spec": "Binding wire"},
    {"code": "FND-014", "name": "Formwork", "category": "foundation", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Formwork"},
    {"code": "FND-015", "name": "Concrete pumping", "category": "foundation", "unit": "m³", "quantity_mode": "volume", "material_spec": ""},
    {"code": "FND-016", "name": "Waterproofing", "category": "foundation", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Waterproofing"},
    {"code": "FND-017", "name": "Drainage", "category": "foundation", "unit": "m", "quantity_mode": "linear", "material_spec": "Subsoil drainage"},
    {"code": "FND-018", "name": "Backfilling", "category": "foundation", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": ""},
    {"code": "FND-019", "name": "Labour", "category": "foundation", "unit": "Days", "quantity_mode": "manual", "material_spec": ""},
    {"code": "FND-020", "name": "Transport", "category": "foundation", "unit": "Loads", "quantity_mode": "manual", "material_spec": ""},
    {"code": "FND-021", "name": "Testing and inspection", "category": "foundation", "unit": "Each", "quantity_mode": "manual", "material_spec": ""},

    # --- Retaining Walls ---
    {"code": "RTW-001", "name": "Retaining wall excavation", "category": "retaining_wall", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": ""},
    {"code": "RTW-002", "name": "Retaining wall concrete", "category": "retaining_wall", "unit": "m³", "quantity_mode": "volume", "material_spec": "Concrete"},
    {"code": "RTW-003", "name": "Retaining wall masonry / blocks", "category": "retaining_wall", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Retaining wall blocks"},
    {"code": "RTW-004", "name": "Retaining wall reinforcement steel", "category": "retaining_wall", "unit": "kg", "quantity_mode": "volume_allowance", "material_spec": "Reinforcement steel"},
    {"code": "RTW-005", "name": "Retaining wall formwork", "category": "retaining_wall", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Formwork"},
    {"code": "RTW-006", "name": "Waterproofing & tanking", "category": "retaining_wall", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Waterproofing"},
    {"code": "RTW-007", "name": "Subsoil drainage & weep holes", "category": "retaining_wall", "unit": "m", "quantity_mode": "linear", "material_spec": "Subsoil drainage"},
    {"code": "RTW-008", "name": "Geotextile filter fabric", "category": "retaining_wall", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Geotextile fabric"},
    {"code": "RTW-009", "name": "Drainage stone & backfill", "category": "retaining_wall", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": "Drainage stone"},

    # --- Columns ---
    {"code": "COL-001", "name": "Column concrete", "category": "column", "unit": "m³", "quantity_mode": "volume", "material_spec": "Concrete"},
    {"code": "COL-002", "name": "Column reinforcement steel", "category": "column", "unit": "kg", "quantity_mode": "volume_allowance", "material_spec": "Reinforcement steel"},
    {"code": "COL-003", "name": "Column formwork", "category": "column", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Formwork"},
    {"code": "COL-004", "name": "Column curing & stripping", "category": "column", "unit": "Each", "quantity_mode": "manual", "material_spec": ""},

    # --- Beams ---
    {"code": "BM-001", "name": "Beam concrete", "category": "beam", "unit": "m³", "quantity_mode": "volume", "material_spec": "Concrete"},
    {"code": "BM-002", "name": "Beam reinforcement steel", "category": "beam", "unit": "kg", "quantity_mode": "volume_allowance", "material_spec": "Reinforcement steel"},
    {"code": "BM-003", "name": "Beam formwork & propping", "category": "beam", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Formwork"},
    {"code": "BM-004", "name": "Precast lintels", "category": "beam", "unit": "m", "quantity_mode": "linear", "material_spec": "Precast lintels"},

    # --- Slabs ---
    {"code": "SLB-001", "name": "Hardcore / compacted sub-base", "category": "slab", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": "Hardcore fill"},
    {"code": "SLB-002", "name": "Damp-proof membrane (DPM)", "category": "slab", "unit": "m²", "quantity_mode": "area", "material_spec": "DPM sheeting"},
    {"code": "SLB-003", "name": "Slab concrete", "category": "slab", "unit": "m³", "quantity_mode": "volume", "material_spec": "Concrete"},
    {"code": "SLB-004", "name": "Slab reinforcement steel / mesh", "category": "slab", "unit": "kg", "quantity_mode": "volume_allowance", "material_spec": "Reinforcement steel"},
    {"code": "SLB-005", "name": "Slab formwork & decking", "category": "slab", "unit": "m²", "quantity_mode": "area", "material_spec": "Formwork"},
    {"code": "SLB-006", "name": "Power floating & surface finish", "category": "slab", "unit": "m²", "quantity_mode": "area", "material_spec": ""},
    {"code": "SLB-007", "name": "Expansion joints & saw cuts", "category": "slab", "unit": "m", "quantity_mode": "linear", "material_spec": ""},

    # --- Masonry ---
    {"code": "MSN-001", "name": "Damp-proof course (DPC)", "category": "masonry", "unit": "m", "quantity_mode": "linear", "material_spec": "DPC"},
    {"code": "MSN-002", "name": "Brickwork / blockwork", "category": "masonry", "unit": "m²", "quantity_mode": "area", "material_spec": "Bricks / blocks"},
    {"code": "MSN-003", "name": "Brickforce & wall ties", "category": "masonry", "unit": "m", "quantity_mode": "linear", "material_spec": "Brickforce"},
    {"code": "MSN-004", "name": "Wall plastering (internal)", "category": "masonry", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Plaster"},
    {"code": "MSN-005", "name": "Wall plastering (external)", "category": "masonry", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Plaster"},
    {"code": "MSN-006", "name": "Scaffolding", "category": "masonry", "unit": "m²", "quantity_mode": "area", "material_spec": ""},

    # --- Roofing ---
    {"code": "ROOF-001", "name": "Roof trusses / structural frame", "category": "roofing", "unit": "m²", "quantity_mode": "area", "material_spec": "Roof trusses"},
    {"code": "ROOF-002", "name": "Roof sheeting / tiles", "category": "roofing", "unit": "m²", "quantity_mode": "area", "material_spec": "Roof covering"},
    {"code": "ROOF-003", "name": "Roof underlay & insulation", "category": "roofing", "unit": "m²", "quantity_mode": "area", "material_spec": "Roof insulation"},
    {"code": "ROOF-004", "name": "Fascia, barge boards & gutters", "category": "roofing", "unit": "m", "quantity_mode": "linear", "material_spec": "Gutters & fascia"},
    {"code": "ROOF-005", "name": "Ceilings & cornices", "category": "roofing", "unit": "m²", "quantity_mode": "area", "material_spec": "Ceiling board"},

    # --- Finishes ---
    {"code": "FIN-001", "name": "Floor screed", "category": "finishes", "unit": "m²", "quantity_mode": "area", "material_spec": "Floor screed"},
    {"code": "FIN-002", "name": "Floor & wall tiling", "category": "finishes", "unit": "m²", "quantity_mode": "area", "material_spec": "Tiles"},
    {"code": "FIN-003", "name": "Painting (internal walls)", "category": "finishes", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Paint"},
    {"code": "FIN-004", "name": "Painting (external walls)", "category": "finishes", "unit": "m²", "quantity_mode": "surface_sides", "material_spec": "Paint"},
    {"code": "FIN-005", "name": "Doors, frames & ironmongery", "category": "finishes", "unit": "Each", "quantity_mode": "manual", "material_spec": "Doors"},
    {"code": "FIN-006", "name": "Windows & glazing", "category": "finishes", "unit": "Each", "quantity_mode": "manual", "material_spec": "Windows"},
    {"code": "FIN-007", "name": "Skirting & joinery", "category": "finishes", "unit": "m", "quantity_mode": "linear", "material_spec": "Skirting"},

    # --- Plumbing ---
    {"code": "PLM-001", "name": "Plumbing trench excavation", "category": "plumbing", "unit": "m³", "quantity_mode": "activity_dimensions", "material_spec": ""},
    {"code": "PLM-002", "name": "Water supply pipework", "category": "plumbing", "unit": "m", "quantity_mode": "linear", "material_spec": "Water pipe"},
    {"code": "PLM-003", "name": "Sewer & stormwater pipework", "category": "plumbing", "unit": "m", "quantity_mode": "linear", "material_spec": "Drainage pipe"},
    {"code": "PLM-004", "name": "Sanitaryware & taps", "category": "plumbing", "unit": "Each", "quantity_mode": "manual", "material_spec": "Sanitaryware"},
    {"code": "PLM-005", "name": "Hot water system / geyser", "category": "plumbing", "unit": "Each", "quantity_mode": "manual", "material_spec": "Geyser"},
    {"code": "PLM-006", "name": "Plumbing pressure testing", "category": "plumbing", "unit": "Each", "quantity_mode": "manual", "material_spec": ""},

    # --- Electrical ---
    {"code": "ELC-001", "name": "Conduit & chasing", "category": "electrical", "unit": "m", "quantity_mode": "linear", "material_spec": "Electrical conduit"},
    {"code": "ELC-002", "name": "Electrical cabling & wiring", "category": "electrical", "unit": "m", "quantity_mode": "linear", "material_spec": "Electrical cable"},
    {"code": "ELC-003", "name": "Distribution board (DB)", "category": "electrical", "unit": "Each", "quantity_mode": "manual", "material_spec": "Distribution board"},
    {"code": "ELC-004", "name": "Socket outlets & switches", "category": "electrical", "unit": "Each", "quantity_mode": "manual", "material_spec": "Switches & sockets"},
    {"code": "ELC-005", "name": "Light fittings", "category": "electrical", "unit": "Each", "quantity_mode": "manual", "material_spec": "Light fittings"},
    {"code": "ELC-006", "name": "Earthing, testing & COC", "category": "electrical", "unit": "Each", "quantity_mode": "manual", "material_spec": ""},

    # --- General Works & Preliminaries ---
    {"code": "GEN-P01", "name": "Site establishment & facilities", "category": "general", "unit": "Sum", "quantity_mode": "manual", "material_spec": ""},
    {"code": "GEN-P02", "name": "Supervision & site management", "category": "general", "unit": "Days", "quantity_mode": "manual", "material_spec": ""},
    {"code": "GEN-P03", "name": "Plant & equipment hire", "category": "general", "unit": "Hours", "quantity_mode": "manual", "material_spec": ""},
    {"code": "GEN-P04", "name": "Health, safety & compliance", "category": "general", "unit": "Sum", "quantity_mode": "manual", "material_spec": ""},
    {"code": "GEN-P05", "name": "Waste removal & site clean-up", "category": "general", "unit": "Loads", "quantity_mode": "manual", "material_spec": ""},
]

# Completion definitions extend the BOQ catalogue only; no rates or saved codes change.
ACTIVITY_CATALOGUE.extend([
    dict(code=code,name=name,category=category,unit=unit,quantity_mode=mode,material_spec='')
    for category,entries in (
        ('windows',(('WIN-W01','Supply and install windows','Each','manual'),('WIN-W02','Glazing','m\u00b2','area'),('WIN-W03','Window ironmongery','Each','manual'),('WIN-W04','Window sealing','m','linear'))),
        ('doors',(('DOR-D01','Supply and hang doors','Each','manual'),('DOR-D02','Supply and install frames','Each','manual'),('DOR-D03','Door ironmongery','Each','manual'),('DOR-D04','Fire doors and frames','Each','manual'))),
        ('waterproofing',(('WPI-W01','Waterproofing membrane','m\u00b2','area'),('WPI-W02','Thermal insulation','m\u00b2','area'),('WPI-W03','Joint sealing','m','linear'))),
        ('external',(('EXT-E01','Paving','m\u00b2','area'),('EXT-E02','Fencing','m','linear'),('EXT-E03','Landscaping','m\u00b2','area'),('EXT-E04','Final cleaning and handover','Sum','manual'))),
    ) for code,name,unit,mode in entries
])

CATALOGUE_BY_CODE: Dict[str, Dict[str, str]] = {item["code"]: item for item in ACTIVITY_CATALOGUE}


def infer_component_category(component_name: str, explicit_category: Optional[str] = None) -> str:
    """Infer a helpful suggested activity category from component name when none was explicitly chosen."""
    if explicit_category and explicit_category in COMPONENT_CATEGORY_LABELS:
        return explicit_category
    low = (component_name or "").strip().lower()
    if any(k in low for k in ("found", "footing", "strip", "pile", "base", "trench")):
        return "foundation"
    if any(k in low for k in ("retain", "gabion", "bank", "embank")):
        return "retaining_wall"
    if any(k in low for k in ("column", "pillar", "pier", "stanchion")):
        return "column"
    if any(k in low for k in ("beam", "lintel", "ringbeam", "girder")):
        return "beam"
    if any(k in low for k in ("slab", "floor", "deck", "apron", "driveway", "pool")):
        return "slab"
    if any(k in low for k in ("wall", "brick", "block", "masonry", "parapet")):
        return "masonry"
    if any(k in low for k in ("roof", "truss", "ceiling", "gutter")):
        return "roofing"
    if any(k in low for k in ("finish", "tile", "paint", "plaster", "door", "window", "joiner", "screed")):
        return "finishes"
    if any(k in low for k in ("plumb", "drain", "sewer", "water", "pipe", "sanit")):
        return "plumbing"
    if any(k in low for k in ("electr", "light", "wire", "cabl", "db", "power")):
        return "electrical"
    return "general"



def suggested_activities_for_component(component_name: str, explicit_category: Optional[str] = None) -> List[Dict[str, str]]:
    """Return suggested activities for the selected component (non-compulsory checklist)."""
    cat = infer_component_category(component_name, explicit_category)
    return [dict(item) for item in ACTIVITY_CATALOGUE if item["category"] == cat]


def full_activity_catalogue_grouped() -> List[Dict[str, object]]:
    """Return the complete construction activity catalogue grouped by category."""
    groups: List[Dict[str, object]] = []
    for cat_key, cat_label in COMPONENT_CATEGORIES:
        items = [dict(item) for item in ACTIVITY_CATALOGUE if item["category"] == cat_key]
        if items:
            groups.append({"category": cat_key, "label": cat_label, "items": items})
    return groups


def component_catalogue_category(name, category=None):
    """Resolve explicit component keys or exact display names; never guess General Works."""
    import re
    normal = lambda value: re.sub(r'[^a-z0-9]+', ' ', (value or '').casefold()).strip()
    aliases = {normal(key): key for key, label in COMPONENT_CATEGORIES}
    aliases.update({normal(label): key for key, label in COMPONENT_CATEGORIES})
    aliases.update({'foundation': 'foundation', 'foundations': 'foundation', 'footings': 'foundation',
        'columns': 'column', 'beams': 'beam', 'floor slabs': 'slab', 'floor slab': 'slab',
        'retaining walls': 'retaining_wall', 'general works': 'general', 'roofing': 'roofing'})
    # Exact standard names also recover older components saved with a generic category.
    return aliases.get(normal(name)) or aliases.get(normal(category))
