"""Capture destinations from registered construction hierarchy; never repairs associations."""
from .boq_measurement_engine import STRUCTURAL_PROFILES

PLINTH_KINDS=frozenset(('strip','footings','foundation_columns','foundation_brickwork','ground_slab'))
SUPERSTRUCTURE_KINDS=frozenset(('columns','beams','external_walls','internal_walls','retaining_walls','suspended_slab'))
MASTER_PROFILES=dict(STRUCTURAL_PROFILES,
    foundation_brickwork=dict(name='Foundation brickwork',prefix='FB',fields=['length_mm','height_mm','thickness_mm'],form='none'),
    external_walls=dict(name='External walls',prefix='EW',fields=['net_area_m2','length_mm','height_mm','thickness_mm'],form='none'),
    internal_walls=dict(name='Internal walls',prefix='IW',fields=['net_area_m2','length_mm','height_mm','thickness_mm'],form='none'))
MASONRY_KINDS=frozenset(('foundation_brickwork','external_walls','internal_walls'))


def capture_levels(block,kind):
    active=[level for level in block['levels'] if not level.get('inactive_structure')]
    if kind in PLINTH_KINDS:
        plinth=[level for level in active if type(level.get('construction_level')) is int and level['construction_level']==0]
        return plinth if len(plinth)==1 else []
    if kind in SUPERSTRUCTURE_KINDS:
        return [level for level in active if type(level.get('construction_level')) is int and level['construction_level']>0]
    return active if kind else []
