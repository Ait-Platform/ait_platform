"""Recalculate existing working allocations in the source edit transaction."""

def refresh(session,project_id,uid):
    from .boq_basic_costing import saved_records,recalculate_dependents
    if not saved_records(session,project_id,uid):return
    from .project_boq import compute_project_state
    state=compute_project_state(project_id,uid,session=session)
    recalculate_dependents(session,state,uid,exclude=None)
