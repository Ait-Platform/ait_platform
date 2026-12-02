"""Dependency-safe session helper for Property Management selected-property context."""
from flask import session
from flask_login import current_user

PM_SELECTED_PROPERTY_KEY = "pm_selected_property"


def remember_selected_property(property_id, user_id=None):
    """Store the authenticated manager's selected PM property in the session."""
    if property_id is None:
        session.pop(PM_SELECTED_PROPERTY_KEY, None)
        return
    uid = user_id if user_id is not None else getattr(current_user, "id", None)
    if uid is None:
        return
    session[PM_SELECTED_PROPERTY_KEY] = {
        "user_id": uid,
        "property_id": int(property_id),
    }


def clear_selected_property():
    """Clear any remembered PM selected property from the session."""
    session.pop(PM_SELECTED_PROPERTY_KEY, None)
