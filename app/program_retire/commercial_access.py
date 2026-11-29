"""Public joining availability, distinct from personal membership authority."""


def joining_available():
    """Fail closed until verified home commercial entitlement is implemented.

    The current schema has no home commercial activation evidence. Organisation
    existence, active memberships and personal wallet balances are not evidence.
    The future verified entitlement service must supply this read-only decision
    on every request so the first eligible home enables joining automatically.
    Do not replace this gate with an environment flag or a fabricated activation.
    """
    return False
