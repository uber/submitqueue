"""Role vocabulary shared by campaign readers."""


def canonical_agent_role(role: object) -> str | None:
    if role == "implementer":
        return "developer"
    return role if isinstance(role, str) else None
