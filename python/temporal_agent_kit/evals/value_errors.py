"""Say what is wrong with an invalid value in one line."""

from pydantic import ValidationError


def value_error_message(exc: Exception) -> str:
    """``exc`` on one line, a validation error as each invalid field and why."""
    if not isinstance(exc, ValidationError):
        return str(exc)
    return "; ".join(
        ": ".join(part for part in (".".join(map(str, error["loc"])), error["msg"]) if part)
        for error in exc.errors()
    )
