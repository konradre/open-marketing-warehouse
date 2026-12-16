"""Configured id lists (accounts, properties, customers), read the same way by every source."""

from __future__ import annotations

from typing import Any


def id_list(configured: Any) -> list[str]:
    """The ids of a configured list as text, each once and in order. One value written bare (``"123"`` or
    ``123`` instead of ``["123"]``) is one id, never its characters: a ``str`` is a ``Sequence[str]`` too, and
    a source that iterated it would query one account per character."""
    if configured is None:
        return []
    items = [configured] if isinstance(configured, str | int) else list(configured)
    return list(dict.fromkeys(str(item) for item in items))
