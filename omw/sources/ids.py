"""Configured id lists (accounts, properties, customers), read the same way by every source."""

from __future__ import annotations

from typing import Any


def id_list(configured: Any) -> list[str]:
    """The ids of a configured list as text, stripped, each once and in order. One value written bare
    (``"123"`` or ``123`` instead of ``["123"]``) is one id, never its characters: a ``str`` is a
    ``Sequence[str]`` too, and a source that iterated it would query one account per character. A blank id
    (a trailing comma, an empty string) raises ``ValueError``: it names no account."""
    if configured is None:
        return []
    items = [configured] if isinstance(configured, str | int) else list(configured)
    ids = [str(item).strip() for item in items]
    if not all(ids):
        raise ValueError(f"a configured id list has a blank id (a trailing comma?): {configured!r}")
    return list(dict.fromkeys(ids))
