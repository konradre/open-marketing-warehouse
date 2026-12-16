"""``id_list``: how every source and pipeline reads a configured id list."""

from __future__ import annotations

from typing import Any

import pytest

from omw.sources.ids import id_list


@pytest.mark.parametrize(
    ("configured", "ids"),
    [
        ("act_123", ["act_123"]),  # one account written bare, not seven one-letter accounts
        (123456, ["123456"]),  # TOML reads a bare number as an int
        (["1", "2", "1"], ["1", "2"]),  # listed twice, loaded once
        ([123, "123"], ["123"]),
        ((), []),
        (None, []),
    ],
)
def test_a_configured_id_list_is_its_ids_as_text_each_once(configured: Any, ids: list[str]) -> None:
    assert id_list(configured) == ids
