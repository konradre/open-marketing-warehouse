"""``check_version`` without a ``today`` judges the sunset by the UTC day, not the host's local calendar."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from omw.sources.linkedin_ads import version as version_module


class _FrozenDateTime(datetime):
    @classmethod
    def now(cls, tz=None):  # type: ignore[no-untyped-def,override]
        # 23:30 UTC on 30 Sep 2027: already 1 Oct (the sunset of 202610) on any host east of UTC.
        return datetime(2027, 9, 30, 23, 30, tzinfo=tz)


def test_default_today_is_the_utc_day(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(version_module, "datetime", _FrozenDateTime)
    status = version_module.check_version("202610")
    assert status.sunset == date(2027, 10, 1)
    assert not status.expired and status.expiring
