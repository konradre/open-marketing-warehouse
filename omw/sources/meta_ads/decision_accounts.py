"""The accounts the decision data is kept for: the one conversion of each from the configuration, and what
Meta says of the account itself (docs/design/ads-decision-data.md)."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta, tzinfo
from typing import Any

import dlt

from omw.sources.ids import id_list
from omw.sources.meta_ads.helpers import export


@dataclass(frozen=True)
class DecisionAccount:
    """An account as Meta describes it, and the one action type counted as its conversion."""

    account_id: str
    event: str
    api: Any
    """The SDK's ``AdAccount``."""
    currency: str
    timezone: tzinfo
    timezone_name: str
    created: date | None
    """The day the account was made, in its own zone. Every day before it is known to hold nothing."""

    def last_whole_day(self, now: datetime) -> date:
        return last_whole_day(self.timezone, now)


def last_whole_day(timezone: tzinfo, now: datetime) -> date:
    """The newest day that is over in ``timezone``."""
    return now.astimezone(timezone).date() - timedelta(days=1)


def created_day(value: Any, timezone: tzinfo) -> date | None:
    """The day in ``timezone`` of an account's ``created_time``; ``None`` when Meta sent nothing readable."""
    if not value:
        return None
    try:
        made = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return (made if made.utcoffset() is not None else made.replace(tzinfo=UTC)).astimezone(timezone).date()


def describe_account(
    account_id: str, event: str, api: Any, timezone_of: Callable[[Any], tzinfo]
) -> DecisionAccount:
    """What the decision data needs of an account: one small API call. Without its own time zone nobody can
    say which of its days are over, and without its currency what a number is worth, so both must be there."""
    data = export(api.api_get(fields=["account_id", "currency", "timezone_name", "created_time"]))
    if str(data.get("account_id") or "") != account_id:
        raise ValueError(f"meta_ads: asked for account {account_id}, got {data.get('account_id')!r}")
    for name in ("currency", "timezone_name"):
        if not data.get(name):
            raise ValueError(f"meta_ads: account {account_id} came without its {name}")
    timezone = timezone_of(data["timezone_name"])
    return DecisionAccount(
        account_id,
        event,
        api,
        str(data["currency"]),
        timezone,
        str(data["timezone_name"]),
        created_day(data.get("created_time"), timezone),
    )


def decision_events(configured: Any, account_ids: Iterable[str]) -> dict[str, str]:
    """``[sources.meta_ads.decision_events]``: account id -> the one action type counted as its conversion."""
    if not configured:
        return {}
    if not isinstance(configured, Mapping):
        raise ValueError("sources.meta_ads.decision_events must map an account id to one action type")
    events = {str(key).removeprefix("act_"): value for key, value in configured.items()}
    unknown = set(events) - {str(a).removeprefix("act_") for a in account_ids}
    if unknown:
        raise ValueError(f"decision_events names accounts that are not synced: {sorted(unknown)}")
    for account_id, event in events.items():
        if not isinstance(event, str) or not event.strip():
            raise ValueError(f"decision_events.{account_id} must be one action type")
    return {account_id: event.strip() for account_id, event in events.items()}


def configured_events() -> dict[str, str]:
    """``decision_events`` from the configuration, for the loader and the check alike."""
    events = dlt.config.get("sources.meta_ads.decision_events", dict)
    return decision_events(events, id_list(dlt.config["sources.meta_ads.account_ids"])) if events else {}
