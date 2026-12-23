"""Maintain ``marts.campaign_keys`` from the campaign entities every ad pipeline loads (DESIGN.md §6).

The default key of a campaign is the **slug of its name**: lower case, runs of anything but letters and
digits collapsed to one underscore. Letters and digits are those of any script (``Распродажа``, ``セール``,
``Café``), never only ASCII, so a name with letters always has a key and accents keep names apart.
Campaigns that carry the same name on two platforms therefore share a key without any manual work, and
Stripe or Twenty attribution metadata only has to carry that slug. Rows
written here have ``origin = 'derived'``; rows set by hand (``omw campaign-keys set``) have
``origin = 'manual'`` and are never overwritten by a sync. ``plan_campaign_keys`` is the same decision
without the write (``omw campaign-keys sync --dry-run``).

**A stored key is kept while the name is.** Stripe and Twenty carry the key as written into their metadata,
so a derived key must not move under them. Until T19 the slug kept ASCII letters only (``Café Promo`` was
``caf_promo``, ``Распродажа`` had no key); a sync never rewrites such a stored key while the campaign keeps
its name, and a campaign that slugs the same as one stored under an earlier rule gets that stored key, so
same-named campaigns on two platforms still share one key (``stored_rule_keys``). Only a rename derives a
new key. ``omw campaign-keys set`` moves a campaign to the new form on purpose.
"""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any

import dlt

from omw.checks.results import Warehouse
from omw.pipelines.instants import instant
from omw.pipelines.marts import SQL_DIR, statements
from omw.pipelines.ops_log import warehouse_client

CAMPAIGN_KEYS = "marts.campaign_keys"
METRIC_LAYER_SQL = SQL_DIR / "60_metric_layer.sql"
COLUMNS = ["source", "native_id", "campaign_key", "campaign_name", "origin", "updated_at"]


@dataclass(frozen=True)
class CampaignTable:
    source: str
    table: str
    id_column: str
    name_column: str
    history: str = ""
    """A daily report table (``campaign_id``, ``campaign_name``, ``date``) that still names campaigns the
    entity table no longer holds. Meta's list leaves archived and deleted campaigns out; their spend stays."""


CAMPAIGN_TABLES: tuple[CampaignTable, ...] = (
    CampaignTable(
        "meta_ads", "raw.meta_ads___campaigns", "id", "name", history="raw.meta_ads___insights_campaigns"
    ),
    CampaignTable("google_ads", "raw.google_ads___campaigns", "campaign_id", "campaign_name"),
    CampaignTable("linkedin_ads", "raw.linkedin_ads___campaigns", "id", "name"),
)


def slug(name: str) -> str:
    """``"Widgets - Prospecting"`` -> ``widgets_prospecting``; empty names stay empty.

    The name is lower-cased and put in NFC, so ``é`` typed as one character or as ``e`` plus an accent gives
    one key. A combining mark stays with the letter or digit before it (it is part of that letter); every
    other run of characters that are not letters or digits becomes one underscore.
    """
    text = unicodedata.normalize("NFC", name.lower())
    out: list[str] = []
    for char in text:
        if char.isalnum() or (out and out[-1] != "_" and unicodedata.category(char).startswith("M")):
            out.append(char)
        elif out and out[-1] != "_":
            out.append("_")
    return "".join(out).strip("_")


def ensure_table(client: Warehouse) -> None:
    """Create or migrate ``marts.campaign_keys`` (idempotent)."""
    for statement in statements(METRIC_LAYER_SQL.read_text()):
        client.command(statement)


Stored = dict[tuple[str, str], tuple[str, str, str]]
"""``(source, native id)`` -> ``(campaign key, campaign name, origin)`` of the mapping row in force."""


def existing_tables(client: Warehouse) -> set[str]:
    rows = client.query(
        "SELECT database, name FROM system.tables WHERE database IN ('raw', 'marts')"
    ).result_rows
    return {f"{database}.{name}" for database, name in rows}


def manual_keys(client: Warehouse) -> set[tuple[str, str]]:
    rows = client.query(
        f"SELECT source, native_id FROM {CAMPAIGN_KEYS} FINAL WHERE origin = 'manual'"
    ).result_rows
    return {(str(source), str(native_id)) for source, native_id in rows}


def loaded_campaigns(
    client: Warehouse, table: CampaignTable, loaded: set[str], stored: Stored
) -> list[tuple[str, str]]:
    """``(native id, name)`` of every campaign the source's entity table holds, and of the ones only its
    ``history`` still names (archived or deleted before their first sync here), under their latest name there.
    A campaign that left the entity table with a mapping row stored keeps that row: it is not derived again
    from an older name."""
    rows = client.query(
        f"SELECT toString({table.id_column}), {table.name_column} FROM {table.table} "
        f"WHERE {table.id_column} != ''"
    ).result_rows
    found = {str(native_id): str(name or "") for native_id, name in rows}
    if table.history and table.history in loaded:
        past = client.query(
            f"SELECT campaign_id, argMax(campaign_name, date) FROM {table.history} "
            "WHERE campaign_id != '' GROUP BY campaign_id"
        ).result_rows
        for native_id, name in past:
            if (table.source, str(native_id)) not in stored:
                found.setdefault(str(native_id), str(name or ""))
    return list(found.items())


def stored_keys(client: Warehouse) -> Stored:
    """The mapping row in force for every campaign the table holds."""
    return {
        (str(source), str(native_id)): (str(key), str(name), str(origin))
        for source, native_id, key, name, origin in list_campaign_keys(client)
    }


def stored_rule_keys(stored: Stored) -> dict[str, str]:
    """``slug(name)`` -> the key a derived row stores for that name under an earlier slug rule.

    A derived row always stores the slug of its name as the rule stood when it was written; where that is
    not today's slug, Stripe or Twenty metadata may carry the older form, and every campaign of that name
    keeps it. When two stored forms exist for one slug (a name written in two Unicode forms), the smallest
    wins, so every platform agrees on one.

    An older form that derived rows of two different names hold (``Promo ü`` and ``Promo`` both stored
    ``promo`` under the ASCII rule) is the old rule's collision, not a name's key: the rows that hold it keep
    it, but it is handed to no new campaign, which would join another campaign's spend."""
    holders: dict[str, set[str]] = {}
    for key, name, origin in stored.values():
        if origin == "derived" and key:
            holders.setdefault(key, set()).add(slug(name))
    found: dict[str, str] = {}
    for key, name, origin in stored.values():
        current = slug(name)
        if origin == "derived" and key and current and key != current and holders[key] == {current}:
            found[current] = min(key, found.get(current, key))
    return found


def derived_key(name: str, own: tuple[str, str, str] | None, earlier: dict[str, str]) -> str:
    """The key a sync derives for a campaign called ``name`` whose derived row in force is ``own``.

    The row's stored key while the campaign keeps its name (the same name up to case, spacing or Unicode
    form, i.e. the same slug), else the key stored for that name under an earlier slug rule, else the slug."""
    if own is not None and own[2] == "derived" and own[0] and slug(own[1]) == slug(name):
        return own[0]
    key = slug(name)
    return earlier.get(key, key)


def derived_rows(
    client: Warehouse,
    table: CampaignTable,
    protected: set[tuple[str, str]],
    now: datetime,
    stored: Stored | None = None,
    loaded: set[str] | None = None,
) -> list[list[Any]]:
    stored = stored or {}
    earlier = stored_rule_keys(stored)
    out: list[list[Any]] = []
    for native_id, name in loaded_campaigns(client, table, loaded or set(), stored):
        if (table.source, native_id) in protected or not slug(name):
            continue
        key = derived_key(name, stored.get((table.source, native_id)), earlier)
        out.append([table.source, native_id, key, name, "derived", now])
    return out


def sync_campaign_keys(
    client: Warehouse,
    sources: set[str] | None = None,
    now: datetime | None = None,
    ensure: bool = True,
) -> dict[str, int]:
    """Write a derived key for every campaign of ``sources`` (default: every loaded ad platform).

    Returns rows written per source. Sources whose entity table is not loaded yet are skipped.
    """
    if ensure:
        ensure_table(client)
    now = instant(now)
    loaded = existing_tables(client)
    protected = manual_keys(client)
    stored = stored_keys(client) if CAMPAIGN_KEYS in loaded else {}
    written: dict[str, int] = {}
    for table in CAMPAIGN_TABLES:
        if sources is not None and table.source not in sources:
            continue
        if table.table not in loaded:
            continue
        rows = derived_rows(client, table, protected, now, stored, loaded)
        if rows:
            client.insert(CAMPAIGN_KEYS, rows, column_names=COLUMNS)
        written[table.source] = len(rows)
    return written


class Action(StrEnum):
    """What a sync would do with one campaign."""

    ADD = "add"  # no mapping row yet: the derived key is new
    CHANGE = "change"  # a derived row exists with another key or name (the campaign was renamed)
    UNCHANGED = "unchanged"  # the derived row already says the same; a sync only refreshes its timestamp
    MANUAL = "manual"  # a row set by hand protects the campaign; a sync writes nothing
    NO_KEY = "no_key"  # the name has no letter or digit; no row, the `<source>:<id>` fallback applies


WRITTEN = frozenset({Action.ADD, Action.CHANGE, Action.UNCHANGED})
"""The actions a sync writes a row for."""


@dataclass(frozen=True)
class PlannedKey:
    source: str
    native_id: str
    campaign_name: str
    campaign_key: str
    """The key a sync would derive (empty for ``no_key``)."""
    current_key: str
    """The key the mapping holds now (empty when it has no row for the campaign)."""
    action: Action


def plan_campaign_keys(client: Warehouse, sources: set[str] | None = None) -> list[PlannedKey]:
    """What ``sync_campaign_keys`` would do for every loaded campaign of ``sources``, without writing.

    Read-only: it neither creates nor migrates ``marts.campaign_keys``. When the table does not exist yet
    every campaign with a usable name is an ``add``.
    """
    loaded = existing_tables(client)
    current = stored_keys(client) if CAMPAIGN_KEYS in loaded else {}
    earlier = stored_rule_keys(current)
    plan: list[PlannedKey] = []
    for table in CAMPAIGN_TABLES:
        if (sources is not None and table.source not in sources) or table.table not in loaded:
            continue
        for native_id, name in sorted(loaded_campaigns(client, table, loaded, current)):
            own = current.get((table.source, native_id))
            key = derived_key(name, own, earlier) if slug(name) else ""
            now_key, now_name, origin = own or ("", "", "")
            if origin == "manual":
                action = Action.MANUAL
            elif not key:
                action = Action.NO_KEY
            elif not origin:
                action = Action.ADD
            elif (now_key, now_name) != (key, name):
                action = Action.CHANGE
            else:
                action = Action.UNCHANGED
            plan.append(PlannedKey(table.source, native_id, name, key, now_key, action))
    return plan


def set_campaign_key(
    client: Warehouse, source: str, native_id: str, campaign_key: str, campaign_name: str = ""
) -> None:
    """A manual mapping row. It outranks any derived row and survives every later sync."""
    if not campaign_key.strip():
        raise ValueError("campaign_key must not be empty")
    if not native_id.strip():
        raise ValueError("native_id must not be empty: no campaign has an empty id")
    client.insert(
        CAMPAIGN_KEYS,
        [[source, native_id, campaign_key, campaign_name, "manual", instant()]],
        column_names=COLUMNS,
    )


def _string_literal(value: str) -> str:
    """``value`` as one ClickHouse string literal: backslash and quote escaped, so it cannot end early."""
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def list_campaign_keys(client: Warehouse, source: str | None = None) -> list[list[Any]]:
    """Every mapping row, or only ``source``'s; ``source`` is user input and stays one string literal."""
    where = f" WHERE source = {_string_literal(source)}" if source else ""
    return [
        list(row)
        for row in client.query(
            f"SELECT source, native_id, campaign_key, campaign_name, origin "
            f"FROM {CAMPAIGN_KEYS} FINAL{where} ORDER BY campaign_key, source, native_id"
        ).result_rows
    ]


def sync_after_load(pipeline: dlt.Pipeline, source: str) -> dict[str, int]:
    """Called by the ad pipelines after their marts: derive keys for ``source`` on a ClickHouse destination.

    Other destinations (the dummy one in unit tests) have no warehouse to write to and are skipped.
    """
    if pipeline.destination.destination_name != "clickhouse":
        return {}
    with warehouse_client(pipeline) as client:
        return sync_campaign_keys(client, sources={source})
