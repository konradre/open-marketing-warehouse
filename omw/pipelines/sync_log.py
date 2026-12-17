"""The sync log, written last and only by a run that synced.

Every pipeline appends one row per run to ``raw.<source>___sync_windows``; the freshness check reads its
latest ``loaded_at`` as the last successful sync (DESIGN.md §7). As one resource among the others the row
is extracted first, before any data is fetched (dlt takes one item from every resource in turn), so a run
that then pulled nothing, or that the Meta pacer ended early, still logged a sync and the source looked
fresh while its data aged.

``run_then_log`` runs the same source in two parts inside one ``pipeline.run``: every data resource, then
the log. dlt extracts the parts in order into one load package, so the log row is decided when the data is
in, and loads with it or not at all.

A run is a sync only when every slice it logs (each account or property of the window) loaded rows in the
required grain: zero rows for a window that should have data is a failure (the dlt-custom-source skill), and
one empty property among several must not keep the whole source looking fresh. An ad account is expected to
have data only while it runs something live: with ``live``, an account with no live row in a resource the same
run pulled (its campaigns, its ad sets) may come back empty and still be a sync. What counts as live is the
caller's test. Clearing rows (``omw.sources.slices``) delete a day that came back empty; they are neither
data nor counted as loaded.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from typing import Any

import dlt
from dlt.extract import DltResource, DltSource
from dlt.pipeline.trace import PipelineTrace

from omw.sources.slices import is_cleared

SYNC_LOG = "sync_windows"


@dataclass
class SyncResult:
    counts: dict[str, int] = field(default_factory=dict)
    """Rows loaded per table. Clearing rows delete a slice and are never stored, so they are not counted."""
    empty: list[str] = field(default_factory=list)
    """The slices (``per`` values, or the required grain itself) that loaded no row: the run is no sync."""
    logged: bool = False
    """Whether the run wrote its sync log row."""


@dataclass(frozen=True)
class LiveGate:
    """Which slices are live, decided from the rows of several resources together: a campaign is live only
    under a live parent and with a live child of its own, which per-resource tests (``live``) cannot see.

    ``needs`` must be selected for the gate to apply (without it every slice is required); each selected
    resource of ``resources`` hands its rows to ``live`` (resource name -> rows), which returns the ``per``
    values that are expected to load rows."""

    needs: str
    resources: Collection[str]
    live: Callable[[Mapping[str, list[Mapping[str, Any]]]], set[Any]]


_CLEARED: dict[str, tuple[str, Counter[str]]] = {}
"""Clearing rows per table of the last ``run_then_log`` of each pipeline in this process, with the trace of
that run: ``data_row_counts`` leaves them out of the counts the trace reports."""


def normalized_counts(pipeline: dlt.Pipeline) -> dict[str, int]:
    """Rows per table in the last normalize step, clearing rows included; empty if nothing was normalized."""
    trace = pipeline.last_trace
    if trace is None or trace.last_normalize_info is None:
        return {}
    return dict(trace.last_normalize_info.row_counts)


def data_row_counts(pipeline_name: str, trace: PipelineTrace | None) -> dict[str, int]:
    """Rows per table in the normalize step of ``trace``, without the clearing rows ``run_then_log`` counted
    for that same run (a pipeline attached again by name reads the same trace back)."""
    if trace is None or trace.last_normalize_info is None:
        return {}
    counts = dict(trace.last_normalize_info.row_counts)
    transaction, cleared = _CLEARED.get(pipeline_name, ("", Counter()))
    if transaction != trace.transaction_id:
        return counts
    for table, n in cleared.items():
        if table in counts:
            counts[table] -= n
            if counts[table] <= 0:
                del counts[table]
    return counts


def _table(resource: DltResource) -> str:
    name = resource.table_name
    return name if isinstance(name, str) else resource.name


def run_then_log(
    pipeline: dlt.Pipeline,
    source: DltSource,
    require_rows: str | None = None,
    synced: Callable[[], bool] | None = None,
    per: str | None = None,
    live: Mapping[str, Callable[[Mapping[str, Any]], bool]] | LiveGate | None = None,
) -> SyncResult:
    """Load ``source``; write its sync log rows only when the run was a sync.

    ``require_rows`` names a resource that must yield at least one row (the ``core`` grain of a report
    source). With ``per`` (a column of both that resource and the log, such as ``account_id``), every value
    the log would record must have a row of its own. ``live`` (resources with a ``per`` column, each with a
    test of its rows, such as the campaigns and "is it running") narrows that to the values with a live row
    in every one of them this run pulled; a resource that is not selected tells nothing, and when the run
    pulls none of them every value is required. A ``LiveGate`` decides from the rows of its resources
    together instead. ``synced`` is asked once the data is extracted (the Meta pacer: did it stop). Without
    either the row is always written, after the data.
    """
    if live is not None and per is None:
        raise ValueError("live needs per: the column that ties a live row to a slice of the log")
    names = [name for name in source.resources.selected if name != SYNC_LOG]
    data = source.with_resources(*names)
    log = source.with_resources(SYNC_LOG)
    expected: list[Any] = []
    if require_rows is not None and per is not None and SYNC_LOG in log.resources:
        # The log rows are built from the configuration alone: reading them fetches nothing.
        expected = sorted({row[per] for row in log.resources[SYNC_LOG]}, key=str)
    cleared: Counter[str] = Counter()
    found: Counter[Any] = Counter()
    # An unselected resource stays in ``data.resources`` (dlt flips only its flag) and yields nothing.
    selected = data.resources.selected
    joined = live if isinstance(live, LiveGate) and live.needs in selected else None
    tests = {} if isinstance(live, LiveGate) else (live or {})
    gates = {name: test for name, test in tests.items() if name in selected}
    live_values: dict[str, set[Any]] = {name: set() for name in gates}
    gate_rows: dict[str, list[Mapping[str, Any]]] = (
        {name: [] for name in joined.resources if name in selected} if joined is not None else {}
    )
    result = SyncResult()

    def tally(table: str) -> Callable[[Any], Any]:
        def step(item: Any) -> Any:
            if is_cleared(item):
                cleared[table] += 1
            return item

        return step

    def count(item: Any) -> Any:
        if not is_cleared(item):
            found[item.get(per) if per is not None and isinstance(item, Mapping) else None] += 1
        return item

    def mark_live(name: str, test: Callable[[Mapping[str, Any]], bool]) -> Callable[[Any], Any]:
        def step(item: Any) -> Any:
            if isinstance(item, Mapping) and test(item):
                live_values[name].add(item.get(per))
            return item

        return step

    def collect(name: str) -> Callable[[Any], Any]:
        def step(item: Any) -> Any:
            if isinstance(item, Mapping):
                gate_rows[name].append(item)
            return item

        return step

    def is_live(value: Any) -> bool:
        if joined is not None and value not in joined.live(gate_rows):
            return False
        return all(value in values for values in live_values.values())

    def empty() -> list[str]:
        if require_rows is None:
            return []
        if not expected:
            return [] if sum(found.values()) else [require_rows]
        required = [value for value in expected if is_live(value)]
        return [str(value) for value in required if not found[value]]

    def is_sync(_row: Any) -> bool:
        return not empty() and (synced is None or synced())

    for resource in data.resources.values():
        resource.add_map(tally(_table(resource)))
    if require_rows is not None and require_rows in data.resources:  # not selected: no rows, no sync
        data.resources[require_rows].add_map(count)
    for name, test in gates.items():
        data.resources[name].add_map(mark_live(name, test))
    for name in gate_rows:
        data.resources[name].add_map(collect(name))
    log.resources[SYNC_LOG].add_filter(is_sync)
    pipeline.run([data, log])

    trace = pipeline.last_trace
    if trace is not None:
        _CLEARED[pipeline.pipeline_name] = (trace.transaction_id, cleared)
    result.counts = data_row_counts(pipeline.pipeline_name, trace)
    result.empty = empty()
    result.logged = result.counts.get(SYNC_LOG, 0) > 0
    return result
