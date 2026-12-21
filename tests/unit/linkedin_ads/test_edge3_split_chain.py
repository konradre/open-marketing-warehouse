"""Round 3 on the per-account runs (slices ruling Q3): ``_split_day_error``, which decides whether a failed
account is skipped (a split day that does not add up) or stops the run (anything else). It must find the
``SplitDayError`` however deep dlt wrapped it, through ``.exception``, ``__cause__`` and ``__context__``,
never mistake a parent or sibling error for one, and always end, even on a cyclic chain."""

from __future__ import annotations

import pytest
import requests
from dlt.pipeline.exceptions import PipelineStepFailed

from omw.pipelines.linkedin_ads import _split_day_error
from omw.sources.linkedin_ads.analytics import (
    AnalyticsCapError,
    AnalyticsDuplicateError,
    SplitDayError,
    SplitDayTotalsError,
)


class _Pipeline:
    has_pending_data = False
    pipeline_name = "linkedin_ads"


def _step_failed(exception: BaseException, step: str = "extract") -> PipelineStepFailed:
    """What ``pipeline.run`` raises: dlt sets ``.exception`` and raises ``from`` it."""
    try:
        raise PipelineStepFailed(_Pipeline(), step, "1", exception) from exception  # type: ignore[arg-type]
    except PipelineStepFailed as failure:
        return failure


def _caused(outer: BaseException, cause: BaseException) -> BaseException:
    outer.__cause__ = cause
    return outer


def _during(outer: BaseException, context: BaseException) -> BaseException:
    outer.__context__ = context
    return outer


class _WrapperError(Exception):
    """A wrapper that, like ``PipelineStepFailed``, keeps the error it wraps on ``.exception``."""

    def __init__(self, exception: BaseException | None) -> None:
        super().__init__("wrapped")
        self.exception = exception


# --- what counts as a split day ---


def test_a_bare_split_day_error_is_itself() -> None:
    split = SplitDayError("batches 10 impressions, account 11")
    assert _split_day_error(split) is split


def test_a_split_day_totals_error_is_a_split_day() -> None:
    """The account-total check raises the subclass; it is confined to its account like any split day."""
    totals = SplitDayTotalsError("account total 12 impressions, batches 11")
    assert _split_day_error(_step_failed(totals)) is totals


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(AnalyticsCapError("a single day is still at the cap"), id="the-parent-cap-error"),
        pytest.param(AnalyticsDuplicateError("creative 1 twice"), id="a-duplicate"),
        pytest.param(requests.HTTPError("500 Server Error"), id="an-http-error"),
        pytest.param(ValueError("blank id"), id="a-value-error"),
    ],
)
def test_no_other_error_is_taken_for_a_split_day(error: BaseException) -> None:
    """``SplitDayError`` subclasses ``AnalyticsCapError``: the parent (a day that cannot be split at all) must
    still stop the run."""
    assert _split_day_error(_step_failed(error)) is None
    assert _split_day_error(error) is None


# --- every way dlt wraps it ---


def test_found_through_the_step_failure_dlt_raises() -> None:
    split = SplitDayError("short batch")
    assert _split_day_error(_step_failed(split)) is split


def test_found_through_a_wrapper_that_only_sets_dot_exception() -> None:
    split = SplitDayError("short batch")
    assert _split_day_error(_WrapperError(split)) is split


def test_found_through_an_explicit_cause_chain() -> None:
    """dlt's extract raises a ``ResourceExtractionError`` ``from`` the generator's error, and the step failure
    ``from`` that: two hops of ``__cause__`` under ``.exception``."""
    split = SplitDayError("short batch")
    extraction = _caused(RuntimeError("extraction of resource ad_analytics_creatives failed"), split)
    assert _split_day_error(_step_failed(extraction)) is split


def test_found_through_an_implicit_context_chain() -> None:
    split = SplitDayError("short batch")
    assert _split_day_error(_step_failed(_during(RuntimeError("while closing"), split))) is split


def test_found_through_a_wrapper_whose_dot_exception_is_none() -> None:
    split = SplitDayError("short batch")
    assert _split_day_error(_caused(_WrapperError(None), split)) is split


def test_found_many_levels_deep() -> None:
    split = SplitDayError("short batch")
    error: BaseException = split
    for level in range(50):
        error = _caused(RuntimeError(f"level {level}"), error) if level % 2 else _WrapperError(error)
    assert _split_day_error(_step_failed(error)) is split


def test_a_real_raise_from_chain_is_followed() -> None:
    """The chain Python builds itself, not one set by hand."""
    try:
        try:
            raise SplitDayError("short batch")
        except SplitDayError as split:
            raise RuntimeError("extraction failed") from split
    except RuntimeError as extraction:
        found = _split_day_error(_step_failed(extraction))
    assert isinstance(found, SplitDayError) and str(found) == "short batch"


# --- a non-split error inside the chain ---


def test_a_split_day_caused_by_an_http_error_is_still_a_split_day() -> None:
    """The outermost split day wins: what caused it does not turn it into another failure."""
    split = _caused(SplitDayError("account total request failed mid-check"), requests.HTTPError("503"))
    assert _split_day_error(_step_failed(split)) is split


def test_the_outermost_split_day_is_the_one_reported() -> None:
    inner = SplitDayError("inner")
    outer = _caused(SplitDayTotalsError("outer"), inner)
    assert _split_day_error(_step_failed(outer)) is outer


def test_a_chain_of_other_errors_with_no_split_day_is_none() -> None:
    chain = _caused(RuntimeError("a"), _during(requests.HTTPError("b"), AnalyticsCapError("c")))
    assert _split_day_error(_step_failed(chain)) is None


# --- cyclic chains end ---


def test_an_error_that_is_its_own_cause_ends() -> None:
    error = RuntimeError("loop")
    error.__cause__ = error
    assert _split_day_error(_step_failed(error)) is None


def test_a_two_error_cycle_ends() -> None:
    first, second = RuntimeError("first"), RuntimeError("second")
    first.__cause__, second.__context__ = second, first
    assert _split_day_error(first) is None


def test_a_wrapper_holding_itself_on_dot_exception_ends() -> None:
    wrapper = _WrapperError(None)
    wrapper.exception = wrapper
    assert _split_day_error(wrapper) is None


def test_a_split_day_behind_a_cycle_entry_is_still_found() -> None:
    """A chain that loops back to its start after passing a split day: the split day is reached first."""
    split = SplitDayError("short batch")
    head = _WrapperError(split)
    split.__cause__ = head
    assert _split_day_error(head) is split
