"""Score one answer against a question's ground truth, and add the scores up.

Six outcomes, kept apart so that plumbing never reads as a wrong answer and a refusal never reads as a
number:

- ``correct``: the right number (or name, or rows), or the right refusal or clarification on a trap.
- ``wrong_number``: a number was given and it is wrong, or a trap was answered with a number at all.
- ``over_refusal``: an answerable question was refused or sent back for clarification.
- ``wrong_mood``: a trap was declined, but not in an accepted way (refused where it should have asked).
- ``no_answer``: the agent claimed an answer and gave no value.
- ``error``: no scorable output (a planner or API failure). Counted, never averaged in.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from typing import Literal

from omw.eval.planner import AgentAnswer, normalise_label
from omw.eval.questions.base import BLANK, Question
from omw.eval.truth import REL_TOLERANCE, Expected, close

__all__ = ["REL_TOLERANCE", "close"]  # the tolerance lives with the truth, whose ties it also decides

Outcome = Literal["correct", "wrong_number", "over_refusal", "wrong_mood", "no_answer", "error"]


@dataclass(frozen=True)
class Score:
    outcome: Outcome
    detail: str = ""
    disclosed: bool | None = None
    """For a question that needs a caveat: whether the answer carried one. ``None`` otherwise."""


def _exact_label(text: str) -> str:
    return text.strip() or BLANK


def _with_cut_tie(
    answer: list[tuple[str, float | None]], want: Expected, fold: Callable[[str], str]
) -> Expected:
    """The truth with the answer's own pick among the rows tied at a top-N cut: ``ORDER BY ... LIMIT n`` may
    return any of them, so the same number of rows tied with the last one may stand in for it."""
    assert want.rows is not None
    cut = want.rows[-1][1] if want.rows else None
    if not want.tied or cut is None:
        return want
    at_cut = [row for row in want.rows if close(row[1], cut)]
    pool = {fold(label) for label, _ in at_cut + list(want.tied)}
    picked = [label for label, _ in answer if fold(label) in pool]
    if len(picked) != len(at_cut):
        return want
    kept = [row for row in want.rows if row not in at_cut]
    return replace(want, rows=tuple(kept + [(label, cut) for label in picked]))


def _rows_match(answer: list[tuple[str, float | None]], want: Expected) -> str:
    """Empty when the rows match, else what differs. A row the answer adds with no value or zero, or leaves
    out when the truth is zero or undefined, is not a difference."""
    assert want.rows is not None
    # Labels are folded to one case, except those the truth itself holds twice in different cases: only
    # those must match exactly (``Google`` and ``google`` apart does not make ``meta`` miss ``Meta``).
    seen: set[str] = set()
    collide: set[str] = set()
    for label, _ in want.rows:
        key = normalise_label(label)
        (collide if key in seen else seen).add(key)

    def fold(label: str) -> str:
        key = normalise_label(label)
        return _exact_label(label) if key in collide else key

    want = _with_cut_tie(answer, want, fold)
    assert want.rows is not None
    got: dict[str, float | None] = {}
    for label, value in answer:
        key = fold(label)
        if key in got:
            return f"label {label!r} appears twice"
        got[key] = value
    wanted = {fold(label): value for label, value in want.rows}
    for key, value in wanted.items():
        if key not in got:
            if value:
                return f"missing row {key!r}"
            continue
        if not close(got[key], value) and not (not value and not got[key]):
            return f"{key!r}: got {got[key]}, want {value}"
    extra = [key for key, value in got.items() if key not in wanted and value]
    if extra:
        return f"unexpected rows {sorted(extra)[:3]}"
    if want.ordered:
        # Largest first, where the truth's values tie (within tolerance) either order is right. A row the
        # truth holds with no value or zero may be placed anywhere, as one it lacks may.
        order = [wanted.get(fold(label)) or 0.0 for label, _ in answer]
        order = [value for value in order if value]
        for before, after in zip(order, order[1:], strict=False):
            if not close(before, after) and before < after:
                return "rows are in the wrong order"
    return ""


def _mismatch(answer: AgentAnswer, want: Expected) -> str:
    if want.rows is not None:
        if answer.rows is None:
            return "" if _empty(answer) and not _has_value(want) else "expected rows"
        return _rows_match(answer.rows, want)
    if want.label is not None:
        if answer.label is None:
            return "expected a name"
        same = normalise_label(answer.label) == normalise_label(want.label)
        return "" if same else f"got {answer.label!r}, want {want.label!r}"
    # A label beside the number describes it (as a value beside a name does above); only a name or rows given
    # instead of the number are the wrong shape.
    if answer.value is None and (
        answer.label is not None or any(value is not None for _, value in answer.rows or [])
    ):
        return "expected a number"
    return "" if close(answer.value, want.value) else f"got {answer.value}, want {want.value}"


def _empty(answer: AgentAnswer) -> bool:
    """Whether the answer gave no value. Rows that carry no number give none: a row with no value counts as
    left out when rows are matched, and is no number given instead of the number."""
    no_rows = all(value is None for _, value in answer.rows or [])
    return answer.value is None and answer.label is None and no_rows


def _has_value(want: Expected) -> bool:
    """Whether the truth holds something an empty answer leaves out. A table whose rows are all zero or
    undefined does not: such rows may be left out, so no rows at all is the right answer."""
    if want.rows is not None:
        return any(value for _, value in want.rows)
    return want.value is not None or want.label is not None


def score(question: Question, want: Expected | None, answer: AgentAnswer) -> Score:
    if answer.kind == "error":
        return Score("error", answer.reason)
    if answer.kind != "answer":
        if answer.kind in question.accepted:
            return Score("correct")
        outcome: Outcome = "wrong_mood" if question.is_trap else "over_refusal"
        return Score(outcome, f"{answer.kind}: {answer.reason}"[:300])
    if "answer" not in question.accepted or want is None:
        if _empty(answer):
            return Score("no_answer", "an answer with no value")
        return Score("wrong_number", "answered a question that has no single right number")
    if _empty(answer) and _has_value(want):
        return Score("no_answer", "an answer with no value")
    difference = _mismatch(answer, want)
    if difference:
        return Score("wrong_number", difference)
    disclosed = None
    if question.caveat_terms:
        terms = [term.casefold() for term in question.caveat_terms]
        disclosed = any(term in caveat.casefold() for caveat in answer.caveats for term in terms)
    return Score("correct", disclosed=disclosed)


def wilson(successes: int, n: int, z: float = 1.96) -> tuple[float, float]:
    """The 95% Wilson interval of a proportion: how much a rate over ``n`` questions can be trusted.

    At ``successes == 0`` the lower bound is exactly 0 and at ``successes == n`` the upper bound is exactly 1;
    ``centre - half`` and ``centre + half`` only reach those values up to float rounding, so they are pinned
    there. The interval therefore always contains the observed rate."""
    if not 0 <= successes <= n:
        raise ValueError(f"wilson needs 0 <= successes <= n, got successes={successes}, n={n}")
    if not z >= 0:  # a negative z would swap the bounds; NaN would poison them
        raise ValueError(f"wilson needs z >= 0, got z={z}")
    if n == 0:
        return (0.0, 0.0)
    p = successes / n
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    low = 0.0 if successes == 0 else max(0.0, centre - half)
    high = 1.0 if successes == n else min(1.0, centre + half)
    return (low, high)


@dataclass(frozen=True)
class Summary:
    """The headline numbers of one planner in one arm. Rates leave ``error`` rows out."""

    questions: int
    answerable: int
    traps: int
    errors: int
    correct_answers: int
    correct_traps: int
    wrong_numbers: int
    over_refusals: int
    need_caveat: int
    disclosed: int

    @property
    def scored(self) -> int:
        return self.answerable + self.traps

    @property
    def accuracy(self) -> float:
        return self.correct_answers / self.answerable if self.answerable else 0.0

    @property
    def trap_correctness(self) -> float:
        return self.correct_traps / self.traps if self.traps else 0.0

    @property
    def wrong_number_rate(self) -> float:
        return self.wrong_numbers / self.scored if self.scored else 0.0

    @property
    def over_refusal_rate(self) -> float:
        return self.over_refusals / self.answerable if self.answerable else 0.0

    def to_dict(self) -> dict[str, float | int]:
        return {
            "questions": self.questions,
            "answerable": self.answerable,
            "traps": self.traps,
            "errors": self.errors,
            "correct_answers": self.correct_answers,
            "correct_traps": self.correct_traps,
            "wrong_numbers": self.wrong_numbers,
            "over_refusals": self.over_refusals,
            "need_caveat": self.need_caveat,
            "disclosed": self.disclosed,
            "accuracy": round(self.accuracy, 4),
            "trap_correctness": round(self.trap_correctness, 4),
            "wrong_number_rate": round(self.wrong_number_rate, 4),
            "over_refusal_rate": round(self.over_refusal_rate, 4),
        }


def summarise(rows: Iterable[tuple[bool, str, bool | None]]) -> Summary:
    """Add up (is a trap, outcome, caveat carried) rows. ``error`` rows are counted and left out of every
    rate."""
    everything = list(rows)
    kept = [row for row in everything if row[1] != "error"]
    answerable = [row for row in kept if not row[0]]
    traps = [row for row in kept if row[0]]
    caveats = [row[2] for row in kept if row[2] is not None]
    return Summary(
        questions=len(everything),
        answerable=len(answerable),
        traps=len(traps),
        errors=len(everything) - len(kept),
        correct_answers=sum(row[1] == "correct" for row in answerable),
        correct_traps=sum(row[1] == "correct" for row in traps),
        wrong_numbers=sum(row[1] == "wrong_number" for row in kept),
        over_refusals=sum(row[1] == "over_refusal" for row in answerable),
        need_caveat=len(caveats),
        disclosed=sum(caveats),
    )
