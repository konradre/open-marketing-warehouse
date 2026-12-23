"""Finishing what an interrupted run left behind, before a pipeline fetches anything new."""

from __future__ import annotations

import fcntl
import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import dlt
from dlt.common.pipeline import get_dlt_pipelines_dir

log = logging.getLogger(__name__)


def drain(pipeline: dlt.Pipeline) -> bool:
    """Load every package an earlier run left, extracted or normalized. Returns whether there was one.

    ``pipeline.load()`` alone only loads normalized packages. One that was extracted and no further stays
    pending, and the next ``pipeline.run(source)`` then loads it and returns without reading ``source``."""
    if not pipeline.has_pending_data:
        return False
    log.warning("loading a pending package from an earlier run first")
    pipeline.normalize()
    pipeline.load()
    return True


_held = threading.local()


WAIT_SECONDS = 1800.0
"""For the folder. A daily load and one load of a backfill each take minutes; whoever waits longer than this
behind another run says so and ends, and the scheduler starts it again."""


class PipelineBusyError(RuntimeError):
    """Another run of the same source held the pipeline's folder for too long."""


def working_folder(pipeline_name: str, pipelines_dir: str | None = None) -> Path:
    """Where dlt keeps the pipeline of that name, known before the pipeline exists: building it can already
    change the folder."""
    return (Path(pipelines_dir or get_dlt_pipelines_dir()) / pipeline_name).resolve()


def _folder(of: dlt.Pipeline | str | Path) -> Path | None:
    where = of if isinstance(of, (str, Path)) else getattr(of, "working_dir", None)
    return Path(where).resolve() if where else None


@contextmanager
def alone(pipeline: dlt.Pipeline | str | Path, wait_seconds: float = WAIT_SECONDS) -> Iterator[None]:
    """Hold a pipeline's working folder alone, across processes, for as long as the block runs: the pipeline,
    or the folder itself (``working_folder``) while there is no pipeline yet. Two runs of one source share
    that folder; a package one of them has extracted and not loaded is taken by the other's ``pipeline.run``,
    which then returns without reading what it was given. Whoever extracts and loads inside this block is not
    interleaved with another that does the same. It waits for the other, ``wait_seconds`` at most, and then
    raises ``PipelineBusyError``: a run that hangs must not stall the others without a word.

    Taken again for the SAME folder inside itself it does nothing; another folder is another lock, and is
    taken. A pipeline without a folder shares none, and holds nothing."""
    folder = _folder(pipeline)
    if folder is None:
        yield
        return
    depth: dict[Path, int] = _held.__dict__.setdefault("depth", {})
    if depth.get(folder):
        depth[folder] += 1
        try:
            yield
        finally:
            depth[folder] -= 1
        return
    folder.parent.mkdir(parents=True, exist_ok=True)
    with open(folder.parent / f".{folder.name}.lock", "w") as lock:
        deadline = time.monotonic() + wait_seconds
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise PipelineBusyError(
                        f"another run has held {folder.name} for {wait_seconds:.0f} seconds"
                    ) from None
                time.sleep(min(1.0, max(wait_seconds / 100, 0.01)))
        depth[folder] = 1
        try:
            yield
        finally:
            del depth[folder]
            fcntl.flock(lock, fcntl.LOCK_UN)
