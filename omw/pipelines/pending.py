"""Finishing what an interrupted run left behind, before a pipeline fetches anything new."""

from __future__ import annotations

import fcntl
import logging
import os
import re
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import dlt
from dlt.common.pipeline import get_dlt_pipelines_dir

log = logging.getLogger(__name__)


def drain(pipeline: dlt.Pipeline) -> bool:
    """Load every package an earlier run left, extracted or normalized. Returns whether there was one.

    ``pipeline.load()`` alone only loads normalized packages. One that was extracted and no further stays
    pending, and the next ``pipeline.run(source)`` then loads it and returns without reading ``source``.

    A leftover package with a job that failed for good is an error here, whatever the configuration says of
    such jobs: nobody else will ever say that its rows are missing. Where dlt is set not to raise on such a
    job, the package is finished by then and the run after this error starts clean; where it raises itself
    (its default), the package stays and every run ends here until somebody looks at it. Either way, what
    was not stored is not in the warehouse, and whoever plans from the warehouse asks for it again."""
    if not pipeline.has_pending_data:
        return False
    log.warning("loading a pending package from an earlier run first")
    pipeline.normalize()
    pipeline.load().raise_on_failed_jobs()
    return True


_held = threading.local()


WAIT_SECONDS = 1800.0
"""For the folder. A daily load and one load of a backfill each take minutes; whoever waits longer than this
behind another run says so and ends, and the scheduler starts it again."""


class PipelineBusyError(RuntimeError):
    """Another run of the same source held the pipeline's folder for too long."""


def pipelines_home(pipeline_name: str, pipelines_dir: str | None = None) -> str:
    """The directory the pipeline of that name is kept in: the one given, else the one dlt is configured with
    (for this pipeline, then for all), else dlt's own. Whoever builds the pipeline passes THIS to dlt, so the
    folder that is locked and the folder dlt builds are one, wherever the setting came from."""
    keys = (f"pipelines.{pipeline_name}.pipelines_dir", "pipelines.pipelines_dir", "pipelines_dir")
    configured = next((found for key in keys if (found := dlt.config.get(key, str))), None)
    return str(pipelines_dir or configured or get_dlt_pipelines_dir())


def working_folder(pipeline_name: str, pipelines_dir: str | None = None) -> Path:
    """Where dlt keeps the pipeline of that name, known before the pipeline exists: building it can already
    change the folder."""
    return (Path(pipelines_home(pipeline_name, pipelines_dir)) / pipeline_name).resolve()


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

    Taken again for the SAME folder inside itself, by the same thread of the same process, it does nothing;
    another folder is another lock, and is taken. A process forked inside the block holds nothing of its
    parent's: it waits like any other. A pipeline without a folder shares none, and holds nothing."""
    where = _folder(pipeline)
    if where is None:
        yield
        return
    owner = os.getpid()
    folder = (owner, where)  # a forked child inherits this thread's memory, and not its hold
    depth: dict[tuple[int, Path], int] = _held.__dict__.setdefault("depth", {})
    if depth.get(folder):
        depth[folder] += 1
        try:
            yield
        finally:
            depth[folder] -= 1
        return
    where.parent.mkdir(parents=True, exist_ok=True)
    with open(where.parent / f".{where.name}.lock", "w") as lock:
        deadline = time.monotonic() + wait_seconds
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise PipelineBusyError(
                        f"another run has held {where.name} for {wait_seconds:.0f} seconds"
                    ) from None
                time.sleep(min(1.0, max(wait_seconds / 100, 0.01)))
        depth[folder] = 1
        try:
            yield
        finally:
            depth.pop(folder, None)
            if os.getpid() == owner:  # a child forked inside the block shares the lock: not its to open
                fcntl.flock(lock, fcntl.LOCK_UN)


_NO_FOLDER = uuid4().hex
_NAME = re.compile(r"[0-9A-Za-z_-]{8,64}")


def writers(pipeline: dlt.Pipeline | str | Path) -> tuple[str, ...]:
    """The names under which the pipeline's working folder writes: the first is its own, made once and kept
    beside the lock of the folder (``alone``), so whoever holds that lock is the only run that writes under
    it. A word left in the warehouse under it, by a run that is not there any more, can therefore be told
    from the word of a folder that is at work somewhere else: that one writes under another name. A pipeline
    without a folder shares none, and its name lasts as long as the process.

    Every further line of the file is the name of a folder that is gone for good, which this one follows: a
    person who knows that nothing of that folder runs any more adds its name (the error of the run that is
    refused for it says which). From then on its words count as this folder's own. Nobody else can know that
    a folder is gone, and a name that is added while its folder still runs lets two folders load at once."""
    where = _folder(pipeline)
    if where is None:
        return (_NO_FOLDER,)
    with alone(where):
        kept = where.parent / f".{where.name}.writer"
        names = tuple(kept.read_text().split()) if kept.exists() else ()
        if not names:
            names = (uuid4().hex,)
            fresh = kept.with_name(f"{kept.name}.{os.getpid()}")
            fresh.write_text(names[0] + "\n")
            os.replace(fresh, kept)
        if not all(_NAME.fullmatch(name) for name in names):
            raise ValueError(f"{kept} does not hold the name of a working folder")
        return names


def writer(pipeline: dlt.Pipeline | str | Path) -> str:
    """The folder's own name (``writers``): what its words are written under."""
    return writers(pipeline)[0]
