"""Detached relocate apply worker (issue #213, ADR-0015).

A public call must return well inside its deadline whatever the plan weighs, so it
only starts a worker process and reports on it. One worker per run is guaranteed by
an OS lock whose descriptor the launcher hands over to the child: the lock is held
without a gap from the launch decision until the worker exits, however it exits.

The Windows mover can outlive a killed worker. It keeps its receipt log open without
sharing write access, so an unwritable log means that files may still be moving.
"""

from __future__ import annotations

import errno
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Sequence

from video_pipeline.platform.writer_lock import workflow_writer

from .models import now_iso

try:
    import fcntl
except ImportError:  # native Windows: no descriptor hand-over, apply stays in-process
    fcntl = None  # type: ignore[assignment]

LOCK_NAME = "relocate_apply_worker.lock"
RECORD_NAME = "relocate_apply_worker.json"
LOG_NAME = "relocate_apply_worker.log"

RUNNING_OUTCOME = "relocate_apply_running"
CONTINUE_ACTION = "continue_relocate_apply"
WORKER_ACTIONS = (CONTINUE_ACTION, "reconcile_relocate_apply", "settle_interrupted_move")

# How long a public call waits for a freshly started worker, so that small plans
# still answer with their final result.
DEFAULT_WAIT_SECONDS = 15.0
# A mover whose starter died may not have created its receipt log yet.
NATIVE_START_GRACE_SECONDS = 60.0
# Between chunks the worker gives the ops-wide writer scope to whoever waits for it.
YIELD_SECONDS = 1.0
# A daily job may own the writer scope for long; waiting is safe, nothing is in flight.
WORKER_LOCK_WAIT_SECONDS = 6 * 3600.0


def supported() -> bool:
    return fcntl is not None


def _path(run_dir: Path, name: str) -> Path:
    return run_dir / "apply" / name


def _try_flock(fd: int, mode: int) -> bool:
    try:
        fcntl.flock(fd, mode | fcntl.LOCK_NB)
        return True
    except OSError as exc:
        if exc.errno in (errno.EACCES, errno.EAGAIN):
            return False
        raise


def acquire_lock(run_dir: Path, *, wait: float = 1.0) -> int | None:
    """Exclusive worker lock, or None when a worker owns it."""
    path = _path(run_dir, LOCK_NAME)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    deadline = time.monotonic() + wait
    try:
        while not _try_flock(fd, fcntl.LOCK_EX):
            # worker_active() takes a shared lock for an instant; do not mistake it for a worker.
            if time.monotonic() >= deadline:
                os.close(fd)
                return None
            time.sleep(0.02)
    except BaseException:
        os.close(fd)
        raise
    return fd


def worker_active(run_dir: Path) -> bool:
    path = _path(run_dir, LOCK_NAME)
    if fcntl is None or not path.exists():
        return False
    fd = os.open(path, os.O_RDWR)
    try:
        return not _try_flock(fd, fcntl.LOCK_SH)
    finally:
        os.close(fd)


def _seconds_since(value: Any) -> float:
    try:
        then = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return float("inf")
    if then.tzinfo is None:
        then = then.astimezone()
    return (datetime.now(timezone.utc) - then).total_seconds()


def native_mover_active(state: dict[str, Any] | None) -> bool:
    """Whether the mover of the in-flight chunk may still be touching files."""
    in_flight = (state or {}).get("inFlight")
    if not in_flight:
        return False
    chunk = next((c for c in state["chunks"] if c["index"] == in_flight["chunk"]), None)
    if chunk is None:
        return False
    log = Path(chunk["localLog"])
    try:
        os.close(os.open(log, os.O_RDWR))
        return False
    except FileNotFoundError:
        if in_flight.get("callReturned"):
            return False
        return 0 <= _seconds_since(in_flight.get("since")) < NATIVE_START_GRACE_SECONDS
    except OSError as exc:
        if exc.errno == errno.EBUSY:
            return True
        # A sharing violation surfaces as EACCES although the file itself is writable.
        return exc.errno in (errno.EACCES, errno.EPERM) and bool(log.stat().st_mode & 0o200)


def running_owner(run_dir: Path, state: dict[str, Any] | None) -> str | None:
    if worker_active(run_dir):
        return "worker"
    return "native_mover" if native_mover_active(state) else None


def read_record(run_dir: Path) -> dict[str, Any] | None:
    try:
        record = json.loads(_path(run_dir, RECORD_NAME).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return record if isinstance(record, dict) else None


def write_record(run_dir: Path, record: dict[str, Any]) -> None:
    path = _path(run_dir, RECORD_NAME)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(record, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def default_command(ops_root: Path, run_id: str, action: str, lock_fd: int) -> list[str]:
    cli = Path(__file__).resolve().parents[2] / "workflow_cli.py"
    return [sys.executable, str(cli), "apply-worker", "--windows-ops-root", str(ops_root),
            "--run-id", run_id, "--action", action, "--lock-fd", str(lock_fd)]


def launch(
    ops_root: Path, run_id: str, run_dir: Path, action: str,
    *, command: Callable[[Path, str, str, int], Sequence[str]] = default_command,
) -> subprocess.Popen | None:
    """Start the worker in its own session. None when another worker already runs."""
    fd = acquire_lock(run_dir)
    if fd is None:
        return None
    try:
        log = _path(run_dir, LOG_NAME)
        write_record(run_dir, {"action": action, "startedAt": now_iso(), "log": str(log)})
        with log.open("ab") as out:
            # Own session: the caller's deadline kills its process group, not this worker.
            # No inherited pipes: the caller's stdout must reach EOF when the call ends.
            return subprocess.Popen(
                list(command(ops_root, run_id, action, fd)),
                stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
                cwd=str(Path(__file__).resolve().parents[2]), pass_fds=[fd], start_new_session=True,
            )
    finally:
        os.close(fd)


def adopt_lock(run_dir: Path, lock_fd: int) -> None:
    """Prove that this process owns the worker lock, and keep it from its own children."""
    if fcntl is None:
        raise RuntimeError("the detached apply worker needs POSIX file locks")
    if not os.path.samestat(os.fstat(lock_fd), os.stat(_path(run_dir, LOCK_NAME))):
        raise RuntimeError("--lock-fd is not the worker lock of this run")
    if not _try_flock(lock_fd, fcntl.LOCK_EX):
        raise RuntimeError("another apply worker owns this run")
    os.set_inheritable(lock_fd, False)


def run(
    ops_root: Path, run_dir: Path, action: str, lock_fd: int, step: Callable[[str], Any],
    *, in_progress: str,
) -> dict[str, Any]:
    """Worker body. ``step`` does one bounded piece of work under the writer scope."""
    if action not in WORKER_ACTIONS:
        raise ValueError(f"unsupported apply worker action: {action}")
    adopt_lock(run_dir, lock_fd)
    record = {**(read_record(run_dir) or {}), "action": action, "pid": os.getpid()}
    write_record(run_dir, record)
    try:
        while True:
            with workflow_writer(ops_root, timeout=WORKER_LOCK_WAIT_SECONDS):
                result = step(action)
            if action != CONTINUE_ACTION or result.outcome != in_progress:
                break
            time.sleep(YIELD_SECONDS)
        record.update(ok=bool(result.ok), outcome=result.outcome)
    except Exception as exc:
        record.update(ok=False, outcome="relocate_apply_worker_failed",
                      error=str(exc), exceptionType=type(exc).__name__)
    record["finishedAt"] = now_iso()
    write_record(run_dir, record)
    return record
