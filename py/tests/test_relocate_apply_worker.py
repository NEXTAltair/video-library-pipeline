"""Issue #213: public apply calls return in time while a detached worker moves files.

The workers here are real processes in their own session; only the Windows mover and
the DB updater are replaced, by files that survive the death of either side.
"""
import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from tests.test_relocate_chunked_apply import Env, Killed, next_params
from video_pipeline.platform.writer_lock import WriterBusy, workflow_writer
from video_pipeline.workflows import RelocateWorkflowService, apply_worker, chunked_apply
from workflow_cli import _cmd_status

pytestmark = pytest.mark.skipif(not apply_worker.supported(), reason="needs POSIX file locks")

PY_ROOT = Path(__file__).resolve().parents[1]
FILE_BYTES = 2_700_000_000  # ten of these are the 27 GB batch of the issue

# argv: ops_root run_id action lock_fd
WORKER = r'''
import json, sys, time
from pathlib import Path
ops, run_id, action, fd = Path(sys.argv[1]), sys.argv[2], sys.argv[3], int(sys.argv[4])
from video_pipeline.workflows import RelocateApplyConfig, RelocateWorkflowService, apply_worker

apply_worker.YIELD_SECONDS = 0.1

def note(name, value):
    with (ops / name).open("a", encoding="utf-8") as out:
        out.write(value + "\n")

def ps(script, args):
    assert script.endswith("apply_move_plan.ps1"), script
    plan, log = (Path(args[args.index(k) + 1]) for k in ("-PlanJsonl", "-OutJsonl"))
    assert not log.exists()
    rows = [json.loads(l) for l in plan.read_text(encoding="utf-8").splitlines()]
    with log.open("w", encoding="utf-8") as out:
        out.write('{"_meta": {}}\n'); out.flush()
        note("chunks_started", log.name)
        while not (ops / "release").exists():
            time.sleep(0.02)
        for row in rows:
            if "_meta" in row:
                continue
            note("moved", row["src"])
            out.write(json.dumps({"op": "move", "path_id": row["path_id"], "src": row["src"],
                                  "dst": row["dst"], "ok": True}) + "\n")
    return {}

def py(script, args, cwd=None):
    log = Path(args[args.index("--applied") + 1])
    for line in log.read_text(encoding="utf-8").splitlines():
        rec = json.loads(line)
        if rec.get("op") == "move" and rec.get("ok"):
            note("recorded", rec["src"])
    return json.dumps({"updated": 1, "events": 1, "already_applied": 0})

service = RelocateWorkflowService(python_runner=py, powershell_runner=ps, py_root=ops)
record = service.run_apply_worker(RelocateApplyConfig(windows_ops_root=str(ops), run_id=run_id), action, fd)
sys.exit(0 if record["ok"] else 1)
'''


class Detached:
    """Env whose service launches real worker processes."""

    def __init__(self, tmp_path, rows, *, wait=0.2, size_bytes=FILE_BYTES):
        self.env = Env(tmp_path, rows, size_bytes=size_bytes)
        self.ops, self.wait = self.env.ops, wait
        self.run_dir = self.env.store.run_dir(self.env.run_id)
        self.script = tmp_path / "worker_harness.py"
        self.script.write_text(WORKER, encoding="utf-8")
        self.processes = []

    def command(self, ops_root, run_id, action, fd):
        return [sys.executable, "-c", "import sys; sys.path.insert(0, sys.argv.pop(1)); exec(open(sys.argv.pop(1)).read())",
                str(PY_ROOT), str(self.script), str(ops_root), run_id, action, str(fd)]

    def launch(self, *args):
        process = apply_worker.launch(*args, command=self.command)
        if process is not None:
            self.processes.append(process)
        return process

    def resume(self, action, *, wait=None):
        service = RelocateWorkflowService(
            python_runner=self.env._py, powershell_runner=self.env._ps, py_root=self.ops,
            apply_launcher=self.launch, worker_wait_seconds=self.wait if wait is None else wait)
        return service.resume(self.env.cfg, action=action).to_dict()

    def lines(self, name):
        path = self.ops / name
        return path.read_text(encoding="utf-8").splitlines() if path.exists() else []

    def status(self):
        return _cmd_status(type("A", (), {"windows_ops_root": str(self.ops), "run_id": self.env.run_id, "limit": 5,
                                          "include_artifacts": False, "hints_path": ""})())["run"]

    def release(self):
        (self.ops / "release").touch()

    def until(self, check, seconds=30):
        deadline = time.monotonic() + seconds
        while not check():
            assert time.monotonic() < deadline, (self.run_dir / "apply" / apply_worker.LOG_NAME).read_text()
            time.sleep(0.02)

    def close(self):
        for process in self.processes:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
            process.wait()


@pytest.fixture
def detached(tmp_path):
    made = []

    def make(rows, **kwargs):
        made.append(Detached(tmp_path, rows, **kwargs))
        return made[-1]

    yield make
    for item in made:
        item.close()


def test_27gb_apply_returns_at_once_and_every_action_reports_running(detached):
    d = detached(10)
    started = time.monotonic()
    first = d.resume("apply_relocate_move_plan")
    d.until(lambda: d.lines("chunks_started"))
    # The worker now owns the writer scope inside a chunk that never ends by itself.
    with pytest.raises(WriterBusy):
        with workflow_writer(d.ops, timeout=0.05):
            pass
    answers = [first, *(d.resume(a) for a in (
        "continue_relocate_apply", "reconcile_relocate_apply", "settle_interrupted_move", "apply_relocate_move_plan"))]
    # Far below the 30 s wait for the writer scope, let alone the 30 min tool deadline.
    assert time.monotonic() - started < 15
    for answer in answers:
        assert answer["ok"] and answer["phase"] == "applying" and answer["outcome"] == "relocate_apply_running"
        assert answer["nextActions"][0]["tool"] == "video_pipeline_status"
        assert next_params(answer) == {"runId": d.env.run_id}
    assert len(d.processes) == 1 and len(d.lines("chunks_started")) == 1

    status = d.status()
    assert status["applyProgress"]["state"] == "running" and status["applyProgress"]["runningOwner"] == "worker"
    assert status["applyProgress"]["worker"]["pid"] == d.processes[0].pid
    assert status["nextActions"][0]["action"] == "check_relocate_apply_status"

    d.release()
    assert d.processes[0].wait(30) == 0            # unattended: no further call was needed
    status = d.status()
    assert status["phase"] == "complete"
    srcs = [r["src"] for r in d.env.rows]
    assert d.lines("moved") == srcs and d.lines("recorded") == srcs
    assert len(d.lines("chunks_started")) == 10    # two files would exceed the 5 GiB chunk


def test_small_plan_still_answers_with_its_final_result(detached):
    d = detached(3, wait=30, size_bytes=1000)
    d.release()
    done = d.resume("apply_relocate_move_plan")
    assert done["ok"] and done["phase"] == "complete" and done["outcome"] == "relocate_apply_complete"
    assert len(d.lines("moved")) == 3


def killed_between_calls(d):
    """A run left `applying`, ready to continue, by an in-process call that died after chunk 1."""
    d.env.on_chunk = lambda number, rows: 0 if number == 2 else None
    with pytest.raises(Killed):
        d.env.service().resume(d.env.cfg, action="apply_relocate_move_plan")
    state = chunked_apply.load_state(d.run_dir)
    state["inFlight"] = None
    chunked_apply.save_state(d.run_dir, state, "now")


def test_concurrent_continues_start_one_worker(detached):
    d = detached(10)
    killed_between_calls(d)
    answers = []
    threads = [threading.Thread(target=lambda: answers.append(d.resume("continue_relocate_apply"))) for _ in range(4)]
    [t.start() for t in threads]
    [t.join(60) for t in threads]
    assert [a["outcome"] for a in answers] == ["relocate_apply_running"] * 4
    assert len(d.processes) == 1
    d.release()
    assert d.processes[0].wait(30) == 0
    moved = d.env.moved_calls + d.lines("moved")
    assert sorted(moved) == sorted(r["src"] for r in d.env.rows)


def test_killed_worker_is_reconciled_and_finishes_without_repeating_moves(detached):
    d = detached(4)
    d.resume("apply_relocate_move_plan")
    d.until(lambda: d.lines("chunks_started"))
    os.killpg(d.processes[0].pid, signal.SIGKILL)
    d.processes[0].wait()

    status = d.status()
    assert status["applyProgress"]["state"] == "interrupted"
    assert "finishedAt" not in status["applyProgress"]["worker"]
    assert status["nextActions"][0]["params"]["resumeAction"] == "reconcile_relocate_apply"
    refused = d.resume("continue_relocate_apply")
    assert not refused["ok"] and refused["diagnostics"][-1]["code"] == "relocate_apply_interrupted"

    # The interrupted file turns out to be untouched.
    d.script.write_text(WORKER.replace(
        '    assert script.endswith("apply_move_plan.ps1"), script\n',
        '    if script.endswith("settle_interrupted_move.ps1"):\n'
        '        return {"source_exists": True, "destination_exists": False}\n'), encoding="utf-8")
    reconciled = d.resume("reconcile_relocate_apply", wait=30)
    assert reconciled["ok"] and reconciled["outcome"] == "relocate_apply_reconciled"
    assert next_params(reconciled)["resumeAction"] == "continue_relocate_apply"
    d.release()
    done = d.resume("continue_relocate_apply", wait=30)
    assert done["outcome"] == "relocate_apply_complete"
    assert d.lines("moved") == [r["src"] for r in d.env.rows]


def test_surviving_windows_mover_counts_as_running(detached, monkeypatch):
    d = detached(4)
    d.resume("apply_relocate_move_plan")
    d.until(lambda: d.lines("chunks_started"))
    os.killpg(d.processes[0].pid, signal.SIGKILL)
    d.processes[0].wait()
    log = d.run_dir / "apply" / "receipts" / "chunk_0001.jsonl"
    real_open = os.open

    def sharing_violation(path, flags, *args, **kwargs):
        if Path(path) == log and flags & os.O_RDWR:
            raise PermissionError(13, "Permission denied", str(path))
        return real_open(path, flags, *args, **kwargs)

    with monkeypatch.context() as held:
        held.setattr(os, "open", sharing_violation)
        assert d.status()["applyProgress"]["runningOwner"] == "native_mover"
        for action in ("continue_relocate_apply", "reconcile_relocate_apply"):
            answer = d.resume(action)
            assert answer["ok"] and answer["outcome"] == "relocate_apply_running"
        assert len(d.processes) == 1
    assert d.status()["applyProgress"]["state"] == "interrupted"


def test_mover_without_a_log_is_starting_only_for_a_grace_period(tmp_path):
    state = {"chunks": [{"index": 1, "localLog": str(tmp_path / "missing.jsonl")}],
             "inFlight": {"chunk": 1, "since": apply_worker.now_iso()}}
    assert apply_worker.native_mover_active(state)
    assert not apply_worker.native_mover_active({**state, "inFlight": {**state["inFlight"], "callReturned": True}})
    assert not apply_worker.native_mover_active({**state, "inFlight": {"chunk": 1, "since": "2026-01-01T00:00:00+09:00"}})


def test_worker_that_cannot_start_leaves_the_run_retryable(detached):
    d = detached(2, wait=30)
    d.release()
    d.script.write_text("raise SystemExit(7)", encoding="utf-8")
    failed = d.resume("apply_relocate_move_plan")
    assert not failed["ok"] and failed["phase"] == "applying" and failed["outcome"] == "relocate_apply_worker_failed"
    details = next(x for x in failed["diagnostics"] if x["code"] == "relocate_apply_worker_failed")["details"]
    assert details["exitCode"] == 7

    d.command = lambda *a: ["/nonexistent/python"]
    failed = d.resume("continue_relocate_apply")
    assert not failed["ok"] and failed["outcome"] == "relocate_apply_worker_start_failed"
    assert next_params(failed)["resumeAction"] == "continue_relocate_apply"

    del d.command
    d.script.write_text(WORKER, encoding="utf-8")
    assert d.resume("continue_relocate_apply")["outcome"] == "relocate_apply_complete"
    assert len(d.lines("moved")) == 2


def test_worker_refuses_a_descriptor_that_is_not_its_lock(tmp_path):
    env = Env(tmp_path, 1)
    os.close(apply_worker.acquire_lock(env.store.run_dir(env.run_id)))
    with open(tmp_path / "other", "w") as other, pytest.raises(RuntimeError, match="not the worker lock"):
        env.service().run_apply_worker(env.cfg, "continue_relocate_apply", other.fileno())
    assert not env.moved_calls


def test_public_cli_runs_the_real_worker_command(tmp_path, monkeypatch):
    # Everything is moved and recorded; only finalizing is left, which needs no Windows.
    env = Env(tmp_path, 2)
    with monkeypatch.context() as patched:
        patched.setattr(RelocateWorkflowService, "_finalize_apply", lambda *a: (_ for _ in ()).throw(Killed()))
        with pytest.raises(Killed):
            env.service().resume(env.cfg, action="apply_relocate_move_plan")
    done = subprocess.run(
        [sys.executable, str(PY_ROOT / "workflow_cli.py"), "resume", "--windows-ops-root", str(env.ops),
         "--run-id", env.run_id, "--action", "continue_relocate_apply"],
        capture_output=True, text=True, timeout=60)
    payload = json.loads(done.stdout)
    assert done.returncode == 0, (payload, done.stderr)
    assert payload["phase"] == "complete" and payload["outcome"] == "relocate_apply_complete"
    record = apply_worker.read_record(env.store.run_dir(env.run_id))
    assert record["ok"] and record["pid"] != os.getpid()
