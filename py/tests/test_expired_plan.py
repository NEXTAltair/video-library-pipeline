"""Expired sourceRoot plans (#225): status stops offering apply once every source is gone."""
import argparse
import json
from pathlib import Path

import pytest

from video_pipeline.workflows import SourceRootApplyConfig, SourceRootWorkflowService, WorkflowFlow, WorkflowPhase, WorkflowStore
from video_pipeline.workflows import expired_plan
from workflow_cli import _cmd_resume, _cmd_status

ROOT = "B:\\Unwatched"


def video(n):
    return rf"B:\Unwatched\show{n}.mp4", rf"E:\Library\show{n}.mp4"


def make_run(tmp_path, run_id="run_old", *, rows=2, flat=False, source_root=ROOT):
    ops = tmp_path / "ops"
    store = WorkflowStore(ops)
    store.init_run(WorkflowFlow.SOURCE_ROOT, run_id=run_id,
                   config_snapshot={"sourceRoot": source_root, "autoApply": True, "db": str(ops / "db.sqlite")})
    plan = ops / "runs" / run_id / "plan" / "move_plan_from_inventory.jsonl"
    lines = [{"_meta": {}}]
    for n in range(rows):
        src, dst = video(n)
        lines.append({"op": "move", "src": src, "dst": dst} if flat else
                     {"members": [{"kind": "video", "src": src, "dst": dst}, {"kind": "vtt", "src": src[:-3] + "vtt", "dst": dst[:-3] + "vtt"}]})
    plan.write_text("\n".join(map(json.dumps, lines)) + "\n", encoding="utf-8")
    store.register_artifact(run_id, artifact_type="source_root_move_plan", path=plan, producer="test",
                            artifact_id="source_root_move_plan", metadata={"summary": {"planned": rows}})
    store.transition_run(run_id, WorkflowPhase.PLAN_READY)
    return store


def reader_for(present=(), *, directories=("B:\\", ROOT), calls=None):
    def read(paths):
        if calls is not None:
            calls.append(paths)
        return {p: {"kind": "directory" if p in directories else "file" if p in present else "missing"} for p in paths}
    return read


@pytest.fixture
def windows(monkeypatch):
    def install(reader):
        monkeypatch.setattr(expired_plan, "windows_entry_reader", lambda: reader)
    return install


def status(tmp_path, run_id=""):
    return _cmd_status(argparse.Namespace(windows_ops_root=str(tmp_path / "ops"), run_id=run_id, limit=10,
                                          include_artifacts=False, hints_path=str(tmp_path / "none.yaml")))


def resume(tmp_path, store, reader, run_id="run_old"):
    return SourceRootWorkflowService(py_root=tmp_path, entry_reader=reader).resume(
        SourceRootApplyConfig(windows_ops_root=str(tmp_path / "ops"), run_id=run_id),
        action=expired_plan.RESUME_ACTION).to_dict()


@pytest.mark.parametrize("flat", [False, True])
def test_status_reports_expiry_and_offers_closing_instead_of_apply(tmp_path, windows, flat):
    make_run(tmp_path, flat=flat)
    windows(reader_for(present=[video(0)[1]]))

    run = status(tmp_path, "run_old")["run"]

    assert run["planExpired"] == {"reason": "all_sources_missing", "artifactId": "source_root_move_plan",
                                  "planned": 2, "atDestination": 1, "notAtDestination": 1}
    assert [(a["params"]["resumeAction"], a["requiresHumanInput"]) for a in run["nextActions"]] == [
        ("complete_expired_source_root_plan", False)]


def broken(_paths):
    raise RuntimeError("pwsh unavailable")


@pytest.mark.parametrize("reader", [
    reader_for(present=[video(1)[0]]),
    reader_for(directories=()),
    reader_for(directories=("B:\\",)),
    lambda paths: {p: {"kind": "directory" if p in ("B:\\", ROOT) else "unknown"} for p in paths},
    broken,
], ids=["one-source-left", "drive-unavailable", "source-root-unavailable", "unreadable", "probe-fails"])
def test_apply_stays_offered_without_proof_of_expiry(tmp_path, windows, reader):
    store = make_run(tmp_path)
    windows(reader)

    run = status(tmp_path, "run_old")["run"]
    assert "planExpired" not in run
    assert run["nextActions"][0]["params"]["resumeAction"] == "apply_source_root_move_plan"

    before = store.manifest_path("run_old").read_bytes()
    rejected = resume(tmp_path, store, reader)
    assert rejected["ok"] is False and rejected["phase"] == "plan_ready"
    assert rejected["diagnostics"][-1]["code"] == "source_root_plan_not_expired"
    assert store.manifest_path("run_old").read_bytes() == before


@pytest.mark.parametrize("directories, expired", [(("B:\\", ROOT), True), (("B:\\",), False)])
def test_wsl_style_source_root_is_checked_too(tmp_path, windows, directories, expired):
    make_run(tmp_path, source_root="/mnt/b/Unwatched")
    windows(reader_for(directories=directories))
    assert ("planExpired" in status(tmp_path, "run_old")["run"]) is expired


def test_unknown_source_root_is_never_expired(tmp_path, windows):
    make_run(tmp_path, source_root="")
    windows(reader_for())
    assert "planExpired" not in status(tmp_path, "run_old")["run"]


def test_run_list_probes_once_and_judges_each_run(tmp_path, windows):
    make_run(tmp_path, "run_a", rows=1)
    make_run(tmp_path, "run_b", rows=2)
    calls = []
    windows(reader_for(present=[video(1)[0]], calls=calls))

    runs = {r["runId"]: r for r in status(tmp_path)["runs"]}

    assert "planExpired" in runs["run_a"] and "planExpired" not in runs["run_b"]
    assert len(calls) == 1


def test_large_plan_is_probed_in_bounded_batches(tmp_path, windows):
    make_run(tmp_path, rows=300)
    calls = []
    windows(reader_for(calls=calls))
    assert status(tmp_path, "run_old")["run"]["planExpired"]["planned"] == 300
    assert max(map(len, calls)) <= expired_plan.BATCH_SIZE


def test_closing_expired_plan_completes_run_and_keeps_the_reason(tmp_path):
    store = make_run(tmp_path)
    result = resume(tmp_path, store, reader_for(present=[video(0)[1], video(1)[1]]))

    assert result["ok"] is True and result["outcome"] == "source_root_plan_expired" and result["nextActions"] == []
    run = store.read_run("run_old")
    assert (run.phase, run.status) == ("complete", "complete")
    assert run.diagnostics[-1].code == "source_root_plan_expired"
    assert run.diagnostics[-1].details["atDestination"] == 2


def test_resume_without_action_points_to_closing(tmp_path, windows):
    make_run(tmp_path)
    windows(reader_for())
    payload = _cmd_resume(argparse.Namespace(windows_ops_root=str(tmp_path / "ops"), run_id="run_old", action="", artifact_id=""))
    assert payload["nextActions"][0]["params"]["resumeAction"] == "complete_expired_source_root_plan"
