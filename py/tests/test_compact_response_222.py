"""Issue #222: start/resume answer with what changed; the run keeps everything."""
import argparse
import json
from pathlib import Path

import pytest

import workflow_cli
from tests.test_relocate_chunked_apply import Env
from tests.test_relocate_subset import setup
from video_pipeline.workflows import WorkflowStore
from video_pipeline.workflows.compact_response import compact_response
from video_pipeline.workflows.store import sha256_file

LIMIT = 5 * 1024


def tool_text(payload):
    """What the agent receives: the TypeScript side repeats nextActions and indents by two."""
    calls = [{"tool": a["tool"], "reason": a["action"], "params": a["params"],
              "requiresHumanReview": a["requiresHumanInput"]} for a in payload["nextActions"]]
    return json.dumps({**payload, "followUpToolCalls": calls, "hasFollowUpToolCalls": bool(calls),
                       "nextStep": "x" * 450}, ensure_ascii=False, indent=2).encode()


def resume_args(ops, run_id, action, **extra):
    argv = ["resume", "--windows-ops-root", str(ops), "--run-id", run_id, "--action", action]
    for key, value in extra.items():
        argv += ["--" + key.replace("_", "-"), str(value)]
    return workflow_cli.build_parser().parse_args(argv)


def inspect(ops, run_id, artifact_id):
    out = workflow_cli._cmd_inspect_artifact(argparse.Namespace(
        windows_ops_root=str(ops), run_id=run_id, artifact_id=artifact_id,
        include_content_preview=False, preview_bytes=1))
    assert out["ok"], out
    return out["artifact"]


def test_subset_of_500_rows_is_small_and_fully_inspectable(tmp_path):
    _, store, cfg, _ = setup(tmp_path)
    run = store.read_run("subset")
    parent = run.artifacts["relocate_plan"]
    ids = [f"0123456789abcdef0123456789abcdef-{i:04d}" for i in range(500)]
    path = Path(parent.path)
    path.write_text("".join(json.dumps(dict(
        path_id=p, src=rf"B:\Library\{p}.mp4", dst=rf"E:\Docs\{p}.mp4", status="planned")) + "\n" for p in ids))
    parent.sha256 = sha256_file(path)
    parent.metadata["summary"]["plannedMoves"] = 500
    store.write_run(run)
    payload = workflow_cli._cmd_resume(resume_args(
        cfg.windows_ops_root, "subset", "prepare_relocate_subset", artifact_id="relocate_plan",
        run_revision=store.read_run("subset").revision, selected_path_ids_json=json.dumps(ids[:55])))
    assert payload["ok"], payload
    assert len(tool_text(payload)) <= LIMIT
    child_id = payload["nextActions"][0]["params"]["artifactId"]
    assert [a["id"] for a in payload["artifacts"]] == [child_id]
    selection = inspect(cfg.windows_ops_root, "subset", child_id)["metadata"]["subsetSelection"]
    assert selection["selectedPathIds"] == ids[:55]
    assert selection["heldPathIds"] == ids[55:]


def test_apply_of_500_rows_is_small_and_fully_inspectable(tmp_path, monkeypatch):
    env = Env(tmp_path, rows=500, chunk_rows=100)
    monkeypatch.setattr(workflow_cli, "RelocateWorkflowService", lambda **_: env.service())
    payload = workflow_cli._cmd_resume(resume_args(env.ops, env.run_id, "apply_relocate_move_plan"))
    assert payload["ok"] and payload["phase"] == "complete", payload
    assert len(env.moved_calls) == 500
    assert len(tool_text(payload)) <= LIMIT
    run = env.store.read_run(env.run_id)
    assert [a["id"] for a in payload["artifacts"]] == [a for a in run.artifact_ids if a != "relocate_plan"]
    assert payload["totals"]["artifacts"] == len(run.artifact_ids)
    for artifact_id in run.artifact_ids:
        assert inspect(env.ops, env.run_id, artifact_id) == run.artifacts[artifact_id].to_dict()


def artifact(aid, **metadata):
    return {"id": aid, "type": "t", "path": "/p", "status": "available", "metadata": metadata}


def result(**changes):
    return {"ok": True, "runId": "r", "artifacts": [], "gates": [], "nextActions": [], "diagnostics": [], **changes}


def test_only_changes_are_listed_and_a_shared_summary_is_stated_once():
    summary = {"plannedMoves": 0, "rows": ["a"] * 9}
    old, changed = artifact("old"), artifact("changed")
    new = {**changed, "status": "superseded"}
    items = [old, new, artifact("x", summary=summary), artifact("y", summary=summary)]
    out = compact_response(result(artifacts=items), {"artifacts": {"old": old, "changed": changed}}, {})
    assert [a["id"] for a in out["artifacts"]] == ["changed", "x", "y"]
    assert out["artifacts"][1]["summary"] == {"plannedMoves": 0, "rowsCount": 9}
    assert out["artifacts"][2]["summarySameAs"] == "x"


def test_open_gates_stay_listed_and_untouched_closed_gates_do_not():
    gates = [{"id": "open", "status": "open", "resolution": {}}, {"id": "done", "status": "approved", "resolution": {}}]
    before = {"reviewGates": {g["id"]: g for g in gates}}
    out = compact_response(result(gates=gates), before, before)
    assert [g["id"] for g in out["gates"]] == ["open"]


@pytest.mark.parametrize("recorded", [True, False])
def test_unrecorded_diagnostics_are_never_shortened(recorded):
    item = {"code": "c", "severity": "error", "message": "m" * 900, "details": {"pathIds": ["p"] * 500}}
    after = {"diagnostics": [item] if recorded else []}
    shown = compact_response(result(ok=False, diagnostics=[item]), {}, after)["diagnostics"][0]
    if recorded:
        assert shown["details"] == {"pathIdsCount": 500} and len(shown["message"]) < 900
    else:
        assert shown == item


def test_repeated_diagnostic_is_reported_again():
    item = {"code": "c", "severity": "error", "message": "m", "details": {}}
    out = compact_response(result(diagnostics=[item, item]), {"diagnostics": [item]}, {"diagnostics": [item, item]})
    assert out["diagnostics"] == [item]


def test_start_response_lists_every_new_artifact(tmp_path, monkeypatch):
    from tests.test_relocate_workflow import RelocateWorkflowHarness
    h = RelocateWorkflowHarness(tmp_path, run_id="fresh")
    monkeypatch.setattr(workflow_cli, "_start", lambda _: h.dry_run().to_dict())
    payload = workflow_cli._cmd_start(argparse.Namespace(windows_ops_root=h.cfg.windows_ops_root))
    run = WorkflowStore(Path(h.cfg.windows_ops_root)).read_run("fresh")
    assert [a["id"] for a in payload["artifacts"]] == run.artifact_ids
    assert len(tool_text(payload)) <= LIMIT
