import json
import sqlite3

import pytest
from pathlib import Path
from video_pipeline.workflows.relocate import metadata_reextract_action
from video_pipeline.workflows.store import sha256_file

from video_pipeline.workflows import (
    RelocateApplyConfig,
    RelocateDryRunConfig,
    RelocateWorkflowService,
    ReviewGateStatus,
    WorkflowFlow,
    WorkflowPhase,
    WorkflowStore,
)


def make_config(tmp_path: Path, *, run_id: str = "run_relocate", scenario: str = "plan_ready") -> RelocateDryRunConfig:
    ops_root = tmp_path / "ops"
    (ops_root / "scripts").mkdir(parents=True)
    db_path = ops_root / "db" / "mediaops.sqlite"
    db_path.parent.mkdir(parents=True)
    db_path.write_text("db", encoding="utf-8")
    return RelocateDryRunConfig(
        windows_ops_root=str(ops_root),
        dest_root=r"B:\VideoLibrary",
        db=str(db_path),
        roots=[r"B:\VideoLibrary"],
        extensions=[".mp4"],
        run_id=run_id,
        limit=20,
        queue_missing_metadata=True,
        write_metadata_queue_on_dry_run=True,
    )


class RelocateWorkflowHarness:
    def __init__(self, tmp_path: Path, *, run_id: str, scenario: str = "plan_ready") -> None:
        self.tmp_path = tmp_path
        self.cfg = make_config(tmp_path, run_id=run_id, scenario=scenario)
        self.scenario = scenario
        self.calls: list[tuple[str, list[str]]] = []

    def python_runner(self, script: Path, args: list[str], _cwd: str | None = None) -> str:
        self.calls.append((script.name, list(args)))
        if script.name == "run_metadata_batches_promptv1.py":
            outdir = Path(args[args.index("--outdir") + 1])
            outdir.mkdir(parents=True, exist_ok=True)
            output_path = outdir / "llm_filename_extract_output_batch_0001.jsonl"
            output_path.write_text(
                json.dumps(
                    {
                        "path_id": "p1",
                        "path": r"B:\VideoLibrary\Unknown\show.mp4",
                        "program_title": "Show",
                        "air_date": "2026-01-01",
                        "needs_review": False,
                    },
                    ensure_ascii=False,
                )
                + "\n",
                encoding="utf-8",
            )
            if "--ignore-human-reviewed" in args:
                original = json.loads(output_path.read_text())
                queue = Path(args[args.index("--queue") + 1])
                row = next(json.loads(line) for line in queue.read_text().splitlines() if line.strip())
                output_path.write_text(json.dumps({**original, "path_id": row["path_id"], "path": row["path"]}) + "\n")
            return json.dumps(
                {
                    "ok": True,
                    "outputJsonlPaths": [str(output_path)],
                    "latestOutputJsonlPath": str(output_path),
                },
                ensure_ascii=False,
            )
        if script.name == "export_program_yaml.py":
            output_path = Path(args[args.index("--output") + 1])
            output_path.parent.mkdir(parents=True, exist_ok=True)
            output_path.write_text(
                "programs:\n  - canonical_title: Show\n    aliases:\n      - Show\n",
                encoding="utf-8",
            )
            return json.dumps(
                {
                    "ok": True,
                    "outputPath": str(output_path),
                    "reviewSummary": {"rows": 1},
                    "reviewCandidates": [],
                },
                ensure_ascii=False,
            )
        if script.name == "relocate_existing_files.py":
            ops_root = Path(args[args.index("--windows-ops-root") + 1])
            move_dir = ops_root / "move"
            llm_dir = ops_root / "llm"
            move_dir.mkdir(parents=True, exist_ok=True)
            llm_dir.mkdir(parents=True, exist_ok=True)
            plan_path = move_dir / f"{self.scenario}_relocate_plan.jsonl"
            queue_path = llm_dir / f"{self.scenario}_relocate_queue.jsonl"

            summary = {
                "ok": True,
                "tool": "video_pipeline_relocate_existing_files",
                "apply": False,
                "planPath": str(plan_path),
                "metadataQueuePath": None,
                "plannedMoves": 0,
                "alreadyCorrect": 0,
                "metadataMissingSkipped": 0,
                "metadataQueuePlannedCount": 0,
                "suspiciousProgramTitleSkipped": 0,
                "needsReviewSkipped": 0,
                "unreviewedMetadataSkipped": 0,
                "unregisteredSkipped": 0,
                "outcomeType": "no_action_needed",
                "errors": [],
            }
            rows = [{"_meta": {"kind": "relocate_plan"}}]
            if self.scenario == "plan_ready":
                summary["plannedMoves"] = 1
                summary["outcomeType"] = "plan_ready_for_apply"
                rows.append(
                    {
                        "path_id": "p1",
                        "src": r"B:\VideoLibrary\Old\show.mp4",
                        "dst": r"B:\VideoLibrary\Show\show.mp4",
                        "status": "planned",
                        "reason": "recompute_destination",
                    }
                )
            elif self.scenario == "metadata_gap":
                summary["metadataQueuePath"] = str(queue_path)
                summary["metadataMissingSkipped"] = 1
                summary["metadataQueuePlannedCount"] = 1
                summary["requiresMetadataPreparation"] = True
                summary["outcomeType"] = "metadata_preparation_required"
                rows.append({"path_id": "p1", "src": r"B:\VideoLibrary\Unknown\show.mp4", "status": "skipped", "reason": "missing_metadata"})
                queue_path.write_text(
                    json.dumps({"_meta": {"kind": "relocate_metadata_queue"}}, ensure_ascii=False)
                    + "\n"
                    + json.dumps({"path_id": "p1", "path": r"B:\VideoLibrary\Unknown\show.mp4"}, ensure_ascii=False)
                    + "\n",
                    encoding="utf-8",
                )
            elif self.scenario == "suspicious":
                summary["suspiciousProgramTitleSkipped"] = 1
                summary["outcomeType"] = "metadata_preparation_required"
                rows.append(
                    {
                        "path_id": "p1",
                        "src": r"B:\VideoLibrary\Show\show.mp4",
                        "status": "skipped",
                        "reason": "suspicious_program_title",
                        "program_title": "Show▽Episode",
                    }
                )
            elif self.scenario == "already_correct":
                summary["alreadyCorrect"] = 1
                summary["outcomeType"] = "already_correct_or_no_action_needed"
                rows.append(
                    {
                        "path_id": "p1",
                        "src": r"B:\VideoLibrary\Show\show.mp4",
                        "dst": r"B:\VideoLibrary\Show\show.mp4",
                        "status": "skipped",
                        "reason": "already_correct",
                    }
                )
            elif self.scenario == "unregistered":
                summary["alreadyCorrect"] = 1
                summary["unregisteredSkipped"] = 1
                summary["outcomeType"] = "already_correct_or_no_action_needed"

            plan_path.write_text(
                "\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n",
                encoding="utf-8",
            )
            return json.dumps(summary, ensure_ascii=False)
        return json.dumps({"ok": True}, ensure_ascii=False)

    def dry_run(self):
        service = RelocateWorkflowService(python_runner=self.python_runner, py_root=self.tmp_path)
        return service.dry_run(self.cfg)

    def service(self) -> RelocateWorkflowService:
        return RelocateWorkflowService(python_runner=self.python_runner, py_root=self.tmp_path)

    def manifest(self) -> dict:
        manifest_path = Path(self.cfg.windows_ops_root) / "runs" / self.cfg.run_id / "run.json"
        return json.loads(manifest_path.read_text(encoding="utf-8"))


def assert_json_shape(payload: dict) -> None:
    json.dumps(payload, ensure_ascii=False)
    assert {"ok", "runId", "flow", "phase", "outcome", "artifacts", "gates", "nextActions", "diagnostics"} <= set(payload)
    for artifact in payload["artifacts"]:
        assert {"id", "type", "path", "sha256", "createdAt", "producer", "status", "inputArtifactIds", "metadata"} <= set(artifact)


def test_relocate_default_scope_and_work_filter_survive_recheck(tmp_path):
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_work_scope")
    harness.cfg.roots = None
    harness.cfg.source_root = r"B:\Unwatched"
    harness.cfg.ts_root = r"J:\TVFile"
    harness.cfg.program_titles = ["Show"]
    routes = tmp_path / "routes.yaml"
    routes.write_text('default_dest: "B:\\\\VideoLibrary"\nroutes:\n  - genre: anime\n    dest_root: "D:\\\\Anime"\n')
    harness.cfg.drive_routes = str(routes)
    result = harness.dry_run()
    assert result.ok
    snapshot = harness.manifest()["configSnapshot"]
    assert snapshot["roots"] == [r"B:\Unwatched", r"B:\VideoLibrary", r"D:\Anime"]
    assert snapshot["programTitles"] == ["Show"]
    restored = harness.service()._config_from_run(WorkflowStore(Path(harness.cfg.windows_ops_root)).read_run("run_work_scope"))
    assert restored.roots == snapshot["roots"]
    assert restored.program_titles == ["Show"]
    args = harness.calls[0][1]
    assert json.loads(args[args.index("--program-titles-json") + 1]) == ["Show"]


def test_relocate_explicit_roots_are_not_expanded(tmp_path):
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_explicit_scope")
    harness.cfg.source_root = r"E:\DoNotScan"
    harness.cfg.ts_root = r"J:\DoNotScan"
    assert harness.dry_run().ok
    assert harness.manifest()["configSnapshot"]["roots"] == [r"B:\VideoLibrary"]


def test_relocate_inventory_is_a_checksum_tracked_run_artifact(tmp_path):
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_inventory_artifact")

    def runner(script, args, cwd):
        summary = json.loads(harness.python_runner(script, args, cwd))
        inventory = tmp_path / "inventory.json"
        inventory.write_text('{"selectedFiles": 1, "works": []}\n')
        summary["routingInventoryPath"] = str(inventory)
        return json.dumps(summary)

    result = RelocateWorkflowService(python_runner=runner, py_root=tmp_path).dry_run(harness.cfg)
    store = WorkflowStore(Path(harness.cfg.windows_ops_root))
    artifact = store.read_run("run_inventory_artifact").artifacts["relocate_routing_inventory"]
    assert result.ok and artifact.sha256
    assert json.loads(Path(artifact.path).read_text())["selectedFiles"] == 1
    assert artifact.input_artifact_ids == ["relocate_diagnostics"]


def test_relocate_dry_run_plan_ready_registers_plan_and_next_action(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_relocate_plan", scenario="plan_ready")

    payload = harness.dry_run().to_dict()

    assert_json_shape(payload)
    assert payload["ok"] is True
    assert payload["flow"] == "relocate"
    assert payload["phase"] == "plan_ready"
    assert payload["outcome"] == "relocate_plan_ready"
    assert [artifact["id"] for artifact in payload["artifacts"]] == ["relocate_diagnostics", "relocate_plan"]
    assert payload["nextActions"] == [
        {
            "action": "review_plan",
            "label": "Review relocate move plan",
            "tool": "video_pipeline_resume",
            "params": {
                "runId": "run_relocate_plan",
                "artifactId": "relocate_plan",
                "resumeAction": "apply_relocate_move_plan",
            },
            "requiresHumanInput": True,
        },
        {
            "action": "review_planned_metadata",
            "label": "Re-review metadata of planned candidates before moving",
            "tool": "video_pipeline_resume",
            "params": {"runId": "run_relocate_plan", "artifactId": "relocate_plan",
                       "resumeAction": "prepare_planned_metadata"},
            "requiresHumanInput": True,
        }
    ]

    manifest = harness.manifest()
    assert manifest["artifacts"]["relocate_plan"]["inputArtifactIds"] == ["relocate_diagnostics"]


def test_relocate_dry_run_metadata_gap_registers_queue_without_already_correct(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_relocate_gap", scenario="metadata_gap")

    payload = harness.dry_run().to_dict()

    assert payload["ok"] is False
    assert payload["phase"] == "review_required"
    assert payload["outcome"] == "relocate_metadata_preparation_required"
    assert [artifact["id"] for artifact in payload["artifacts"]] == [
        "relocate_diagnostics",
        "relocate_plan",
        "relocate_metadata_queue",
    ]
    assert payload["outcome"] != "relocate_already_correct"
    assert payload["diagnostics"][-1]["code"] == "relocate_metadata_preparation_required"
    assert payload["nextActions"][0]["action"] == "prepare_relocate_metadata"


def test_relocate_partial_plan_preserves_metadata_prepare_action(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_partial_metadata", scenario="metadata_gap")
    original_runner = harness.python_runner

    def mixed_runner(script, args, cwd=None):
        payload = json.loads(original_runner(script, args, cwd))
        if script.name == "relocate_existing_files.py":
            payload["plannedMoves"] = 9
            payload["metadataQueuePlannedCount"] = 2185
            payload["canProceedToRelocateApply"] = False
            with Path(payload["planPath"]).open("a", encoding="utf-8") as plan:
                plan.write(json.dumps({"path_id": "valid", "src": "old.mp4", "dst": "new.mp4", "status": "planned"}) + "\n")
        return json.dumps(payload)

    harness.python_runner = mixed_runner
    payload = harness.dry_run().to_dict()
    assert payload["phase"] == "review_required"
    action = payload["nextActions"][0]
    assert action["action"] == "prepare_relocate_metadata"
    assert action["tool"] == "video_pipeline_resume"
    assert action["params"]["artifactIds"] == ["relocate_metadata_queue"]
    cfg = RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id)
    rejected = harness.service().resume(cfg, action="apply_relocate_move_plan").to_dict()
    assert rejected["ok"] is False
    assert not any(name == "apply_move_plan.ps1" for name, _ in harness.calls)
    reviewed = harness.service().resume(cfg, action=action["params"]["resumeAction"]).to_dict()
    assert reviewed["outcome"] == "relocate_metadata_review_required"
    assert reviewed["nextActions"][0]["action"] == "review_metadata"


@pytest.mark.parametrize(
    ("counter", "expected_action"),
    [
        ("metadataMissingSkipped", "prepare_relocate_metadata"),
        ("unreviewedMetadataSkipped", "prepare_relocate_metadata"),
        ("suspiciousProgramTitleSkipped", "review_relocate_metadata"),
        ("needsReviewSkipped", "review_relocate_metadata"),
    ],
)
def test_relocate_partial_plan_does_not_approve_metadata_gate(tmp_path, counter, expected_action) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_partial_blocker", scenario="plan_ready")
    original_runner = harness.python_runner

    def blocked_runner(script, args, cwd=None):
        payload = json.loads(original_runner(script, args, cwd))
        if script.name == "relocate_existing_files.py":
            payload[counter] = 1
        return json.dumps(payload)

    harness.python_runner = blocked_runner
    payload = harness.dry_run().to_dict()
    assert payload["phase"] == "review_required"
    assert payload["nextActions"][0]["action"] == expected_action
    if counter != "metadataMissingSkipped":
        assert payload["gates"][0]["status"] == "open"


def test_relocate_dry_run_suspicious_title_creates_review_gate(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_relocate_suspicious", scenario="suspicious")

    payload = harness.dry_run().to_dict()

    assert payload["ok"] is False
    assert payload["phase"] == "review_required"
    assert payload["outcome"] == "relocate_review_required"
    assert payload["diagnostics"][-1]["code"] == "relocate_suspicious_program_titles"
    assert payload["gates"][0]["id"] == "relocate_metadata_review"
    assert payload["gates"][0]["artifactIds"] == ["relocate_diagnostics"]


def test_relocate_metadata_prepare_creates_review_yaml_gate(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_relocate_resume_gap", scenario="metadata_gap")
    harness.dry_run()
    store = WorkflowStore(Path(harness.cfg.windows_ops_root))
    store.create_review_gate(
        harness.cfg.run_id,
        gate_type="relocate_metadata_review",
        artifact_ids=["relocate_metadata_queue"],
        gate_id="relocate_metadata_review",
    )
    result = harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="prepare_relocate_metadata",
    )

    payload = result.to_dict()
    assert payload["ok"] is False
    assert payload["phase"] == "review_required"
    assert payload["outcome"] == "relocate_metadata_review_required"
    assert payload["nextActions"][0]["action"] == "review_metadata"
    assert payload["nextActions"][0]["params"] == {
        "runId": "run_relocate_resume_gap",
        "gateId": "metadata_review",
        "artifactIds": ["metadata_review_yaml"],
        "reviewYamlPaths": [
            str(
                Path(harness.cfg.windows_ops_root)
                / "runs"
                / harness.cfg.run_id
                / "review"
                / "metadata_review_yaml.yaml"
            )
        ],
        "resumeAction": "apply_reviewed_metadata",
    }
    manifest = harness.manifest()
    assert manifest["phase"] == "review_required"
    assert manifest["artifacts"]["metadata_extract_output"]["inputArtifactIds"] == ["relocate_metadata_queue"]
    assert manifest["artifacts"]["metadata_review_yaml"]["inputArtifactIds"] == ["metadata_extract_output"]
    assert manifest["reviewGates"]["relocate_metadata_review"]["status"] == "approved"
    assert manifest["reviewGates"]["relocate_metadata_review"]["resolution"] == {
        "action": "prepare_relocate_metadata"
    }
    assert manifest["reviewGates"]["metadata_review"]["status"] == "open"
    extraction_args = next(args for script, args in harness.calls if script == "run_metadata_batches_promptv1.py")
    assert "--output-only" in extraction_args


def prepared_metadata_harness(tmp_path):
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_reextract", scenario="metadata_gap")
    harness.dry_run()
    harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="prepare_relocate_metadata",
    )
    return harness, WorkflowStore(Path(harness.cfg.windows_ops_root))


def test_relocate_reextract_offers_non_applying_repair_and_supersedes_old_gate(tmp_path):
    from workflow_cli import _next_actions_for_run

    harness, store = prepared_metadata_harness(tmp_path)
    run = store.read_run(harness.cfg.run_id)
    artifact = run.artifacts["metadata_extract_output"]
    old_path = Path(artifact.path)
    old_path.write_text(json.dumps({
        "path_id": "p1", "path": r"N:\Show2024-03-10-09：30.mp4",
        "program_title": "Show", "air_date": "2024-03-31", "needs_review": False,
    }) + "\n", encoding="utf-8")
    artifact.sha256 = sha256_file(old_path)
    store.write_run(run)
    before = old_path.read_bytes()
    old_yaml = Path(run.artifacts["metadata_review_yaml"].path).read_bytes()
    db_before = Path(harness.cfg.db).read_bytes()
    action = metadata_reextract_action(run, run.review_gates["metadata_review"])
    assert action.requires_human_input is False
    assert action.params["resumeAction"] == "reextract_relocate_metadata"
    assert _next_actions_for_run(run)[0].to_dict() == action.to_dict()

    result = harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="reextract_relocate_metadata",
    ).to_dict()

    manifest = harness.manifest()
    assert result["phase"] == "review_required"
    assert manifest["reviewGates"]["metadata_review"]["status"] == "superseded"
    assert manifest["reviewGates"]["metadata_review_0002"]["status"] == "open"
    assert manifest["artifacts"]["metadata_extract_output"]["status"] == "superseded"
    assert manifest["artifacts"]["metadata_review_yaml"]["status"] == "superseded"
    assert result["nextActions"][0]["params"]["gateId"] == "metadata_review_0002"
    assert old_path.read_bytes() == before
    assert Path(run.artifacts["metadata_review_yaml"].path).read_bytes() == old_yaml
    assert Path(harness.cfg.db).read_bytes() == db_before
    assert len([script for script, _ in harness.calls if script == "run_metadata_batches_promptv1.py"]) == 2


def test_relocate_reextract_rejects_changed_queue_and_preserves_review(tmp_path):
    harness, store = prepared_metadata_harness(tmp_path)
    run = store.read_run(harness.cfg.run_id)
    Path(run.artifacts["relocate_metadata_queue"].path).write_text("{}\n")
    call_count = len(harness.calls)
    result = harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="reextract_relocate_metadata",
    ).to_dict()
    assert result["outcome"] == "relocate_metadata_reextract_failed"
    assert "checksum mismatch" in result["diagnostics"][-1]["message"]
    assert harness.manifest()["reviewGates"]["metadata_review"]["status"] == "open"
    assert len(harness.calls) == call_count


def test_relocate_failed_reextract_does_not_supersede_or_approve_review(tmp_path):
    harness, store = prepared_metadata_harness(tmp_path)
    def fail_extract(script, args, cwd):
        if script.name == "run_metadata_batches_promptv1.py":
            return json.dumps({"ok": False, "error": "extraction failure"})
        return harness.python_runner(script, args, cwd)
    service = RelocateWorkflowService(python_runner=fail_extract, py_root=tmp_path)
    result = service.resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="reextract_relocate_metadata",
    ).to_dict()
    assert result["outcome"] == "relocate_metadata_reextract_failed"
    assert store.read_run(harness.cfg.run_id).review_gates["metadata_review"].status == "open"
    assert "metadata_review_0002" not in harness.manifest()["reviewGates"]


def test_relocate_reviewed_metadata_rechecks_run_and_reaches_plan_ready(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr("video_pipeline.workflows.relocate.apply_reviewed_metadata", lambda store, config: {"ok": True, "rows": 1})
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_relocate_reviewed", scenario="metadata_gap")
    harness.dry_run()
    store = WorkflowStore(Path(harness.cfg.windows_ops_root))
    store.create_review_gate(
        harness.cfg.run_id,
        gate_type="relocate_metadata_review",
        artifact_ids=["relocate_metadata_queue"],
        gate_id="relocate_metadata_review",
    )
    harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="prepare_relocate_metadata",
    )
    harness.scenario = "plan_ready"

    result = harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="apply_reviewed_metadata",
    )

    payload = result.to_dict()
    assert payload["ok"] is True
    assert payload["phase"] == "plan_ready"
    manifest = harness.manifest()
    assert manifest["reviewGates"]["metadata_review"]["status"] == "approved"
    assert manifest["reviewGates"]["metadata_review"]["resolution"] == {"action": "apply_reviewed_metadata", "metadataApply": {"ok": True, "rows": 1}}


def test_relocate_review_resume_action_approves_gate_and_reaches_plan_ready(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_relocate_resume_review", scenario="suspicious")
    harness.dry_run()
    harness.scenario = "plan_ready"

    result = harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="review_relocate_metadata",
    )

    payload = result.to_dict()
    assert payload["ok"] is True
    assert payload["phase"] == "plan_ready"
    assert payload["outcome"] == "relocate_plan_ready"
    assert payload["nextActions"][0]["action"] == "review_plan"
    manifest = harness.manifest()
    assert manifest["phase"] == "plan_ready"
    assert manifest["reviewGates"]["relocate_metadata_review"]["status"] == "approved"
    assert manifest["reviewGates"]["relocate_metadata_review"]["resolution"] == {"action": "review_relocate_metadata"}


def test_relocate_prepare_without_queue_is_rejected_without_rerun(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_relocate_recheck_still_blocked", scenario="suspicious")
    harness.dry_run()

    result = harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="prepare_relocate_metadata",
    )

    payload = result.to_dict()
    assert payload["ok"] is False
    assert payload["phase"] == "review_required"
    assert payload["outcome"] == "relocate_metadata_queue_missing"
    assert payload["nextActions"] == []
    manifest = harness.manifest()
    assert manifest["reviewGates"]["relocate_metadata_review"]["status"] == "open"
    assert "relocate_diagnostics_0002" not in manifest["artifacts"]


def test_relocate_review_action_without_queue_approves_gate_and_rechecks(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_relocate_recheck_complete", scenario="suspicious")
    harness.dry_run()
    harness.scenario = "already_correct"

    result = harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id),
        action="review_relocate_metadata",
    )

    payload = result.to_dict()
    assert payload["ok"] is True
    assert payload["phase"] == "complete"
    assert payload["outcome"] == "relocate_already_correct"
    manifest = harness.manifest()
    assert manifest["reviewGates"]["relocate_metadata_review"]["status"] == "approved"
    assert manifest["reviewGates"]["relocate_metadata_review"]["resolution"] == {
        "action": "review_relocate_metadata"
    }


def test_relocate_dry_run_already_correct_requires_explicit_count(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_relocate_already", scenario="already_correct")

    payload = harness.dry_run().to_dict()

    assert payload["ok"] is True
    assert payload["phase"] == "complete"
    assert payload["outcome"] == "relocate_already_correct"


def test_relocate_unregistered_files_require_registration_before_completion(tmp_path) -> None:
    harness = RelocateWorkflowHarness(
        tmp_path,
        run_id="run_relocate_unregistered",
        scenario="unregistered",
    )

    payload = harness.dry_run().to_dict()

    assert payload["ok"] is False
    assert payload["phase"] == "review_required"
    assert payload["outcome"] == "relocate_registration_required"
    assert payload["nextActions"][0]["action"] == "register_unregistered"
    assert payload["nextActions"][0]["requiresHumanInput"] is False

    harness.scenario = "metadata_gap"
    resumed = harness.service().resume(
        RelocateApplyConfig(
            windows_ops_root=harness.cfg.windows_ops_root,
            run_id=harness.cfg.run_id,
        ),
        action="register_unregistered",
    ).to_dict()

    assert resumed["outcome"] == "relocate_metadata_preparation_required"
    register_call = next(
        args
        for script, args in harness.calls
        if script == "relocate_existing_files.py" and "--register-unregistered-only" in args
    )
    assert "--apply" not in register_call


def register_relocate_plan_ready_run(
    tmp_path: Path,
    run_id: str = "run_relocate_apply",
    *,
    on_dst_exists: str = "error",
) -> tuple[RelocateApplyConfig, Path]:
    ops_root = tmp_path / "ops"
    db_path = ops_root / "db" / "mediaops.sqlite"
    db_path.parent.mkdir(parents=True)
    db_path.write_text("db", encoding="utf-8")
    (ops_root / "scripts").mkdir(parents=True)
    store = WorkflowStore(ops_root)
    store.init_run(
        WorkflowFlow.RELOCATE,
        run_id=run_id,
        config_snapshot={"windowsOpsRoot": str(ops_root), "db": str(db_path), "onDstExists": on_dst_exists},
    )
    plan_path = ops_root / "runs" / run_id / "plan" / "relocate_plan.jsonl"
    plan_path.write_text(
        "\n".join([
            json.dumps({"_meta": {"kind": "relocate_plan"}}, ensure_ascii=False),
            json.dumps(
                {
                    "path_id": "p1",
                    "src": r"B:\VideoLibrary\Old\show.mp4",
                    "dst": r"B:\VideoLibrary\Show\show.mp4",
                    "status": "planned",
                    "reason": "recompute_destination",
                },
                ensure_ascii=False,
            ),
        ])
        + "\n",
        encoding="utf-8",
    )
    store.register_artifact(
        run_id,
        artifact_type="relocate_plan",
        path=plan_path,
        producer="relocate_existing_files.py",
        artifact_id="relocate_plan",
    )
    store.transition_run(run_id, WorkflowPhase.PLAN_READY)
    return RelocateApplyConfig(windows_ops_root=str(ops_root), run_id=run_id), plan_path


def test_relocate_apply_rejects_cross_run_plan(tmp_path) -> None:
    ops_root = tmp_path / "ops"
    store = WorkflowStore(ops_root)
    store.init_run(WorkflowFlow.RELOCATE, run_id="run_a", config_snapshot={"db": str(ops_root / "db.sqlite")})
    foreign_plan = ops_root / "runs" / "run_a" / "plan" / "foreign.jsonl"
    foreign_plan.write_text("{}\n", encoding="utf-8")
    store.register_artifact("run_a", artifact_type="relocate_plan", path=foreign_plan, producer="test", artifact_id="foreign_plan")
    store.init_run(WorkflowFlow.RELOCATE, run_id="run_b", config_snapshot={"db": str(ops_root / "db.sqlite")})
    store.transition_run("run_b", WorkflowPhase.PLAN_READY)

    service = RelocateWorkflowService(py_root=tmp_path)
    result = service.apply(RelocateApplyConfig(windows_ops_root=str(ops_root), run_id="run_b", artifact_id="foreign_plan"))

    payload = result.to_dict()
    assert payload["ok"] is False
    assert payload["phase"] == "plan_ready"
    assert payload["diagnostics"][-1]["code"] == "relocate_apply_plan_not_in_run"
    assert store.read_run("run_b").phase == "plan_ready"


def test_relocate_apply_rejects_open_review_gate(tmp_path) -> None:
    cfg, _plan_path = register_relocate_plan_ready_run(tmp_path, run_id="run_relocate_gate")
    store = WorkflowStore(Path(cfg.windows_ops_root))
    store.create_review_gate(
        cfg.run_id,
        gate_type="relocate_metadata_review",
        artifact_ids=["relocate_diagnostics"],
        gate_id="relocate_metadata_review",
    )

    service = RelocateWorkflowService(py_root=tmp_path)
    result = service.apply(cfg)

    payload = result.to_dict()
    assert payload["ok"] is False
    assert payload["phase"] == "plan_ready"
    assert payload["diagnostics"][-1]["code"] == "relocate_apply_review_gate_blocked"
    assert store.read_run(cfg.run_id).phase == "plan_ready"


def test_relocate_apply_rejects_checksum_mismatch(tmp_path) -> None:
    cfg, plan_path = register_relocate_plan_ready_run(tmp_path, run_id="run_relocate_checksum")
    plan_path.write_text("{}\n", encoding="utf-8")

    service = RelocateWorkflowService(py_root=tmp_path)
    result = service.apply(cfg)

    payload = result.to_dict()
    assert payload["ok"] is False
    assert payload["phase"] == "blocked"
    assert payload["diagnostics"][-1]["code"] == "relocate_apply_plan_checksum_mismatch"


def test_relocate_apply_rejects_other_flow_without_blocking_run(tmp_path) -> None:
    ops_root = tmp_path / "ops"
    store = WorkflowStore(ops_root)
    store.init_run(WorkflowFlow.SOURCE_ROOT, run_id="run_source_root", config_snapshot={"db": str(ops_root / "db.sqlite")})
    store.transition_run("run_source_root", WorkflowPhase.PLAN_READY)

    service = RelocateWorkflowService(py_root=tmp_path)
    result = service.apply(RelocateApplyConfig(windows_ops_root=str(ops_root), run_id="run_source_root"))

    payload = result.to_dict()
    assert payload["ok"] is False
    assert payload["flow"] == "source_root"
    assert payload["phase"] == "plan_ready"
    assert payload["diagnostics"][-1]["code"] == "relocate_apply_wrong_flow"


def test_relocate_apply_registers_artifacts_after_backup_and_completes(tmp_path) -> None:
    cfg, _plan_path = register_relocate_plan_ready_run(tmp_path, run_id="run_relocate_apply_success")
    calls: list[tuple[str, list[str]]] = []

    def fake_python_runner(script: Path, args: list[str], _cwd: str | None = None) -> str:
        calls.append((script.name, list(args)))
        if script.name == "backup_mediaops_db.py" and args[args.index("--action") + 1] == "backup":
            backup_path = Path(cfg.windows_ops_root) / "db" / "mediaops.sqlite.bak_20260426_pre_relocate_apply"
            with sqlite3.connect(backup_path) as con:
                con.execute("CREATE TABLE fixture (id INTEGER)")
            return json.dumps({"ok": True, "action": "backup", "backup_path": str(backup_path), "error": ""}, ensure_ascii=False)
        if script.name == "backup_mediaops_db.py" and args[args.index("--action") + 1] == "rotate":
            return json.dumps({"ok": True, "action": "rotate", "deleted_count": 0}, ensure_ascii=False)
        if script.name == "update_db_paths_from_move_apply.py":
            return json.dumps({"updated": 1, "events": 1, "run_kind": "relocate"}, ensure_ascii=False)
        return json.dumps({"ok": True}, ensure_ascii=False)

    def fake_powershell_runner(script: str, args: list[str]) -> dict:
        assert script.endswith(r"\apply_move_plan.ps1")
        internal_plan = Path(args[args.index("-PlanJsonl") + 1])
        assert internal_plan.read_text(encoding="utf-8").count('"status"') == 0
        out_path = Path(args[args.index("-OutJsonl") + 1])
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            "\n".join([
                json.dumps({"_meta": {"kind": "move_apply"}}, ensure_ascii=False),
                json.dumps(
                    {
                        "op": "move",
                        "ts": "2026-04-26T00:00:00Z",
                        "path_id": "p1",
                        "src": r"B:\VideoLibrary\Old\show.mp4",
                        "dst": r"B:\VideoLibrary\Show\show.mp4",
                        "ok": True,
                    },
                    ensure_ascii=False,
                ),
            ])
            + "\n",
            encoding="utf-8",
        )
        return {"out_jsonl": str(out_path), "run_id": "apply_test"}

    service = RelocateWorkflowService(
        python_runner=fake_python_runner,
        powershell_runner=fake_powershell_runner,
        py_root=tmp_path,
    )

    result = service.resume(cfg, action="apply_relocate_move_plan")

    payload = result.to_dict()
    assert payload["ok"] is True
    assert payload["phase"] == "complete"
    assert payload["outcome"] == "relocate_apply_complete"
    assert [name for name, _args in calls] == [
        "backup_mediaops_db.py",
        "backup_mediaops_db.py",
        "update_db_paths_from_move_apply.py",
    ]
    manifest = json.loads((Path(cfg.windows_ops_root) / "runs" / cfg.run_id / "run.json").read_text(encoding="utf-8"))
    assert manifest["artifactIds"] == [
        "relocate_plan",
        "relocate_db_backup",
        "relocate_internal_move_plan",
        "relocate_move_apply_log",
        "relocate_db_update",
        "relocate_move_apply_stats",
    ]
    assert manifest["artifacts"]["relocate_internal_move_plan"]["inputArtifactIds"] == [
        "relocate_plan",
        "relocate_db_backup",
    ]


def test_relocate_refuses_successful_backup_payload_without_snapshot(tmp_path):
    cfg, _ = register_relocate_plan_ready_run(tmp_path, run_id="run_backup_missing")
    native_calls = []
    def python_runner(script, args, cwd=None):
        return json.dumps({"ok": True, "backup_path": str(tmp_path / "absent.sqlite")})
    service = RelocateWorkflowService(python_runner=python_runner,
                                     powershell_runner=lambda *args: native_calls.append(args))
    result = service.resume(cfg)
    assert not result.ok
    assert result.diagnostics[-1].code == "relocate_apply_backup_missing"
    assert not native_calls


def test_relocate_apply_uses_run_scoped_on_dst_exists_policy(tmp_path) -> None:
    cfg, _plan_path = register_relocate_plan_ready_run(
        tmp_path,
        run_id="run_relocate_apply_rename_suffix",
        on_dst_exists="rename_suffix",
    )

    def fake_python_runner(script: Path, args: list[str], _cwd: str | None = None) -> str:
        if script.name == "backup_mediaops_db.py" and args[args.index("--action") + 1] == "backup":
            backup_path = Path(cfg.windows_ops_root) / "db" / "mediaops.sqlite.bak_20260426_pre_relocate_apply"
            with sqlite3.connect(backup_path) as con:
                con.execute("CREATE TABLE fixture (id INTEGER)")
            return json.dumps({"ok": True, "action": "backup", "backup_path": str(backup_path), "error": ""}, ensure_ascii=False)
        if script.name == "backup_mediaops_db.py" and args[args.index("--action") + 1] == "rotate":
            return json.dumps({"ok": True, "action": "rotate", "deleted_count": 0}, ensure_ascii=False)
        if script.name == "update_db_paths_from_move_apply.py":
            return json.dumps({"updated": 1, "events": 1, "run_kind": "relocate"}, ensure_ascii=False)
        return json.dumps({"ok": True}, ensure_ascii=False)

    def fake_powershell_runner(_script: str, args: list[str]) -> dict:
        assert args[args.index("-OnDstExists") + 1] == "rename_suffix"
        out_path = Path(args[args.index("-OutJsonl") + 1])
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            "\n".join([
                json.dumps({"_meta": {"kind": "move_apply"}}, ensure_ascii=False),
                json.dumps(
                    {
                        "op": "move",
                        "ts": "2026-04-26T00:00:00Z",
                        "path_id": "p1",
                        "src": r"B:\VideoLibrary\Old\show.mp4",
                        "dst": r"B:\VideoLibrary\Show\show.mp4",
                        "ok": True,
                    },
                    ensure_ascii=False,
                ),
            ])
            + "\n",
            encoding="utf-8",
        )
        return {"out_jsonl": str(out_path), "run_id": "apply_test"}

    service = RelocateWorkflowService(
        python_runner=fake_python_runner,
        powershell_runner=fake_powershell_runner,
        py_root=tmp_path,
    )

    result = service.apply(cfg)

    assert result.to_dict()["outcome"] == "relocate_apply_complete"


def test_relocate_returned_params_carry_their_resume_action(tmp_path) -> None:
    # #136: params are passed verbatim, so the action must travel inside them.
    for scenario in ("unregistered", "metadata_gap", "suspicious", "plan_ready"):
        harness = RelocateWorkflowHarness(tmp_path / scenario, run_id=f"run_params_{scenario}", scenario=scenario)
        payload = harness.dry_run().to_dict()
        for item in payload["nextActions"]:
            assert item["params"]["resumeAction"], (scenario, item["action"])
            assert item["params"]["runId"] == harness.cfg.run_id


def test_relocate_register_unregistered_runs_from_returned_params(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_register_params", scenario="unregistered")
    params = harness.dry_run().to_dict()["nextActions"][0]["params"]

    harness.scenario = "metadata_gap"
    resumed = harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=params["runId"]),
        action=params["resumeAction"],
    ).to_dict()

    assert resumed["phase"] == "review_required"
    assert resumed["outcome"] == "relocate_metadata_preparation_required"


def test_relocate_wrong_call_leaves_run_resumable(tmp_path) -> None:
    # #137: a mistaken call is reported, never turned into a terminal run.
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_wrong_call", scenario="unregistered")
    harness.dry_run()
    store = WorkflowStore(Path(harness.cfg.windows_ops_root))
    before = store.manifest_path(harness.cfg.run_id).read_bytes()
    cfg = RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=harness.cfg.run_id)

    for action, code in (
        ("apply_relocate_move_plan", "relocate_apply_wrong_phase"),
        ("no_such_action", "relocate_resume_action_unsupported"),
        ("apply_relocate_move_plan", "relocate_apply_wrong_phase"),
    ):
        rejected = harness.service().resume(cfg, action=action).to_dict()
        assert rejected["ok"] is False
        assert rejected["phase"] == "review_required"
        assert rejected["diagnostics"][-1]["code"] == code
    assert store.manifest_path(harness.cfg.run_id).read_bytes() == before

    harness.scenario = "metadata_gap"
    resumed = harness.service().resume(cfg, action="register_unregistered").to_dict()
    assert resumed["outcome"] == "relocate_metadata_preparation_required"


def test_relocate_metadata_actions_reject_wrong_phase_without_writing(tmp_path) -> None:
    cfg, _plan_path = register_relocate_plan_ready_run(tmp_path, run_id="run_meta_wrong_phase")
    store = WorkflowStore(Path(cfg.windows_ops_root))
    before = store.manifest_path(cfg.run_id).read_bytes()

    for action in ("prepare_relocate_metadata", "review_relocate_metadata", "reextract_relocate_metadata"):
        rejected = RelocateWorkflowService(py_root=tmp_path).resume(cfg, action=action).to_dict()
        assert rejected["ok"] is False
        assert rejected["phase"] == "plan_ready"

    assert store.manifest_path(cfg.run_id).read_bytes() == before


def test_planned_metadata_action_reopens_owned_plan_readonly(tmp_path):
    harness=RelocateWorkflowHarness(tmp_path,run_id='planned_refresh')
    result=harness.dry_run()
    action=next(a for a in result.next_actions if a.action=='review_planned_metadata')
    assert action.requires_human_input and action.params['artifactId']=='relocate_plan'
    from workflow_cli import _next_actions_for_run
    status_actions=_next_actions_for_run(WorkflowStore(Path(harness.cfg.windows_ops_root)).read_run(harness.cfg.run_id))
    assert any(a.to_dict()==action.to_dict() for a in status_actions)
    store=WorkflowStore(Path(harness.cfg.windows_ops_root));run=store.read_run(harness.cfg.run_id)
    plan=Path(run.artifacts['relocate_plan'].path);before=plan.read_bytes();db=Path(harness.cfg.db);dbbefore=db.read_bytes()
    reviewed=harness.service().resume(RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root,run_id=harness.cfg.run_id),action='prepare_planned_metadata')
    assert reviewed.phase=='review_required' and store.read_run(harness.cfg.run_id).phase=='review_required'
    assert plan.read_bytes()==before and db.read_bytes()==dbbefore
    run=store.read_run(harness.cfg.run_id);queue=run.artifacts['relocate_metadata_queue'];rows=[json.loads(l) for l in Path(queue.path).read_text().splitlines()]
    assert len(rows)==1 and rows[0]['path_id']=='p1' and rows[0]['name']=='show.mp4'
    assert queue.input_artifact_ids==['relocate_plan'] and queue.metadata['refreshReviewed']
    extract_args=next(args for name,args in reversed(harness.calls) if name=='run_metadata_batches_promptv1.py')
    assert '--output-only' in extract_args and '--ignore-human-reviewed' in extract_args
    blocked=harness.service().apply(RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root,run_id=harness.cfg.run_id))
    assert not blocked.ok


@pytest.mark.parametrize('bad', ['checksum','foreign','wrong_phase'])
def test_planned_metadata_rejects_invalid_inputs_without_extraction(tmp_path,bad):
    harness=RelocateWorkflowHarness(tmp_path,run_id='bad_refresh');harness.dry_run()
    store=WorkflowStore(Path(harness.cfg.windows_ops_root));run=store.read_run(harness.cfg.run_id)
    artifact='relocate_plan'
    if bad=='checksum':Path(run.artifacts[artifact].path).write_text('changed')
    if bad=='foreign':artifact='foreign_plan'
    if bad=='wrong_phase':run.phase='complete';run.status='complete';store.write_run(run)
    before=len(harness.calls)
    result=harness.service().resume(RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root,run_id=harness.cfg.run_id,artifact_id=artifact),action='prepare_planned_metadata')
    assert not result.ok and len(harness.calls)==before
    assert not any(a.type=='metadata_extract_output' for a in store.read_run(harness.cfg.run_id).artifacts.values())


def test_planned_metadata_acceptance_generates_new_plan(tmp_path, monkeypatch):
    import video_pipeline.workflows.relocate as module
    harness=RelocateWorkflowHarness(tmp_path,run_id='refresh_accept');harness.dry_run()
    service=harness.service();cfg=RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root,run_id=harness.cfg.run_id)
    reviewed=service.resume(cfg,action='prepare_planned_metadata')
    action=next(a for a in reviewed.next_actions if a.action=='review_metadata')
    monkeypatch.setattr(module,'apply_reviewed_metadata',lambda *args:{'ok':True,'rows':1})
    accepted=service.resume(RelocateApplyConfig(windows_ops_root=cfg.windows_ops_root,run_id=cfg.run_id,
        gate_id=action.params['gateId'],artifact_ids=action.params['artifactIds'],review_yaml_paths=action.params['reviewYamlPaths']),action='apply_reviewed_metadata')
    assert accepted.phase=='plan_ready' and accepted.ok
    planned=next(a for a in accepted.next_actions if a.action=='review_plan')
    assert planned.params['artifactId']=='relocate_plan_0002'


def test_planned_metadata_extract_failure_preserves_review_gate_and_retry(tmp_path):
    from workflow_cli import _next_actions_for_run
    harness=RelocateWorkflowHarness(tmp_path,run_id='refresh_failure');harness.dry_run()
    def fail(script,args,cwd=None):
        if script.name=='run_metadata_batches_promptv1.py':raise RuntimeError('extract failed')
        return harness.python_runner(script,args,cwd)
    service=RelocateWorkflowService(py_root=tmp_path,python_runner=fail)
    cfg=RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root,run_id=harness.cfg.run_id)
    failed=service.resume(cfg,action='prepare_planned_metadata')
    assert not failed.ok
    store=WorkflowStore(Path(harness.cfg.windows_ops_root));run=store.read_run(cfg.run_id)
    assert run.phase=='review_required'
    actions=_next_actions_for_run(run)
    assert actions and all(a.params.get('resumeAction')!='apply_relocate_move_plan' for a in actions)
    retried=harness.service().resume(cfg,action=actions[0].params['resumeAction'])
    assert retried.phase=='review_required'
    assert any(g.type=='metadata_review' and g.status=='open' for g in store.read_run(cfg.run_id).review_gates.values())


def test_recording_exclusion_survives_explicit_roots_and_resume(tmp_path):
    harness = RelocateWorkflowHarness(tmp_path, run_id="recording_exclusion")
    harness.cfg.ts_root = r"J:\TVFile"
    harness.cfg.roots = ["J:\\", r"B:\Library"]
    harness.dry_run()
    args = next(args for name, args in harness.calls if name == "relocate_existing_files.py")
    assert args[args.index("--ts-root") + 1] == r"J:\TVFile"
    run = WorkflowStore(Path(harness.cfg.windows_ops_root)).read_run(harness.cfg.run_id)
    restored = harness.service()._config_from_run(run)
    assert restored.ts_root == r"J:\TVFile"
    assert restored.roots == harness.cfg.roots


def test_recording_root_forwarded_during_registration_resume_and_recheck(tmp_path):
    harness = RelocateWorkflowHarness(tmp_path, run_id="register_recording_exclusion", scenario="unregistered")
    harness.cfg.ts_root = r"J:\TVFile"
    harness.cfg.roots = ["J:\\", r"B:\Library"]
    params = harness.dry_run().to_dict()["nextActions"][0]["params"]
    harness.scenario = "metadata_gap"
    harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=params["runId"]),
        action=params["resumeAction"],
    )
    calls = [args for script, args in harness.calls if script == "relocate_existing_files.py"]
    assert len(calls) == 3
    assert any("--register-unregistered-only" in args for args in calls)
    assert all(args[args.index("--ts-root") + 1] == r"J:\TVFile" for args in calls)


def test_relocate_missing_genre_counter_routes_to_metadata_preparation(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_missing_genre", scenario="plan_ready")
    original_runner = harness.python_runner

    def runner(script, args, cwd=None):
        payload = json.loads(original_runner(script, args, cwd))
        if script.name == "relocate_existing_files.py":
            payload["missingGenreSkipped"] = 1
        return json.dumps(payload)

    harness.python_runner = runner
    payload = harness.dry_run().to_dict()
    assert payload["phase"] == "review_required"
    assert payload["nextActions"][0]["action"] == "prepare_relocate_metadata"


def test_registration_reports_external_moves_on_the_run(tmp_path) -> None:
    harness = RelocateWorkflowHarness(tmp_path, run_id="run_external_moves", scenario="unregistered")
    params = harness.dry_run().to_dict()["nextActions"][0]["params"]
    original_runner = harness.python_runner

    def runner(script, args, cwd=None):
        payload = json.loads(original_runner(script, args, cwd))
        if "--register-unregistered-only" in args:
            payload.update(externalMovesLinked=1, externalMoves=[{"path": "new"}],
                           externalMoveReviewCount=1, externalMoveReviews=[{"path": "maybe"}])
        return json.dumps(payload)

    harness.python_runner = runner
    harness.scenario = "metadata_gap"
    result = harness.service().resume(
        RelocateApplyConfig(windows_ops_root=harness.cfg.windows_ops_root, run_id=params["runId"]),
        action=params["resumeAction"],
    ).to_dict()
    codes = {d["code"]: d for d in result["diagnostics"]}
    assert codes["external_moves_linked"]["details"]["files"] == [{"path": "new"}]
    assert codes["external_move_ambiguous"]["severity"] == "warning"
