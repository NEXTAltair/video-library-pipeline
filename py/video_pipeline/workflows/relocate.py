"""Relocate V2 workflow service."""

from __future__ import annotations

import json
import shutil
import subprocess
from time import monotonic
from tempfile import TemporaryDirectory
from dataclasses import dataclass, field
from pathlib import Path, PureWindowsPath
from typing import Any, Callable
from run_metadata_batches_promptv1 import extract_air_date

from video_pipeline.domain.move_apply_stats import aggregate_move_apply
from video_pipeline.platform.pathscan_common import (
    canonicalize_windows_path,
    iter_jsonl,
    windows_to_wsl_path,
    wsl_to_windows_path,
)

from video_pipeline.platform.resources import default_program_aliases
from video_pipeline.domain.review_provenance import acceptance_provenance
from video_pipeline.domain.routing_inventory import default_relocate_roots

from .models import (
    ArtifactRef,
    ArtifactStatus,
    Diagnostic,
    DiagnosticSeverity,
    NextAction,
    ReviewGateStatus,
    WorkflowFlow,
    WorkflowPhase,
    WorkflowResult,
    now_iso,
)
from .source_root import (
    parse_last_json_object_line,
    path_for_powershell,
    run_py_uv,
    string_array,
    write_json,
)
from . import accepted_replan, apply_worker, chunked_apply, relocate_metadata_scope
from .store import WorkflowStore, sha256_file
from video_pipeline.platform.writer_lock import WriterBusy, serialized_workflow
from video_pipeline.platform.sqlite_snapshot import check_integrity
from video_pipeline.application.reviewed_metadata import PLACED_REVIEW_GATE_TYPE, apply_reviewed_metadata, record_held_rows

PythonRunner = Callable[[Path, list[str], str | None], str]
PowerShellRunner = Callable[[str, list[str]], dict[str, Any]]
# (ops_root, run_id, run_dir, action) -> process handle, or None when a worker already runs.
ApplyLauncher = Callable[[Path, str, Path, str], Any]

APPLY_IN_PROGRESS = "relocate_apply_in_progress"
APPLY_ACTIONS = frozenset({"apply_relocate_move_plan", *apply_worker.WORKER_ACTIONS})


# The request was wrong, not the run: report it and leave the run resumable.
CALL_REJECTION_CODES = frozenset({
    "relocate_resume_action_unsupported",
    "relocate_registration_wrong_flow",
    "relocate_apply_wrong_flow",
    "relocate_apply_wrong_phase",
    "relocate_apply_review_gate_blocked",
    "relocate_apply_plan_not_in_run",
    "relocate_apply_invalid_artifact_type",
    "relocate_apply_plan_not_available",
    "relocate_apply_plan_not_current",
    "relocate_apply_already_started",
    "relocate_apply_invalid_confirmation",
})


class RelocateApplyRejected(Exception):
    def __init__(self, diagnostic: Diagnostic) -> None:
        self.diagnostic = diagnostic
        super().__init__(diagnostic.message)


@dataclass
class RelocateDryRunConfig:
    windows_ops_root: str
    dest_root: str
    db: str
    roots: list[str] | None = None
    roots_file_path: str = ""
    source_root: str = ""
    ts_root: str = ""
    program_titles: list[str] | None = None
    extensions: list[str] | None = None
    drive_routes: str = ""
    limit: int = 0
    allow_needs_review: bool = False
    allow_unreviewed_metadata: bool = False
    queue_missing_metadata: bool = True
    write_metadata_queue_on_dry_run: bool = True
    scan_error_policy: str = "warn"
    scan_error_threshold: int = 0
    scan_retry_count: int = 1
    on_dst_exists: str = "error"
    skip_suspicious_title_check: bool = False
    run_id: str | None = None


@dataclass
class RelocateApplyConfig:
    windows_ops_root: str
    run_id: str
    artifact_id: str = "relocate_plan"
    db: str | None = None
    on_dst_exists: str | None = None
    gate_id: str = ""
    artifact_ids: list[str] = field(default_factory=list)
    review_yaml_paths: list[str] = field(default_factory=list)
    run_revision: int | None = None
    review_digests: dict[str, str] = field(default_factory=dict)
    acceptance: str = "agent_accepted"
    human_confirmation: dict[str, str] | None = None
    selected_path_ids: list[str] | None = None
    held_path_ids: list[str] | None = None


def local_path_from_any(path_str: str) -> Path:
    return Path(windows_to_wsl_path(str(path_str))).resolve()


def read_jsonl_rows(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in iter_jsonl(str(path)):
        if isinstance(rec, dict):
            rows.append(rec)
    return rows


def next_artifact_id(run: Any, base_id: str) -> str:
    if base_id not in run.artifacts:
        return base_id
    idx = 2
    while f"{base_id}_{idx:04d}" in run.artifacts:
        idx += 1
    return f"{base_id}_{idx:04d}"


def next_gate_id(run: Any, base_id: str) -> str:
    if base_id not in run.review_gates:
        return base_id
    idx = 2
    while f"{base_id}_{idx:04d}" in run.review_gates:
        idx += 1
    return f"{base_id}_{idx:04d}"


def metadata_review_inputs(run: Any, gate: Any) -> tuple[list[ArtifactRef], ArtifactRef | None]:
    extracts: list[ArtifactRef] = []
    queues: dict[str, ArtifactRef] = {}
    for review_id in gate.artifact_ids:
        review = run.artifacts.get(review_id)
        if review is None or review.type != "metadata_review_yaml":
            continue
        for extract_id in review.input_artifact_ids:
            extract = run.artifacts.get(extract_id)
            if extract is None or extract.type != "metadata_extract_output":
                continue
            extracts.append(extract)
            for queue_id in extract.input_artifact_ids:
                queue = run.artifacts.get(queue_id)
                if queue is not None and queue.type == "relocate_metadata_queue":
                    queues[queue.id] = queue
    queue = next(iter(queues.values())) if len(queues) == 1 else None
    return extracts, queue


def metadata_reextract_action(run: Any, gate: Any) -> NextAction | None:
    """Offer a non-applying repair only for detectable filename/date conflicts."""
    extracts, queue = metadata_review_inputs(run, gate)
    if queue is None or queue.status != ArtifactStatus.AVAILABLE.value:
        return None
    try:
        conflicts = sum(
            1
            for artifact in extracts
            for row in read_jsonl_rows(local_path_from_any(artifact.path))
            if (expected := extract_air_date(str(row.get("path") or "").replace("\\", "/").rsplit("/", 1)[-1]))
            and row.get("air_date") != expected
            and row.get("human_reviewed") is not True
            and row.get("review_acceptance") != "agent_accepted"
        )
    except (OSError, ValueError):
        return None
    if not conflicts:
        return None
    return NextAction(
        action="reextract_relocate_metadata",
        label=f"Repair {conflicts} filename/date conflicts without applying metadata",
        tool="video_pipeline_resume",
        params={
            "runId": run.run_id,
            "gateId": gate.id,
            "artifactIds": [queue.id, *gate.artifact_ids],
            "resumeAction": "reextract_relocate_metadata",
        },
        requires_human_input=False,
    )


def planned_metadata_action(run_id: str, plan_id: str) -> NextAction:
    return NextAction(action="review_planned_metadata",
        label="Re-review metadata of planned candidates before moving",
        tool="video_pipeline_resume", params={"runId": run_id, "artifactId": plan_id,
        "resumeAction": "prepare_planned_metadata"}, requires_human_input=True)


def subset_plan_actions(run: Any, plan: ArtifactRef) -> list[NextAction]:
    # Metadata gaps may hold other rows, but unresolved review gates remain global blockers.
    if (run.flow != "relocate" or run.status != "active"
            or run.phase not in {"plan_ready", "review_required"}
            or any(g.requires_human_review and g.status in {"open", "rejected"}
                   and g.type != PLACED_REVIEW_GATE_TYPE for g in run.review_gates.values())
            or plan.metadata.get("subsetSelection")
            or "relocate_internal_move_plan" in run.artifacts
            or int((plan.metadata.get("summary") or {}).get("plannedMoves") or 0) < (2 if run.phase == "plan_ready" else 1)):
        return []
    return [NextAction(action="prepare_relocate_subset",
        label="Supply selectedPathIds to prepare a non-applying cohort; every other row is held (heldPathIds is optional)",
        tool="video_pipeline_resume", params={"runId": run.run_id, "artifactId": plan.id,
        "runRevision": run.revision, "resumeAction": "prepare_relocate_subset"},
        requires_human_input=True)]


def available_planned_metadata_action(run: Any) -> NextAction | None:
    """Preparation only; never authorize a partial physical apply."""
    if (run.flow != "relocate" or run.status != "active"
            or run.phase not in {"plan_ready", "review_required"}
            or "relocate_internal_move_plan" in run.artifacts):
        return None
    plans = [run.artifacts[aid] for aid in run.artifact_ids
             if run.artifacts[aid].type == "relocate_plan"]
    if not plans or plans[-1].status != ArtifactStatus.AVAILABLE.value:
        return None
    plan = plans[-1]
    if int((plan.metadata.get("summary") or {}).get("plannedMoves") or 0) <= 0:
        return None
    # One immutable preparation per plan. Retry extraction through its queue,
    # not by creating another overlapping metadata acceptance cohort.
    if any(a.type == "relocate_metadata_queue" and a.metadata.get("refreshReviewed")
           and plan.id in a.input_artifact_ids for a in run.artifacts.values()):
        return None
    if any(g.type == "metadata_review" and g.status == ReviewGateStatus.OPEN.value
           for g in run.review_gates.values()):
        return None
    return planned_metadata_action(run.run_id, plan.id)


def planned_metadata_retry_action(run: Any) -> NextAction | None:
    """Recover output-only extraction without registering unrelated candidates."""
    if (run.flow != "relocate" or run.status != "active" or run.phase != "review_required"
            or "relocate_internal_move_plan" in run.artifacts
            or any(g.type == "metadata_review" and g.status == ReviewGateStatus.OPEN.value
                   for g in run.review_gates.values())):
        return None
    queues = [run.artifacts[aid] for aid in run.artifact_ids
              if run.artifacts[aid].type == "relocate_metadata_queue"]
    if not queues or not queues[-1].metadata.get("refreshReviewed"):
        return None
    queue = queues[-1]
    if queue.status != ArtifactStatus.AVAILABLE.value or not any(
            g.type == "relocate_metadata_review" and g.status == ReviewGateStatus.OPEN.value
            and g.artifact_ids == [queue.id] for g in run.review_gates.values()):
        return None
    return NextAction(action="prepare_relocate_metadata", label="Retry planned-candidate metadata extraction",
        tool="video_pipeline_resume", params={"runId": run.run_id, "artifactIds": [queue.id],
        "resumeAction": "prepare_relocate_metadata"}, requires_human_input=False)


PLACED_QUEUE_TYPE = "relocate_placed_metadata_queue"
PLACED_RECHECK_TYPE = "relocate_placed_metadata_recheck"


def placed_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [r for r in rows if r.get("status") == "skipped" and r.get("reason") == "already_correct"]


def placed_cohort(rows: list[dict[str, Any]], selected: list[str] | None = None) -> tuple[list[dict[str, Any]], str]:
    """Rows whose metadata may be reviewed without moving them (#209).

    Default: already_correct rows carrying owner series numbering (<略称>#NN inside a
    series folder); when none carry it, every already_correct row. ``selected``
    narrows to an explicit subset that must itself be already_correct.
    """
    placed = placed_rows(rows)
    if selected is not None:
        if (not isinstance(selected, list) or not selected
                or any(not isinstance(pid, str) or not pid.strip() for pid in selected)
                or len(selected) != len(set(selected))):
            raise ValueError("selectedPathIds must be a nonempty list of unique path ids")
        by_id = {r.get("path_id"): r for r in placed}
        if any(pid not in by_id for pid in selected):
            raise ValueError("selectedPathIds contains a path that is not already_correct in the current plan")
        return [r for r in placed if r.get("path_id") in set(selected)], "selected"
    numbered = [r for r in placed if r.get("series_order") is not None]
    return (numbered, "series_order") if numbered else (placed, "already_correct")


def placed_metadata_action(run_id: str, plan_id: str) -> NextAction:
    return NextAction(action="review_placed_metadata",
        label="Review metadata of already-placed (already_correct) files without moving them",
        tool="video_pipeline_resume", params={"runId": run_id, "artifactId": plan_id,
        "resumeAction": "prepare_placed_metadata"}, requires_human_input=True)


def _placed_run_live(run: Any) -> bool:
    return (run.flow == "relocate" and not run.resolution
            and (run.phase, run.status) in {("plan_ready", "active"), ("review_required", "active"),
                                            ("complete", "complete")})


def available_placed_metadata_action(run: Any) -> NextAction | None:
    """Read-only preparation for already_correct rows, offered even on complete runs."""
    if not _placed_run_live(run) or "relocate_internal_move_plan" in run.artifacts:
        return None
    plans = [run.artifacts[aid] for aid in run.artifact_ids if run.artifacts[aid].type == "relocate_plan"]
    if not plans or plans[-1].status != ArtifactStatus.AVAILABLE.value or plans[-1].metadata.get("subsetSelection"):
        return None
    plan = plans[-1]
    if int((plan.metadata.get("summary") or {}).get("alreadyCorrect") or 0) <= 0:
        return None
    for gate in run.review_gates.values():
        if gate.type != PLACED_REVIEW_GATE_TYPE:
            continue
        if gate.status == ReviewGateStatus.OPEN.value:
            return None
        if gate.status == ReviewGateStatus.APPROVED.value and plan.id in placed_gate_plan_ids(run, gate):
            return None
    return placed_metadata_action(run.run_id, plan.id)


def placed_gate_plan_ids(run: Any, gate: Any) -> set[str]:
    plan_ids: set[str] = set()
    for review_id in gate.artifact_ids:
        review = run.artifacts.get(review_id)
        for extract_id in (review.input_artifact_ids if review else []):
            extract = run.artifacts.get(extract_id)
            for queue_id in (extract.input_artifact_ids if extract else []):
                queue = run.artifacts.get(queue_id)
                if queue is not None and queue.type == PLACED_QUEUE_TYPE:
                    plan_ids.update(queue.input_artifact_ids)
    return plan_ids


def placed_metadata_review_action(run: Any) -> NextAction | None:
    if not _placed_run_live(run):
        return None
    gate = next((run.review_gates[gid] for gid in reversed(run.review_gate_ids)
                 if run.review_gates[gid].type == PLACED_REVIEW_GATE_TYPE
                 and run.review_gates[gid].status == ReviewGateStatus.OPEN.value), None)
    if gate is None:
        return None
    return NextAction(action="review_placed_metadata_yaml",
        label="Accept reviewed metadata (row_overrides with review_note) for already-placed files; no moves",
        tool="video_pipeline_resume", params={"runId": run.run_id, "gateId": gate.id,
        "artifactIds": list(gate.artifact_ids),
        "reviewYamlPaths": [run.artifacts[aid].path for aid in gate.artifact_ids if aid in run.artifacts],
        "resumeAction": "apply_placed_metadata"}, requires_human_input=True)


def placed_metadata_actions(run: Any) -> list[NextAction]:
    return [a for a in (placed_metadata_review_action(run), available_placed_metadata_action(run)) if a]


class RelocateWorkflowService:
    def __init__(
        self,
        *,
        python_runner: PythonRunner = run_py_uv,
        powershell_runner: PowerShellRunner | None = None,
        py_root: Path | None = None,
        chunk_rows: int = chunked_apply.DEFAULT_CHUNK_ROWS,
        budget_seconds: float = chunked_apply.DEFAULT_BUDGET_SECONDS,
        apply_launcher: ApplyLauncher | None = None,
        worker_wait_seconds: float = apply_worker.DEFAULT_WAIT_SECONDS,
    ) -> None:
        # Without a launcher the apply runs inside the call, holding the writer scope.
        self.apply_launcher = apply_launcher
        self.worker_wait_seconds = float(worker_wait_seconds)
        self._launched: Any = None
        self.python_runner = python_runner
        self.powershell_runner = powershell_runner
        self.chunk_rows = max(1, int(chunk_rows))
        self.budget_seconds = float(budget_seconds)
        self.py_root = py_root or Path(__file__).resolve().parents[2]

    @serialized_workflow
    def dry_run(self, config: RelocateDryRunConfig) -> WorkflowResult:
        if not config.roots and not config.roots_file_path:
            config.roots = default_relocate_roots(config.source_root, config.dest_root, config.ts_root, config.drive_routes)
        store = WorkflowStore(local_path_from_any(config.windows_ops_root))
        db_path = str(local_path_from_any(config.db))
        run = store.init_run(
            WorkflowFlow.RELOCATE,
            run_id=config.run_id,
            config_snapshot={
                "windowsOpsRoot": config.windows_ops_root,
                "destRoot": config.dest_root,
                "tsRoot": config.ts_root,
                "db": db_path,
                "roots": list(config.roots or []),
                "rootsFilePath": config.roots_file_path,
                "programTitles": list(config.program_titles or []),
                "extensions": list(config.extensions or []),
                "driveRoutes": config.drive_routes,
                "limit": int(config.limit),
                "allowNeedsReview": bool(config.allow_needs_review),
                "allowUnreviewedMetadata": bool(config.allow_unreviewed_metadata),
                "queueMissingMetadata": bool(config.queue_missing_metadata),
                "writeMetadataQueueOnDryRun": bool(config.write_metadata_queue_on_dry_run),
                "scanErrorPolicy": config.scan_error_policy,
                "scanErrorThreshold": int(config.scan_error_threshold),
                "scanRetryCount": int(config.scan_retry_count),
                "onDstExists": config.on_dst_exists,
                "skipSuspiciousTitleCheck": bool(config.skip_suspicious_title_check),
            },
        )
        try:
            return self._dry_run_existing(run.run_id, config, store, db_path)
        except Exception as exc:
            diagnostic = Diagnostic(
                code="relocate_dry_run_failed",
                severity=DiagnosticSeverity.ERROR,
                message=str(exc),
                details={"exceptionType": type(exc).__name__},
            )
            self._record_failure(store, run.run_id, diagnostic)
            failed_run = store.read_run(run.run_id)
            return self._result(
                ok=False,
                store=store,
                run_id=run.run_id,
                phase=failed_run.phase,
                outcome="relocate_dry_run_failed",
            )

    def resume(self, config: RelocateApplyConfig, *, action: str = "apply_relocate_move_plan") -> WorkflowResult:
        if action not in APPLY_ACTIONS:
            return self._resume_serialized(config, action=action)
        store = WorkflowStore(local_path_from_any(config.windows_ops_root))
        # Before the writer scope: a running worker owns it for most of its life.
        running = self._running_apply_result(store, config.run_id)
        if running is not None:
            return running
        self._launched = None
        try:
            result = self._resume_serialized(config, action=action)
        except WriterBusy:
            running = self._running_apply_result(store, config.run_id)
            if running is None:
                raise
            return running
        if self._launched is None:
            return result
        # The writer scope is free again, so the worker can proceed while we wait briefly.
        return self._await_worker(store, config.run_id, self._launched)

    @serialized_workflow
    def _resume_serialized(self, config: RelocateApplyConfig, *, action: str) -> WorkflowResult:
        store = WorkflowStore(local_path_from_any(config.windows_ops_root))
        if action in APPLY_ACTIONS:
            # Another call may have started a worker while this one waited for the scope.
            running = self._running_apply_result(store, config.run_id)
            if running is not None:
                return running
        if action == accepted_replan.ACTION:
            return self._resume_accepted_replan(store, config)
        if store.manifest_path(config.run_id).exists():
            run = store.read_run(config.run_id)
            if accepted_replan.pending_action(run):
                return self._reject_call(run, "relocate_resume_action_rejected", Diagnostic(
                    code="relocate_accepted_preview_pending", severity=DiagnosticSeverity.ERROR,
                    message="Use the current receipt-bound preview action; do not repeat metadata acceptance."))
        if action == "prepare_relocate_subset":
            return self._resume_subset(store, config)
        if action == "prepare_planned_metadata":
            return self._resume_planned_metadata(store, config)
        if action == "prepare_placed_metadata":
            return self._resume_placed_metadata(store, config)
        if action == "apply_placed_metadata":
            return self._resume_placed_acceptance(store, config)
        if action == "register_unregistered":
            return self._resume_register_unregistered(store, config.run_id)
        if action in {"prepare_relocate_metadata", "review_relocate_metadata"}:
            return self._resume_metadata_action(store, config.run_id, action)
        if action == "reextract_relocate_metadata":
            return self._resume_reextract_metadata(store, config.run_id)
        if action in {"continue_relocate_apply", "reconcile_relocate_apply", "settle_interrupted_move"}:
            return self._resume_apply_action(store, config.run_id, action)
        if action == "apply_reviewed_metadata":
            return self._resume_reviewed_metadata(store, config)
        if action != "apply_relocate_move_plan":
            diagnostic = Diagnostic(
                code="relocate_resume_action_unsupported",
                severity=DiagnosticSeverity.ERROR,
                message=f"unsupported relocate resume action: {action}",
                details={"action": action},
            )
            return self._block_apply(store, config.run_id, "relocate_resume_action_unsupported", diagnostic)
        return self.apply(config)

    def _resume_accepted_replan(self, store, config):
        run = store.read_run(config.run_id)
        try:
            action = accepted_replan.pending_action(run)
            if (not action or config.run_revision != run.revision or config.gate_id != action.params["gateId"]
                    or config.artifact_ids != action.params["artifactIds"]
                    or config.selected_path_ids is not None or config.held_path_ids is not None):
                raise ValueError("stale or mismatched accepted replan request; read status again")
            db = local_path_from_any(run.config_snapshot["db"])
            if config.db and local_path_from_any(config.db) != db:
                raise ValueError("replan database differs from run database")
            accepted_replan.verify_commit(store.run_dir(run.run_id), db, run.review_gates[config.gate_id])
            scope = relocate_metadata_scope.resolve_scope(run, store.run_dir(run.run_id))
            if not scope:
                raise ValueError("missing approved metadata partition")
        except Exception as exc:
            return self._reject_call(run, "relocate_replan_rejected", Diagnostic(
                code="relocate_replan_rejected", severity=DiagnosticSeverity.ERROR, message=str(exc)))
        return self._attempt_accepted_preview(store, run, db)

    def _attempt_accepted_preview(self, store, run, db):
        # The checkpoint survives even SIGKILL. It is not proof that a process
        # is still running; the ordinary workflow writer serializes any retry.
        started = monotonic()
        params = accepted_replan.pending_action(run).params

        def record(stage, severity, message, **details):
            self._persist_diagnostic(store, run.run_id, Diagnostic(
                code="accepted_replan_" + stage, severity=severity, message=message,
                details=dict(at=now_iso(), gateId=params["gateId"], queueId=params["artifactIds"][0],
                             elapsedSeconds=round(monotonic() - started, 2), **details)))

        record("started", DiagnosticSeverity.INFO, "Accepted preview started; completion not yet recorded.")
        try:
            with accepted_replan.observe_termination():
                result = self._dry_run_existing(run.run_id, self._config_from_run(run), store, str(db))
        except accepted_replan.PlannerTerminated as exc:
            record("terminated", DiagnosticSeverity.ERROR, "Accepted preview terminated by SIGTERM.", exitCode=exc.code)
            raise
        except Exception as exc:
            record("failed", DiagnosticSeverity.ERROR, str(exc)[-1024:], exceptionType=type(exc).__name__)
            return self._result(ok=False, store=store, run_id=run.run_id, phase=store.read_run(run.run_id).phase,
                                outcome="relocate_plan_after_review_failed")
        # Do not stale the revision carried by nextActions: a completed preview
        # is already durably evidenced by its scope-bound plan and diagnostics.
        return result

    def _resume_subset(self, store: WorkflowStore, config: RelocateApplyConfig) -> WorkflowResult:
        """Non-applying partition of a current immutable plan; never change metadata policy."""
        from video_pipeline.workflows.relocate_subset import partition_plan, unselected_path_ids

        run = store.read_run(config.run_id)
        try:
            parent = self._validate_owned_plan_artifact(store, config.run_id, config.artifact_id)
            if not subset_plan_actions(run, parent):
                raise ValueError("subset requires an eligible plan with no blocking review gates")
            run_dir = store.run_dir(config.run_id).resolve()
            if (run.status != "active" or config.run_revision != run.revision
                    or parent.metadata.get("subsetSelection")
                    or "relocate_internal_move_plan" in run.artifacts
                    or (run_dir / "apply/relocate_apply_state.json").exists()
                    or (run_dir / "apply/receipts").exists()
                    or not Path(parent.path).resolve().is_relative_to(run_dir)):
                raise ValueError("subset requires current revision, owned unstarted original plan")
            rows = read_jsonl_rows(Path(parent.path))
            held = config.held_path_ids
            if held is None:  # Omitted: hold the rest of this checksum-verified plan explicitly.
                held = unselected_path_ids(rows, config.selected_path_ids)
            chosen = partition_plan(rows, config.selected_path_ids, held)
            plan_id = next_artifact_id(run, "relocate_plan")
            path = run_dir / "plan" / (plan_id + ".jsonl")
            # Exclusive creation preserves original and makes interrupted preparations fail closed.
            with path.open("x", encoding="utf-8") as stream:
                for row in chosen:
                    stream.write(json.dumps(row, ensure_ascii=False) + "\n")
            metadata = dict(parent.metadata)
            metadata["summary"] = {**(parent.metadata.get("summary") or {}), "plannedMoves": len(chosen)}
            metadata["subsetSelection"] = {"parentArtifactId": parent.id,
                "parentSha256": parent.sha256, "parentRevision": run.revision,
                "selectedPathIds": list(config.selected_path_ids),
                "heldPathIds": list(held),
                "originalSummary": parent.metadata.get("summary"),
                "metadataPolicyUnchanged": True}
            artifact = store.register_artifact(config.run_id, artifact_type="relocate_plan",
                path=path, producer="prepare_relocate_subset", artifact_id=plan_id,
                input_artifact_ids=[parent.id], metadata=metadata)
            self._advance_to_phase(store, config.run_id, WorkflowPhase.PLAN_READY)
            return self._result(ok=True, store=store, run_id=config.run_id,
                phase=WorkflowPhase.PLAN_READY, outcome="relocate_subset_prepared",
                next_actions=[NextAction(action="review_plan", label=f"Review selected relocate cohort ({len(chosen)} selected, {len(held)} held)",
                    tool="video_pipeline_resume", params={"runId": config.run_id,
                    "artifactId": artifact.id, "resumeAction": "apply_relocate_move_plan"},
                    requires_human_input=True)])
        except (RelocateApplyRejected, ValueError, OSError) as exc:
            diagnostic = exc.diagnostic if isinstance(exc, RelocateApplyRejected) else Diagnostic(
                code="relocate_subset_rejected", severity=DiagnosticSeverity.ERROR, message=str(exc))
            return self._reject_call(run, "relocate_subset_rejected", diagnostic)

    @staticmethod
    def _move_approval(config: RelocateApplyConfig, plan: ArtifactRef) -> dict[str, Any]:
        """Who approved moving this exact plan; kept with the write-once internal plan artifact."""
        try:
            provenance = acceptance_provenance(config.acceptance, config.human_confirmation)
        except ValueError as exc:
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_invalid_confirmation", severity=DiagnosticSeverity.ERROR, message=str(exc),
                details={"artifactId": plan.id, "acceptance": config.acceptance},
            )) from exc
        confirmation = provenance["human_confirmation"] or {}
        return {
            "acceptance": provenance["review_acceptance"],
            "confirmedBy": confirmation.get("confirmed_by"),
            "evidence": confirmation.get("evidence"),
            "planArtifactId": plan.id,
            "planSha256": plan.sha256,
        }

    def _powershell(self) -> PowerShellRunner:
        if self.powershell_runner is not None:
            return self.powershell_runner
        from video_pipeline.platform.windows_pwsh_bridge import run_pwsh_json

        return run_pwsh_json

    @serialized_workflow
    def apply(self, config: RelocateApplyConfig) -> WorkflowResult:
        store = WorkflowStore(local_path_from_any(config.windows_ops_root))
        try:
            plan_artifact = self._validate_apply_plan(store, config.run_id, config.artifact_id)
            move_approval = self._move_approval(config, plan_artifact)
        except RelocateApplyRejected as exc:
            return self._block_apply(store, config.run_id, "relocate_apply_rejected", exc.diagnostic)
        except Exception as exc:
            diagnostic = Diagnostic(
                code="relocate_apply_rejected",
                severity=DiagnosticSeverity.ERROR,
                message=str(exc),
                details={"exceptionType": type(exc).__name__, "artifactId": config.artifact_id},
            )
            return self._block_apply(store, config.run_id, "relocate_apply_rejected", diagnostic)

        run = store.read_run(config.run_id)
        db_path = str(local_path_from_any(config.db or str(run.config_snapshot.get("db") or "")))
        run_dir = store.run_dir(config.run_id)
        apply_dir = run_dir / "apply"
        logs_dir = run_dir / "logs"
        ops_root_win = canonicalize_windows_path(str(local_path_from_any(config.windows_ops_root)))
        scripts_root_win = canonicalize_windows_path(str(local_path_from_any(config.windows_ops_root) / "scripts"))

        try:
            backup_raw = self.python_runner(
                self.py_root / "backup_mediaops_db.py",
                ["--db", db_path, "--action", "backup", "--descriptor", "pre_relocate_apply"],
                str(self.py_root),
            )
            backup_summary = parse_last_json_object_line(backup_raw)
            if backup_summary.get("ok") is not True:
                raise RelocateApplyRejected(
                    Diagnostic(
                        code="relocate_apply_backup_failed",
                        severity=DiagnosticSeverity.ERROR,
                        message=str(backup_summary.get("error") or backup_raw or "pre-relocate DB backup failed"),
                        details={"summary": backup_summary},
                    )
                )
            backup_path_raw = str(backup_summary.get("backup_path") or "")
            backup_path = local_path_from_any(backup_path_raw) if backup_path_raw else None
            backup_artifact = None
            if backup_path and backup_path.exists():
                check_integrity(backup_path)
                backup_artifact = store.register_artifact(
                    config.run_id,
                    artifact_type="relocate_db_backup",
                    path=backup_path,
                    producer="backup_mediaops_db.py",
                    artifact_id="relocate_db_backup",
                    input_artifact_ids=[plan_artifact.id],
                    metadata={"summary": backup_summary},
                )
            else:
                raise RelocateApplyRejected(Diagnostic(
                    code="relocate_apply_backup_missing", severity=DiagnosticSeverity.ERROR,
                    message="backup returned success without an existing snapshot; apply aborted",
                    details={"backupPath": backup_path_raw},
                ))
            try:
                rotate_raw = self.python_runner(
                    self.py_root / "backup_mediaops_db.py",
                    ["--db", db_path, "--action", "rotate", "--keep", "10",
                     "--ops-root", str(local_path_from_any(config.windows_ops_root))],
                    str(self.py_root),
                )
                rotate_summary = parse_last_json_object_line(rotate_raw)
                if rotate_summary.get("ok") is not True:
                    raise RuntimeError(str(rotate_summary.get("error") or rotate_raw or "DB backup rotation failed"))
            except Exception as exc:
                self._append_diagnostic(
                    store,
                    config.run_id,
                    Diagnostic(
                        code="relocate_apply_backup_rotate_failed",
                        severity=DiagnosticSeverity.WARNING,
                        message=str(exc),
                        details={"exceptionType": type(exc).__name__},
                    ),
                )

            internal_plan_path = apply_dir / "relocate_internal_move_plan.jsonl"
            planned_rows = [
                row
                for row in read_jsonl_rows(Path(plan_artifact.path))
                if row.get("status") == "planned" and row.get("src") and row.get("dst")
            ]
            with internal_plan_path.open("w", encoding="utf-8") as f:
                f.write(json.dumps({"_meta": {"kind": "relocate_move_plan_internal"}}, ensure_ascii=False) + "\n")
                for row in planned_rows:
                    f.write(
                        json.dumps(
                            {"path_id": row.get("path_id"), "src": row.get("src"), "dst": row.get("dst"),
                             "precondition": row.get("precondition"), "file_id": row.get("file_id"),
                             **{key: row[key] for key in ("bundle_version", "members", "companion_cohort") if key in row}},
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
            internal_plan_artifact = store.register_artifact(
                config.run_id,
                artifact_type="relocate_internal_move_plan",
                path=internal_plan_path,
                producer="RelocateWorkflowService.apply",
                artifact_id="relocate_internal_move_plan",
                input_artifact_ids=[plan_artifact.id, backup_artifact.id],
                metadata={"plannedRows": len(planned_rows), "moveApproval": move_approval},
            )

            store.transition_run(config.run_id, WorkflowPhase.APPLYING)
            now = now_iso()
            chunked_apply.save_state(run_dir, {
                "version": 1,
                "startedAt": now,
                "planArtifactId": plan_artifact.id,
                "internalPlan": str(internal_plan_path),
                "onDstExists": str(config.on_dst_exists or run.config_snapshot.get("onDstExists") or "error"),
                "db": db_path,
                "chunks": [],
                "inFlight": None,
                "settlement": None,
                "dbSummaries": [],
            }, now)
            return self._dispatch_apply(store, config.run_id, apply_worker.CONTINUE_ACTION)
        except RelocateApplyRejected as exc:
            return self._block_apply(store, config.run_id, "relocate_apply_rejected", exc.diagnostic)
        except Exception as exc:
            diagnostic = Diagnostic(
                code="relocate_apply_failed",
                severity=DiagnosticSeverity.ERROR,
                message=str(exc),
                details={"exceptionType": type(exc).__name__, "artifactId": config.artifact_id},
            )
            self._record_failure(store, config.run_id, diagnostic)
            final_run = store.read_run(config.run_id)
            return self._result(
                ok=False,
                store=store,
                run_id=config.run_id,
                phase=final_run.phase,
                outcome="relocate_apply_failed",
            )

    # ------------------------------------------------------------------
    # Chunked apply (issue #138). State lives in apply/relocate_apply_state.json.
    # ------------------------------------------------------------------
    def _paths(self, store: WorkflowStore, run_id: str) -> tuple[Path, str, str]:
        run_dir = store.run_dir(run_id)
        ops = store.windows_ops_root
        return run_dir, canonicalize_windows_path(str(ops)), canonicalize_windows_path(str(ops / "scripts"))

    def _apply_result(
        self, store: WorkflowStore, run_id: str, *, ok: bool, outcome: str,
        diagnostics: list[Diagnostic] | None = None,
    ) -> WorkflowResult:
        run = store.read_run(run_id)
        run_dir = store.run_dir(run_id)
        info = chunked_apply.progress(run_dir)
        transient = list(diagnostics or [])
        if info is not None:
            transient.append(Diagnostic(
                code="relocate_apply_progress", severity=DiagnosticSeverity.INFO,
                message=f"{info['done']}/{info['total']} moved or settled, {info['failed']} failed",
                details=info,
            ))
        return WorkflowResult(
            ok=ok, run_id=run_id, flow=run.flow, phase=run.phase, outcome=outcome,
            artifacts=[run.artifacts[aid] for aid in run.artifact_ids],
            gates=[run.review_gates[gid] for gid in run.review_gate_ids],
            next_actions=chunked_apply.applying_next_actions(run, run_dir),
            diagnostics=[*run.diagnostics, *transient],
        )

    def _running_apply_result(self, store: WorkflowStore, run_id: str) -> WorkflowResult | None:
        """The answer to any apply action while a worker or its Windows mover is alive."""
        if not store.manifest_path(run_id).exists():
            return None
        run = store.read_run(run_id)
        if run.flow != WorkflowFlow.RELOCATE.value or run.phase != WorkflowPhase.APPLYING.value:
            return None
        run_dir = store.run_dir(run_id)
        if apply_worker.running_owner(run_dir, chunked_apply.load_state(run_dir)) is None:
            return None
        return self._apply_result(store, run_id, ok=True, outcome=apply_worker.RUNNING_OUTCOME)

    def _dispatch_apply(self, store: WorkflowStore, run_id: str, action: str) -> WorkflowResult:
        """Hand validated work to a detached worker, or do it here without a launcher."""
        if self.apply_launcher is None:
            return self._perform_apply_action(store, run_id, action)
        try:
            handle = self.apply_launcher(store.windows_ops_root, run_id, store.run_dir(run_id), action)
        except Exception as exc:
            # No file was touched: the run stays applying and the same action can be repeated.
            return self._apply_result(store, run_id, ok=False, outcome="relocate_apply_worker_start_failed",
                                      diagnostics=[Diagnostic(
                                          code="relocate_apply_worker_start_failed", severity=DiagnosticSeverity.ERROR,
                                          message=str(exc), details={"exceptionType": type(exc).__name__})])
        self._launched = handle
        return self._apply_result(store, run_id, ok=True, outcome=apply_worker.RUNNING_OUTCOME)

    def _perform_apply_action(
        self, store: WorkflowStore, run_id: str, action: str, *, single_chunk: bool = False,
    ) -> WorkflowResult:
        state = chunked_apply.load_state(store.run_dir(run_id))
        if action == "reconcile_relocate_apply":
            return self._reconcile(store, run_id, state)
        if action == "settle_interrupted_move":
            return self._settle(store, run_id, state)
        return self._run_chunks(store, run_id, single_chunk=single_chunk)

    def run_apply_worker(self, config: RelocateApplyConfig, action: str, lock_fd: int) -> dict[str, Any]:
        """Body of the detached process started by ``apply_worker.launch``."""
        store = WorkflowStore(local_path_from_any(config.windows_ops_root))
        run_id = config.run_id

        def step(name: str) -> WorkflowResult:
            # The writer scope was free since the previous chunk; trust only what is on disk.
            run = store.read_run(run_id)
            state = chunked_apply.load_state(store.run_dir(run_id))
            if run.phase != WorkflowPhase.APPLYING.value or state is None:
                return self._apply_result(store, run_id, ok=False, outcome="relocate_apply_not_in_progress")
            if name == apply_worker.CONTINUE_ACTION and (state.get("inFlight") or state.get("settlement")):
                return self._apply_result(store, run_id, ok=False, outcome="relocate_apply_interrupted")
            return self._perform_apply_action(store, run_id, name, single_chunk=True)

        return apply_worker.run(store.windows_ops_root, store.run_dir(run_id), action, lock_fd, step,
                                in_progress=APPLY_IN_PROGRESS)

    def _await_worker(self, store: WorkflowStore, run_id: str, handle: Any) -> WorkflowResult:
        try:
            exit_code = handle.wait(timeout=self.worker_wait_seconds)
        except subprocess.TimeoutExpired:
            running = self._running_apply_result(store, run_id)
            if running is not None:
                return running
            try:
                exit_code = handle.wait(timeout=5)  # the run just ended; let its process follow
            except subprocess.TimeoutExpired:
                exit_code = None
        record = apply_worker.read_record(store.run_dir(run_id)) or {}
        diagnostics = []
        ok, outcome = bool(record.get("ok")), str(record.get("outcome") or "")
        if not record.get("finishedAt") or record.get("error"):
            ok, outcome = False, "relocate_apply_worker_failed"
            diagnostics.append(Diagnostic(
                code=outcome, severity=DiagnosticSeverity.ERROR,
                message=str(record.get("error") or "the apply worker exited without a result"),
                details={"exitCode": exit_code, "log": record.get("log"),
                         "exceptionType": record.get("exceptionType")}))
        run = store.read_run(run_id)
        if run.phase == WorkflowPhase.APPLYING.value or diagnostics:
            return self._apply_result(store, run_id, ok=ok, outcome=outcome, diagnostics=diagnostics)
        actions = ([chunked_apply.replan_failed_action("relocate")]
                   if outcome == "relocate_apply_partial" else None)
        return self._result(ok=ok, store=store, run_id=run_id, phase=run.phase, outcome=outcome,
                            next_actions=actions)

    def _db_update(self, state: dict[str, Any], log_path: Path) -> dict[str, Any]:
        raw = self.python_runner(
            self.py_root / "update_db_paths_from_move_apply.py",
            ["--db", state["db"], "--applied", str(log_path), "--run-kind", "relocate",
             "--event-kind", "move", "--detail-source", "RelocateWorkflowService.apply"],
            str(self.py_root),
        )
        summary = parse_last_json_object_line(raw)
        if not summary:
            raise RuntimeError("DB update returned no summary: " + str(raw)[-300:])
        return summary

    def _flush_db(self, run_dir: Path, state: dict[str, Any]) -> None:
        """Flush immutable successful receipts; legacy dbUpdated is not coverage."""
        from . import receipt_coverage
        for chunk_index, chunk in enumerate(state["chunks"]):
            current = receipt_coverage.successful_receipts(Path(chunk["localLog"]))
            covered = chunk.get("dbReceiptCoverage", {})
            if not set(covered).issubset(current):
                raise ValueError("previously covered move receipts removed or changed")
            for key in covered:
                if covered[key] != receipt_coverage.coverage_entry(current[key]):
                    raise ValueError("move receipt member coverage changed")
            pending = {key: row for key, row in current.items() if key not in covered}
            if not pending:
                continue
            # Freeze exactly what the DB will see. Later native appends are not
            # acknowledged by this flush and will be discovered next time.
            entries = {key: receipt_coverage.coverage_entry(row) for key, row in pending.items()}
            frozen = receipt_coverage.snapshot(run_dir, list(pending.values()))
            summary = self._db_update(state, frozen)
            updated = {**covered, **entries}
            # Do not let an unsuccessful state save acknowledge coverage even
            # in memory. A retry after DB commit reuses the immutable snapshot
            # and the DB's receipt transaction idempotency.
            durable = json.loads(json.dumps(state))
            durable["chunks"][chunk_index].update(dbReceiptCoverage=updated, dbUpdated=True)
            durable["dbSummaries"].append(summary)
            chunked_apply.save_state(run_dir, durable, now_iso())
            chunk.update(dbReceiptCoverage=updated, dbUpdated=True)
            state["dbSummaries"].append(summary)
            state["updatedAt"] = durable["updatedAt"]

    def _persist_diagnostic(self, store: WorkflowStore, run_id: str, diagnostic: Diagnostic) -> None:
        self._append_diagnostic(store, run_id, diagnostic)

    def _run_chunks(self, store: WorkflowStore, run_id: str, *, single_chunk: bool = False) -> WorkflowResult:
        run_dir, ops_win, scripts_win = self._paths(store, run_id)
        state = chunked_apply.load_state(run_dir)
        plan_rows = chunked_apply.read_plan_rows(Path(state["internalPlan"]))
        deadline = chunked_apply.monotonic() + self.budget_seconds
        longest = 0.0
        moved_chunk = False
        try:
            self._flush_db(run_dir, state)
        except Exception as exc:
            return self._db_update_failed(store, run_id, exc)
        while True:
            pending = chunked_apply.pending_rows(state, plan_rows)
            if not pending:
                return self._finalize_apply(store, run_id)
            if moved_chunk and (single_chunk or chunked_apply.monotonic() + longest * 1.5 > deadline):
                return self._apply_result(store, run_id, ok=True, outcome=APPLY_IN_PROGRESS)
            rows = chunked_apply.bounded_chunk(
                pending, self.chunk_rows, chunked_apply.DEFAULT_CHUNK_BYTES,
            )
            index = len(state["chunks"]) + 1
            plan_p = run_dir / "apply" / "chunks" / f"chunk_{index:04d}_plan.jsonl"
            log_p = run_dir / "apply" / "receipts" / f"chunk_{index:04d}.jsonl"
            plan_p.parent.mkdir(parents=True, exist_ok=True)
            log_p.parent.mkdir(parents=True, exist_ok=True)
            plan_p.write_text(
                "\n".join([json.dumps({"_meta": {"kind": "relocate_move_plan_chunk", "index": index}}),
                           *(json.dumps(r, ensure_ascii=False) for r in rows)]) + "\n",
                encoding="utf-8",
            )
            now = now_iso()
            chunk = {"index": index, "localPlan": str(plan_p), "localLog": str(log_p),
                     "log": path_for_powershell(log_p), "rows": len(rows), "startedAt": now, "dbUpdated": False}
            state["chunks"].append(chunk)
            # Durable before any file moves: a kill from here on is detectable.
            state["inFlight"] = {"chunk": index, "candidateSrc": rows[0].get("src"), "since": now}
            chunked_apply.save_state(run_dir, state, now)
            started = chunked_apply.monotonic()
            try:
                self._powershell()(
                    scripts_win + r"\apply_move_plan.ps1",
                    ["-PlanJsonl", path_for_powershell(plan_p), "-OutJsonl", path_for_powershell(log_p),
                     "-OpsRoot", ops_win, "-OnDstExists", state["onDstExists"]],
                )
                if not log_p.exists():
                    raise RuntimeError("apply_move_plan.ps1 produced no receipt log")
            except Exception as exc:
                # The mover's call ended: a missing receipt log is not a mover that is still starting.
                state["inFlight"]["callReturned"] = True
                chunked_apply.save_state(run_dir, state, now_iso())
                self._persist_diagnostic(store, run_id, Diagnostic(
                    code="relocate_apply_chunk_interrupted", severity=DiagnosticSeverity.ERROR,
                    message=str(exc), details={"chunk": index, "exceptionType": type(exc).__name__},
                ))
                return self._apply_result(store, run_id, ok=False, outcome="relocate_apply_interrupted")
            chunk["finishedAt"] = now_iso()
            state["inFlight"] = None
            chunked_apply.save_state(run_dir, state, chunk["finishedAt"])
            try:
                self._flush_db(run_dir, state)
            except Exception as exc:
                return self._db_update_failed(store, run_id, exc)
            longest = max(longest, chunked_apply.monotonic() - started)
            moved_chunk = True

    def _db_update_failed(self, store: WorkflowStore, run_id: str, exc: Exception) -> WorkflowResult:
        diagnostic = Diagnostic(
            code="relocate_apply_db_update_failed", severity=DiagnosticSeverity.ERROR,
            message=str(exc), details={"exceptionType": type(exc).__name__},
        )
        self._persist_diagnostic(store, run_id, diagnostic)
        return self._apply_result(store, run_id, ok=False, outcome="relocate_apply_db_update_failed")

    def _finalize_apply(self, store: WorkflowStore, run_id: str) -> WorkflowResult:
        run_dir = store.run_dir(run_id)
        state = chunked_apply.load_state(run_dir)
        merged = run_dir / "apply" / "relocate_move_apply_merged.jsonl"
        receipts = []
        from . import receipt_coverage
        for chunk in state["chunks"]:
            frozen_receipts = chunked_apply.read_receipts(Path(chunk["localLog"]))
            covered = chunk.get("dbReceiptCoverage", {})
            # pending_rows() reads live logs after the preceding DB flush. A
            # late append can exhaust the plan without having reached the DB.
            # Fence the exact receipts we will publish, not an earlier read.
            for receipt in frozen_receipts:
                if (receipt_coverage.parent_move_succeeded(receipt)
                        and covered.get(receipt_coverage.digest(receipt)) != receipt_coverage.coverage_entry(receipt)):
                    return self._apply_result(store, run_id, ok=True,
                                              outcome="relocate_apply_db_flush_pending")
            receipts.extend(frozen_receipts)
        merged.write_text(
            "\n".join([json.dumps({"_meta": {"kind": "move_apply", "merged_chunks": len(state["chunks"])}}),
                       *(json.dumps(r, ensure_ascii=False) for r in receipts)]) + "\n",
            encoding="utf-8",
        )
        log_artifact = store.register_artifact(
            run_id, artifact_type="relocate_move_apply_log", path=merged, producer="RelocateWorkflowService.apply",
            artifact_id="relocate_move_apply_log", input_artifact_ids=["relocate_internal_move_plan"],
            metadata={"summary": {"chunks": len(state["chunks"]), "logs": [c["log"] for c in state["chunks"]]}},
        )
        totals: dict[str, Any] = {}
        for item in state["dbSummaries"]:
            for key in ("updated", "events", "already_applied"):
                totals[key] = int(totals.get(key, 0)) + int(item.get(key) or 0)
        db_path = run_dir / "logs" / "relocate_db_update.json"
        write_json(db_path, {**totals, "chunks": len(state["dbSummaries"])})
        store.register_artifact(
            run_id, artifact_type="relocate_db_update", path=db_path, producer="update_db_paths_from_move_apply.py",
            artifact_id="relocate_db_update", input_artifact_ids=[log_artifact.id], metadata={"summary": totals},
        )
        stats = aggregate_move_apply(merged)
        stats_path = run_dir / "apply" / "relocate_move_apply_stats.json"
        write_json(stats_path, stats)
        store.register_artifact(
            run_id, artifact_type="relocate_move_apply_stats", path=stats_path, producer="move_apply_stats.py",
            artifact_id="relocate_move_apply_stats", input_artifact_ids=[log_artifact.id], metadata={"summary": stats},
        )
        if chunked_apply.is_partial_apply(stats):
            store.transition_run(run_id, WorkflowPhase.APPLIED)
            store.transition_run(run_id, WorkflowPhase.COMPLETE)
            self._append_diagnostic(store, run_id, chunked_apply.partial_apply_diagnostic("relocate", stats))
            result = self._result(ok=False, store=store, run_id=run_id, phase=WorkflowPhase.COMPLETE,
                                  outcome="relocate_apply_partial",
                                  next_actions=[chunked_apply.replan_failed_action("relocate")])
            return result
        if int(stats.get("failed") or 0) > 0:
            self._record_failure(store, run_id, Diagnostic(
                code="relocate_apply_move_failures", severity=DiagnosticSeverity.ERROR,
                message="one or more move operations failed during relocate apply",
                details={"moveApplyStats": stats},
            ))
            final_run = store.read_run(run_id)
            return self._result(ok=False, store=store, run_id=run_id, phase=final_run.phase,
                                outcome="relocate_apply_failed")
        store.transition_run(run_id, WorkflowPhase.APPLIED)
        store.transition_run(run_id, WorkflowPhase.COMPLETE)
        return self._result(ok=True, store=store, run_id=run_id, phase=WorkflowPhase.COMPLETE,
                            outcome="relocate_apply_complete")

    def _resume_apply_action(self, store: WorkflowStore, run_id: str, action: str) -> WorkflowResult:
        run = store.read_run(run_id)
        if action == "reconcile_relocate_apply" and chunked_apply.legacy_interrupted_logs(run, store.run_dir(run_id)):
            self._adopt_legacy_apply(store, run_id)
            run = store.read_run(run_id)
        if run.flow != WorkflowFlow.RELOCATE.value or run.phase != WorkflowPhase.APPLYING.value:
            return self._reject_call(run, "relocate_apply_action_rejected", Diagnostic(
                code="relocate_apply_not_in_progress", severity=DiagnosticSeverity.ERROR,
                message=f"{action} requires a relocate run in phase applying, got {run.flow}/{run.phase}",
                details={"runId": run_id, "flow": run.flow, "phase": run.phase, "action": action},
            ))
        run_dir = store.run_dir(run_id)
        state = chunked_apply.load_state(run_dir)
        if state is None:
            return self._reject_call(run, "relocate_apply_action_rejected", Diagnostic(
                code="relocate_apply_state_missing", severity=DiagnosticSeverity.ERROR,
                message="applying run has no apply state file", details={"runId": run_id},
            ))
        if apply_worker.native_mover_active(state):
            # Reachable for a just adopted legacy apply, whose mover had no state to check before.
            return self._apply_result(store, run_id, ok=True, outcome=apply_worker.RUNNING_OUTCOME)
        if action == "settle_interrupted_move" and not state.get("settlement"):
            return self._settle(store, run_id, state)  # rejects the call
        if action != apply_worker.CONTINUE_ACTION:
            return self._dispatch_apply(store, run_id, action)
        if state.get("inFlight") or state.get("settlement"):
            code = "relocate_apply_interrupted" if state.get("inFlight") else "relocate_apply_settlement_required"
            return self._reject_call(run, "relocate_apply_action_rejected", Diagnostic(
                code=code, severity=DiagnosticSeverity.ERROR,
                message="an earlier call was interrupted; follow nextActions before continuing",
                details={"runId": run_id, "inFlight": state.get("inFlight"), "settlement": state.get("settlement")},
            ))
        return self._dispatch_apply(store, run_id, action)

    def _adopt_legacy_apply(self, store: WorkflowStore, run_id: str) -> None:
        """Bring a run whose apply died before chunked state existed under chunked control.

        Its receipt logs become chunks of the whole internal plan, so the first plan row
        without a receipt is the one that may have been mid-move: reconcile inspects it.
        """
        run = store.read_run(run_id)
        run_dir = store.run_dir(run_id)
        logs = chunked_apply.legacy_interrupted_logs(run, run_dir)
        internal = Path(run.artifacts["relocate_internal_move_plan"].path)
        header = json.loads(logs[0].read_text(encoding="utf-8-sig").splitlines()[0]).get("_meta") or {}
        now = now_iso()
        chunks = [{
            "index": n, "localPlan": str(internal), "localLog": str(log), "log": path_for_powershell(log),
            "rows": len(chunked_apply.read_plan_rows(internal)), "startedAt": now, "dbUpdated": False,
            "adoptedLegacy": True,
        } for n, log in enumerate(logs, start=1)]
        store.transition_run(run_id, WorkflowPhase.APPLYING)
        chunked_apply.save_state(run_dir, {
            "version": 1, "startedAt": now, "adoptedLegacy": True,
            "planArtifactId": next(a for a in reversed(run.artifact_ids) if run.artifacts[a].type == "relocate_plan"),
            "internalPlan": str(internal), "onDstExists": str(header.get("on_dst_exists") or "error"),
            "db": str(local_path_from_any(str(run.config_snapshot.get("db") or ""))),
            "chunks": chunks,
            "inFlight": {"chunk": chunks[-1]["index"], "candidateSrc": None, "since": now},
            "settlement": None, "dbSummaries": [],
        }, now)
        self._persist_diagnostic(store, run_id, Diagnostic(
            code="relocate_apply_legacy_adopted", severity=DiagnosticSeverity.INFO,
            message="adopted receipt logs of an apply interrupted before chunked execution",
            details={"logs": [c["log"] for c in chunks]}))

    def _settle_probe(self, scripts_win: str, row: dict[str, Any], mode: str) -> dict[str, Any]:
        return self._powershell()(
            scripts_win + r"\settle_interrupted_move.ps1",
            ["-Src", str(row["src"]), "-Dst", str(row["dst"]), "-Mode", mode],
        )

    def _record_receipt(self, run_dir: Path, state: dict[str, Any], row: dict[str, Any], kind: str) -> None:
        """Receipt for a move we proved happened; DB recording happens on the next flush."""
        if "bundle_version" in row:
            raise ValueError("interrupted_bundle_requires_member_reconciliation")
        index = len(state["chunks"]) + 1
        plan_p = run_dir / "apply" / "chunks" / f"chunk_{index:04d}_plan.jsonl"
        log_p = run_dir / "apply" / "receipts" / f"chunk_{index:04d}.jsonl"
        plan_p.parent.mkdir(parents=True, exist_ok=True)
        log_p.parent.mkdir(parents=True, exist_ok=True)
        plan_p.write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
        receipt = {"op": "move", "ts": now_iso(), "path_id": row.get("path_id"), "src": row["src"],
                   "dst": row["dst"], "file_id": row.get("file_id"), "ok": True, "reconciled": kind}
        log_p.write_text(json.dumps({"_meta": {"kind": "move_apply", "reconciled": kind}}) + "\n"
                         + json.dumps(receipt, ensure_ascii=False) + "\n", encoding="utf-8")
        state["chunks"].append({"index": index, "localPlan": str(plan_p), "localLog": str(log_p),
                                "log": path_for_powershell(log_p), "rows": 1, "startedAt": now_iso(),
                                "finishedAt": now_iso(), "dbUpdated": False, "reconciled": kind})

    def _bundle_recovery(self, store, run_id, state, row, mode):
        """Bind native recovery to the checksum-owned plan and durable exact intent."""
        run_dir, _, scripts_win = self._paths(store, run_id)
        run = store.read_run(run_id)
        artifact = run.artifacts["relocate_internal_move_plan"]
        internal = Path(artifact.path)
        if (internal.resolve() != (run_dir / "apply/relocate_internal_move_plan.jsonl").resolve()
                or Path(state["internalPlan"]).resolve() != internal.resolve()
                or internal.is_symlink()
                or sha256_file(internal) != artifact.sha256):
            raise ValueError("bundle_recovery_owned_plan_mismatch")
        owned = chunked_apply.read_plan_rows(internal)
        if sum(r == row for r in owned) != 1:
            raise ValueError("bundle_recovery_row_mismatch")
        index = (state.get("inFlight") or state.get("settlement", {})).get("chunk")
        chunk = next(c for c in state["chunks"] if c["index"] == index)
        plan, log = Path(chunk["localPlan"]), Path(chunk["localLog"])
        if (plan != run_dir / "apply/chunks" / f"chunk_{index:04d}_plan.jsonl"
                or log != run_dir / "apply/receipts" / f"chunk_{index:04d}.jsonl"
                or plan.is_symlink() or log.is_symlink()
                or any(r not in owned for r in chunked_apply.read_plan_rows(plan))):
            raise ValueError("bundle_recovery_chunk_mismatch")
        # The effective DB is persisted by apply(), which supports an explicit
        # DB override. Continue/flush use that same durable state, not the dryrun
        # snapshot. Custody validation precedes all DB writes.
        if not isinstance(state.get("db"), str) or not state["db"].strip():
            raise ValueError("bundle_recovery_effective_db_missing")
        if mode == "validate":
            return {"ok": True, "state": "owned"}
        # Strict parsing: a torn intent is not authority to delete a file.
        log_exists = log.exists()
        if not log_exists and mode != "inspect":
            raise ValueError("bundle_recovery_missing_intent")
        records = ([json.loads(l) for l in log.read_text(encoding="utf-8-sig").splitlines() if l.strip()]
                   if log_exists else [])
        intents = [r for r in records if r.get("op") == "move_bundle_intent" and r.get("src") == row["src"]]
        effective = row
        policy = state.get("onDstExists", "error")
        # Apply may explicitly override the dry-run default. The mover header
        # records that actual apply policy; never infer permission from a suffix.
        headers = [r["_meta"] for r in records if (r.get("_meta") or {}).get("kind") == "move_apply"]
        authorized_policy = headers[0].get("on_dst_exists") if len(headers) == 1 else run.config_snapshot.get("onDstExists", "error")
        # No log can prove deletion. Read-only inspection may only establish
        # all-source/absent-destination and return control to the original apply.
        if not log_exists:
            authorized_policy = policy
        if len(headers) > 1 or policy not in {"error", "rename_suffix"} or policy != authorized_policy:
            raise ValueError("bundle_recovery_collision_policy_mismatch")
        if len(intents) == 1 and intents[0].get("dst") != row["dst"]:
            import re
            from video_pipeline.domain.companion_bundle import companion_paths
            destination = PureWindowsPath(row["dst"])
            prefix = str(destination.with_suffix(""))
            match = re.fullmatch(re.escape(prefix) + r"__dup([1-9][0-9]{0,4})" + re.escape(destination.suffix), str(intents[0].get("dst")))
            if policy != "rename_suffix" or not match or int(match[1]) > 10000:
                raise ValueError("bundle_recovery_suffix_not_authorized")
            resolved = intents[0]["dst"]
            destinations = {"video": resolved, **companion_paths(resolved)}
            effective = {**row, "dst": resolved,
                         "members": [{**m, "dst": destinations[m["kind"]]} for m in row["members"]]}

        def members_by_kind(members):
            if not isinstance(members, list) or any(not isinstance(m, dict) or not isinstance(m.get("kind"), str) for m in members):
                raise ValueError("bundle_recovery_invalid_members")
            from video_pipeline.domain.companion_bundle import _signature_ticks
            # ConvertFrom-Json/ConvertTo-Json can change only the UTC offset.
            # Compare the instant at NTFS 100ns precision, retaining every other
            # signature field (including the original mtime_ns) exactly.
            indexed = {}
            for member in members:
                signature = dict(member["precondition"])
                signature["mtime_utc"] = _signature_ticks({"mtime_utc": signature["mtime_utc"]})
                indexed[member["kind"]] = {**member, "precondition": signature}
            if len(indexed) != len(members):
                raise ValueError("bundle_recovery_duplicate_member")
            return indexed

        if (len(intents) > 1
                or any(r.get(k) != effective.get(k) for r in intents for k in ("src", "dst", "path_id"))
                or any(members_by_kind(r.get("members")) != members_by_kind(effective.get("members")) for r in intents)):
            raise ValueError("bundle_recovery_intent_mismatch")
        result = self._powershell()(scripts_win + r"\reconcile_move_bundle.ps1", [
            "-PlanJsonl", path_for_powershell(plan), "-LogJsonl", path_for_powershell(log),
            "-PlanSha256", sha256_file(plan), "-LogSha256", sha256_file(log) if log_exists else "absent",
            "-Src", row["src"], "-Mode", mode,
            "-OnDstExists", policy, "-ResolvedDst", effective["dst"]])
        if result.get("ok") is not True or result.get("state") not in {"not_started", "ready", "complete"}:
            raise ValueError("bundle_recovery_native_blocked: " + str(result))
        if mode == "finalize":
            if result["state"] != "complete":
                raise ValueError("bundle_recovery_incomplete")
            chunk["dbUpdated"] = False
        return result

    def _reconcile(self, store: WorkflowStore, run_id: str, state: dict[str, Any]) -> WorkflowResult:
        run_dir, _ops, scripts_win = self._paths(store, run_id)
        try:
            bundle_info = None
            in_flight = state.get("inFlight")
            candidate = chunked_apply.candidate_row(state, int(in_flight["chunk"])) if in_flight else None
            if candidate is not None and "bundle_version" in candidate:
                self._bundle_recovery(store, run_id, state, candidate, "validate")
            self._flush_db(run_dir, state)
            if candidate is not None and "bundle_version" in candidate:
                bundle_info = self._bundle_recovery(store, run_id, state, candidate, "inspect")
            in_flight = state.get("inFlight")
            if state.get("settlement"):
                return self._apply_result(store, run_id, ok=True, outcome="relocate_apply_settlement_required")
            resolution: dict[str, Any] = {"state": "no_interrupted_move"}
            if in_flight:
                row = chunked_apply.candidate_row(state, int(in_flight["chunk"]))
                if row is not None:
                    if "bundle_version" in row:
                        info = bundle_info
                        if info["state"] != "not_started":
                            state["settlement"] = {"proposal": "finalize_bundle", "row": row,
                                                   "chunk": in_flight["chunk"], "since": now_iso()}
                        state["inFlight"] = None
                        chunked_apply.save_state(run_dir, state, now_iso())
                        return self._apply_result(store, run_id, ok=True, outcome=(
                            "relocate_apply_settlement_required" if state.get("settlement") else "relocate_apply_reconciled"))
                    info = self._settle_probe(scripts_win, row, "inspect")
                    src_x, dst_x = bool(info.get("source_exists")), bool(info.get("destination_exists"))
                    expected = (row.get("precondition") or {}).get("size_bytes")
                    resolution = {"src": row["src"], "dst": row["dst"], "info": info}
                    if src_x and not dst_x:
                        resolution["state"] = "not_started"
                    elif dst_x and not src_x and (expected is None or int(info.get("destination_size") or -1) == int(expected)):
                        resolution["state"] = "moved_unrecorded"
                        self._record_receipt(run_dir, state, row, "moved_unrecorded")
                    elif src_x and dst_x:
                        resolution["state"] = "copy_complete_source_remaining" if info.get("identical") else "partial_copy"
                        state["settlement"] = {
                            "proposal": "finalize" if info.get("identical") else "discard",
                            "row": row, "info": info, "since": now_iso(),
                        }
                    else:
                        resolution["state"] = "unresolvable"
                        self._persist_diagnostic(store, run_id, Diagnostic(
                            code="relocate_apply_reconcile_unresolvable", severity=DiagnosticSeverity.ERROR,
                            message="interrupted move left neither a usable source nor a verified destination",
                            details=resolution))
                        chunked_apply.save_state(run_dir, state, now_iso())
                        return self._apply_result(store, run_id, ok=False, outcome="relocate_apply_reconcile_blocked")
                state["inFlight"] = None
            state["lastReconcile"] = {**resolution, "at": now_iso()}
            chunked_apply.save_state(run_dir, state, now_iso())
            self._flush_db(run_dir, state)
        except Exception as exc:
            self._persist_diagnostic(store, run_id, Diagnostic(
                code="relocate_apply_reconcile_failed", severity=DiagnosticSeverity.ERROR,
                message=str(exc), details={"exceptionType": type(exc).__name__}))
            return self._apply_result(store, run_id, ok=False, outcome="relocate_apply_reconcile_failed")
        self._persist_diagnostic(store, run_id, Diagnostic(
            code="relocate_apply_reconciled", severity=DiagnosticSeverity.INFO,
            message=f"reconciled interrupted apply: {resolution['state']}",
            details={k: v for k, v in resolution.items() if k != "info"}))
        outcome = "relocate_apply_settlement_required" if state.get("settlement") else "relocate_apply_reconciled"
        return self._apply_result(store, run_id, ok=True, outcome=outcome)

    def _settle(self, store: WorkflowStore, run_id: str, state: dict[str, Any]) -> WorkflowResult:
        run_dir, _ops, scripts_win = self._paths(store, run_id)
        settlement = state.get("settlement")
        if not settlement:
            return self._reject_call(store.read_run(run_id), "relocate_apply_action_rejected", Diagnostic(
                code="relocate_apply_nothing_to_settle", severity=DiagnosticSeverity.ERROR,
                message="no interrupted move awaits settlement", details={"runId": run_id}))
        try:
            row, mode = settlement["row"], settlement["proposal"]
            if mode == "finalize_bundle":
                done = self._bundle_recovery(store, run_id, state, row, "finalize")
            else:
                done = self._settle_probe(scripts_win, row, mode)  # re-verifies before deleting
            if mode == "finalize":
                self._record_receipt(run_dir, state, row, "settled_finalize")
            state["settlement"] = None
            state["lastReconcile"] = {"state": f"settled_{mode}", "src": row["src"], "dst": row["dst"], "at": now_iso()}
            chunked_apply.save_state(run_dir, state, now_iso())
            self._flush_db(run_dir, state)
        except Exception as exc:
            self._persist_diagnostic(store, run_id, Diagnostic(
                code="relocate_apply_settle_failed", severity=DiagnosticSeverity.ERROR,
                message=str(exc), details={"exceptionType": type(exc).__name__}))
            return self._apply_result(store, run_id, ok=False, outcome="relocate_apply_settle_failed")
        self._persist_diagnostic(store, run_id, Diagnostic(
            code="relocate_apply_settled", severity=DiagnosticSeverity.INFO,
            message=f"settled interrupted move by {mode}",
            details={"mode": mode, "src": row["src"], "dst": row["dst"], "action": done.get("action")}))
        return self._apply_result(store, run_id, ok=True, outcome="relocate_apply_settled")

    @staticmethod
    def _planner_args(config: RelocateDryRunConfig, db_path: str) -> list[str]:
        """Read-only planner arguments (never ``--apply``)."""
        args = [
            "--db",
            db_path,
            "--windows-ops-root",
            config.windows_ops_root,
            "--dest-root",
            canonicalize_windows_path(config.dest_root),
            "--allow-needs-review",
            str(bool(config.allow_needs_review)).lower(),
            "--allow-unreviewed-metadata",
            str(bool(config.allow_unreviewed_metadata)).lower(),
            "--queue-missing-metadata",
            str(bool(config.queue_missing_metadata)).lower(),
            "--write-metadata-queue-on-dry-run",
            str(bool(config.write_metadata_queue_on_dry_run)).lower(),
            "--scan-error-policy",
            str(config.scan_error_policy),
            "--scan-retry-count",
            str(int(config.scan_retry_count)),
            "--on-dst-exists",
            str(config.on_dst_exists),
            "--skip-suspicious-title-check",
            str(bool(config.skip_suspicious_title_check)).lower(),
        ]
        if config.ts_root:
            args.extend(["--ts-root", config.ts_root])
        if config.roots:
            args.extend(["--roots-json", json.dumps(list(config.roots), ensure_ascii=False)])
        elif config.roots_file_path:
            args.extend(["--roots-file-path", config.roots_file_path])
        if config.extensions:
            args.extend(["--extensions-json", json.dumps(list(config.extensions), ensure_ascii=False)])
        if config.limit:
            args.extend(["--limit", str(int(config.limit))])
        if config.scan_error_threshold:
            args.extend(["--scan-error-threshold", str(int(config.scan_error_threshold))])
        if config.drive_routes:
            args.extend(["--drive-routes", config.drive_routes])
        if config.program_titles:
            args.extend(["--program-titles-json", json.dumps(config.program_titles, ensure_ascii=False)])

        return args

    def _run_scoped_planner(self, config, db_path, run_dir, scope):
        args = self._planner_args(config, db_path)
        script = self.py_root / "relocate_existing_files.py"
        if not scope:
            raw = self.python_runner(script, args, str(self.py_root))
        else:
            # A file rather than argv: reviewed queues can contain thousands of paths.
            with TemporaryDirectory(prefix="scope-", dir=run_dir) as directory:
                path = Path(directory) / "scope.json"
                write_json(path, scope)
                raw = self.python_runner(script, [*args, "--metadata-scope-file", str(path)], str(self.py_root))
        summary = parse_last_json_object_line(raw)
        if not summary:
            raise RuntimeError("relocate_existing_files.py did not emit a JSON summary")
        if scope:
            if summary.get("ok") is not True or not summary.get("planPath"):
                raise ValueError("partitioned planner did not return a successful preview")
            relocate_metadata_scope.check_output(scope, list(iter_jsonl(local_path_from_any(summary["planPath"]))))
            if summary.get("metadataQueuePath"):
                relocate_metadata_scope.check_output(scope,
                    list(iter_jsonl(local_path_from_any(summary["metadataQueuePath"]))), queue=True)
        return summary

    def _dry_run_existing(
        self,
        run_id: str,
        config: RelocateDryRunConfig,
        store: WorkflowStore,
        db_path: str,
    ) -> WorkflowResult:
        run_dir = store.run_dir(run_id)
        plan_dir = run_dir / "plan"
        metadata_dir = run_dir / "metadata"
        logs_dir = run_dir / "logs"
        run = store.read_run(run_id)
        diagnostics_id = next_artifact_id(run, "relocate_diagnostics")
        diagnostics_suffix = "" if diagnostics_id == "relocate_diagnostics" else diagnostics_id.removeprefix("relocate_diagnostics")
        summary_path = logs_dir / f"relocate_summary{diagnostics_suffix}.json"

        scope = relocate_metadata_scope.resolve_scope(run, run_dir)
        if scope and any(g.requires_human_review and g.type != PLACED_REVIEW_GATE_TYPE
                         and g.status in {"open", "rejected"} for g in run.review_gates.values()):
            raise ValueError("a metadata partition cannot clear an unresolved review gate")
        summary = self._run_scoped_planner(config, db_path, run_dir, scope)
        write_json(summary_path, summary)
        diagnostics_artifact = store.register_artifact(
            run_id,
            artifact_type="relocate_diagnostics",
            path=summary_path,
            producer="relocate_existing_files.py",
            artifact_id=diagnostics_id,
            metadata={"summary": summary},
        )

        plan_artifact: ArtifactRef | None = None
        plan_path_raw = summary.get("planPath")
        if isinstance(plan_path_raw, str) and plan_path_raw:
            plan_source = local_path_from_any(plan_path_raw)
            run = store.read_run(run_id)
            plan_id = next_artifact_id(run, "relocate_plan")
            plan_target = plan_dir / f"{plan_id}.jsonl"
            if plan_source.resolve() != plan_target.resolve():
                shutil.copyfile(plan_source, plan_target)
            plan_artifact = store.register_artifact(
                run_id,
                artifact_type="relocate_plan",
                path=plan_target,
                producer="relocate_existing_files.py",
                artifact_id=plan_id,
                input_artifact_ids=[diagnostics_artifact.id],
                metadata={"summary": summary, **({"metadataScopeHistory": scope["history"]} if scope else {})},
            )

        queue_artifact: ArtifactRef | None = None
        queue_path_raw = summary.get("metadataQueuePath")
        if isinstance(queue_path_raw, str) and queue_path_raw:
            queue_source = local_path_from_any(queue_path_raw)
            run = store.read_run(run_id)
            queue_id = next_artifact_id(run, "relocate_metadata_queue")
            queue_target = metadata_dir / f"{queue_id}.jsonl"
            if queue_source.resolve() != queue_target.resolve():
                shutil.copyfile(queue_source, queue_target)
            queue_artifact = store.register_artifact(
                run_id,
                artifact_type="relocate_metadata_queue",
                path=queue_target,
                producer="relocate_existing_files.py",
                artifact_id=queue_id,
                input_artifact_ids=[diagnostics_artifact.id],
                metadata={"summary": summary},
            )

        self._append_summary_diagnostics(store, run_id, summary)

        if summary.get("routingInventoryPath"):
            run = store.read_run(run_id)
            inventory_id = next_artifact_id(run, "relocate_routing_inventory")
            inventory_target = plan_dir / f"{inventory_id}.json"
            shutil.copyfile(local_path_from_any(summary["routingInventoryPath"]), inventory_target)
            store.register_artifact(run_id, artifact_type="relocate_routing_inventory", path=inventory_target,
                                    producer="relocate_existing_files.py", artifact_id=inventory_id,
                                    input_artifact_ids=[diagnostics_artifact.id])

        if scope and plan_artifact:
            self._persist_diagnostic(store, run_id, Diagnostic(
                code="accepted_replan_planned", severity=DiagnosticSeverity.INFO,
                message="Scoped preview recorded; no physical move authorized.",
                details={"at": now_iso(), "artifactId": plan_artifact.id, "sha256": plan_artifact.sha256}))

        planned_moves = int(summary.get("plannedMoves") or 0)
        already_correct = int(summary.get("alreadyCorrect") or 0)
        metadata_queue_count = int(summary.get("metadataQueuePlannedCount") or 0)
        metadata_missing = int(summary.get("metadataMissingSkipped") or 0)
        missing_genre = int(summary.get("missingGenreSkipped") or 0)
        suspicious = int(summary.get("suspiciousProgramTitleSkipped") or 0)
        needs_review = int(summary.get("needsReviewSkipped") or 0)
        unreviewed = int(summary.get("unreviewedMetadataSkipped") or 0)
        unregistered = int(summary.get("unregisteredSkipped") or 0)
        has_metadata_gap = metadata_queue_count > 0 or metadata_missing > 0 or missing_genre > 0 or unreviewed > 0
        has_review_blocker = suspicious > 0 or needs_review > 0 or unreviewed > 0

        if unregistered > 0:
            self._advance_to_phase(store, run_id, WorkflowPhase.REVIEW_REQUIRED)
            return self._result(
                ok=False,
                store=store,
                run_id=run_id,
                phase=WorkflowPhase.REVIEW_REQUIRED,
                outcome="relocate_registration_required",
                next_actions=[
                    NextAction(
                        action="register_unregistered",
                        label="Register untracked files without moving them",
                        tool="video_pipeline_resume",
                        params={
                            "runId": run_id,
                            "artifactIds": [diagnostics_artifact.id],
                            "resumeAction": "register_unregistered",
                        },
                        requires_human_input=False,
                    )
                ],
            )

        # A partial plan does not clear metadata blockers for the remaining files.
        if planned_moves > 0 and plan_artifact is not None and not has_metadata_gap and not has_review_blocker:
            self._approve_blocking_metadata_gates(store, run_id, "relocate_metadata_recheck_plan_ready")
            self._advance_to_phase(store, run_id, WorkflowPhase.PLAN_READY)
            return self._result(
                ok=True,
                store=store,
                run_id=run_id,
                phase=WorkflowPhase.PLAN_READY,
                outcome="relocate_plan_ready",
                next_actions=[
                    NextAction(
                        action="review_plan",
                        label="Review relocate move plan",
                        tool="video_pipeline_resume",
                        params={
                            "runId": run_id,
                            "artifactId": plan_artifact.id,
                            "resumeAction": "apply_relocate_move_plan",
                        },
                        requires_human_input=True,
                    ),
                    planned_metadata_action(run_id, plan_artifact.id),
                    *subset_plan_actions(store.read_run(run_id), plan_artifact),
                ],
            )

        if has_metadata_gap or metadata_queue_count > 0:
            artifact_ids = [queue_artifact.id] if queue_artifact is not None else [diagnostics_artifact.id]
            if has_review_blocker:
                self._ensure_review_gate(
                    store,
                    run_id,
                    gate_type="relocate_metadata_review",
                    artifact_ids=artifact_ids,
                    gate_id="relocate_metadata_review",
                )
            self._advance_to_phase(store, run_id, WorkflowPhase.REVIEW_REQUIRED)
            return self._result(
                ok=False,
                store=store,
                run_id=run_id,
                phase=WorkflowPhase.REVIEW_REQUIRED,
                outcome="relocate_metadata_preparation_required",
                next_actions=[
                    NextAction(
                        action="prepare_relocate_metadata",
                        label="Prepare missing or blocked relocate metadata",
                        tool="video_pipeline_resume",
                        params={
                            "runId": run_id,
                            "artifactIds": artifact_ids,
                            "resumeAction": "prepare_relocate_metadata",
                        },
                        requires_human_input=has_review_blocker,
                    ),
                    *(subset_plan_actions(store.read_run(run_id), plan_artifact) if plan_artifact else []),
                ],
            )

        if has_review_blocker:
            gate = self._ensure_review_gate(
                store,
                run_id,
                gate_type="relocate_metadata_review",
                artifact_ids=[diagnostics_artifact.id],
                gate_id="relocate_metadata_review",
            )
            self._advance_to_phase(store, run_id, WorkflowPhase.REVIEW_REQUIRED)
            return self._result(
                ok=False,
                store=store,
                run_id=run_id,
                phase=WorkflowPhase.REVIEW_REQUIRED,
                outcome="relocate_review_required",
                next_actions=[
                    NextAction(
                        action="review_relocate_metadata",
                        label="Review blocked relocate metadata",
                        tool="video_pipeline_resume",
                        params={
                            "runId": run_id,
                            "gateId": gate.id,
                            "artifactIds": [diagnostics_artifact.id],
                            "resumeAction": "review_relocate_metadata",
                        },
                        requires_human_input=True,
                    )
                ],
            )

        if already_correct > 0 and planned_moves == 0:
            self._approve_blocking_metadata_gates(store, run_id, "relocate_metadata_recheck_complete")
            self._advance_to_phase(store, run_id, WorkflowPhase.COMPLETE)
            return self._result(
                ok=True,
                store=store,
                run_id=run_id,
                phase=WorkflowPhase.COMPLETE,
                outcome="relocate_already_correct",
            )

        self._approve_blocking_metadata_gates(store, run_id, "relocate_metadata_recheck_complete")
        self._advance_to_phase(store, run_id, WorkflowPhase.COMPLETE)
        return self._result(
            ok=True,
            store=store,
            run_id=run_id,
            phase=WorkflowPhase.COMPLETE,
            outcome="relocate_no_action_needed",
        )

    def _resume_register_unregistered(
        self,
        store: WorkflowStore,
        run_id: str,
    ) -> WorkflowResult:
        run = store.read_run(run_id)
        if run.flow != WorkflowFlow.RELOCATE.value:
            return self._block_apply(
                store,
                run_id,
                "relocate_registration_wrong_flow",
                Diagnostic(
                    code="relocate_registration_wrong_flow",
                    severity=DiagnosticSeverity.ERROR,
                    message=f"run is not a relocate workflow: {run.flow}",
                    details={"runId": run_id, "flow": run.flow},
                ),
            )
        if relocate_metadata_scope.resolve_scope(run, store.run_dir(run_id)):
            return self._reject_call(run, "relocate_registration_rejected", Diagnostic(
                code="relocate_metadata_partition_registered", severity=DiagnosticSeverity.ERROR,
                message="partitioned replans are bound to already registered paths"))
        cfg = self._config_from_run(run)
        args = [
            "--db", str(local_path_from_any(cfg.db)),
            "--windows-ops-root", cfg.windows_ops_root,
            "--dest-root", canonicalize_windows_path(cfg.dest_root),
            "--register-unregistered-only",
            "--allow-needs-review", str(bool(cfg.allow_needs_review)).lower(),
            "--allow-unreviewed-metadata", str(bool(cfg.allow_unreviewed_metadata)).lower(),
            "--queue-missing-metadata", str(bool(cfg.queue_missing_metadata)).lower(),
            "--write-metadata-queue-on-dry-run", str(bool(cfg.write_metadata_queue_on_dry_run)).lower(),
            "--scan-error-policy", cfg.scan_error_policy,
            "--scan-retry-count", str(cfg.scan_retry_count),
            "--on-dst-exists", cfg.on_dst_exists,
            "--skip-suspicious-title-check", str(bool(cfg.skip_suspicious_title_check)).lower(),
        ]
        if cfg.ts_root:
            args.extend(["--ts-root", cfg.ts_root])
        if cfg.roots:
            args.extend(["--roots-json", json.dumps(cfg.roots, ensure_ascii=False)])
        elif cfg.roots_file_path:
            args.extend(["--roots-file-path", cfg.roots_file_path])
        if cfg.extensions:
            args.extend(["--extensions-json", json.dumps(cfg.extensions, ensure_ascii=False)])
        if cfg.limit:
            args.extend(["--limit", str(cfg.limit)])
        if cfg.scan_error_threshold:
            args.extend(["--scan-error-threshold", str(cfg.scan_error_threshold)])
        if cfg.drive_routes:
            args.extend(["--drive-routes", cfg.drive_routes])
        if cfg.program_titles:
            args.extend(["--program-titles-json", json.dumps(cfg.program_titles, ensure_ascii=False)])

        raw = self.python_runner(self.py_root / "relocate_existing_files.py", args, str(self.py_root))
        summary = parse_last_json_object_line(raw)
        if not summary or summary.get("ok") is not True:
            return self._block_apply(
                store,
                run_id,
                "relocate_registration_failed",
                Diagnostic(
                    code="relocate_registration_failed",
                    severity=DiagnosticSeverity.ERROR,
                    message="failed to register untracked relocate paths",
                    details={"runId": run_id, "summary": summary},
                ),
            )
        linked = int(summary.get("externalMovesLinked") or 0)
        ambiguous = int(summary.get("externalMoveReviewCount") or 0)
        if linked:
            self._persist_diagnostic(store, run_id, Diagnostic(
                code="external_moves_linked", severity=DiagnosticSeverity.INFO,
                message=f"{linked} externally moved recording(s) kept their identity and accepted metadata",
                details={"count": linked, "files": summary.get("externalMoves") or []}))
        if ambiguous:
            self._persist_diagnostic(store, run_id, Diagnostic(
                code="external_move_ambiguous", severity=DiagnosticSeverity.WARNING,
                message=f"{ambiguous} file(s) may be moved recordings but were not merged; "
                        "compare the listed candidates while reviewing their metadata",
                details={"count": ambiguous, "files": summary.get("externalMoveReviews") or []}))
        return self._dry_run_existing(
            run_id,
            cfg,
            store,
            str(local_path_from_any(cfg.db)),
        )

    def _validate_apply_plan(self, store: WorkflowStore, run_id: str, artifact_id: str) -> ArtifactRef:
        run = store.read_run(run_id)
        if run.flow != WorkflowFlow.RELOCATE.value:
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_wrong_flow",
                severity=DiagnosticSeverity.ERROR,
                message=f"run is not a relocate workflow: {run.flow}",
                details={"runId": run_id, "flow": run.flow},
            ))
        if run.phase == WorkflowPhase.APPLYING.value or (
            run.phase == WorkflowPhase.PLAN_READY.value and "relocate_internal_move_plan" in run.artifacts
        ):
            # A plan_ready run that already has an internal plan began applying (e.g. a call that died
            # before chunked state existed). Re-applying would collide with its artifacts.
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_already_started",
                severity=DiagnosticSeverity.ERROR,
                message="relocate apply already started for this run; use continue_relocate_apply "
                        "or reconcile_relocate_apply from nextActions instead of applying again",
                details={"runId": run_id, "phase": run.phase},
            ))
        if run.phase != WorkflowPhase.PLAN_READY.value:
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_wrong_phase",
                severity=DiagnosticSeverity.ERROR,
                message=f"relocate apply requires phase plan_ready, got {run.phase}",
                details={"runId": run_id, "phase": run.phase},
            ))
        blocking_gates = [
            gate
            for gate in run.review_gates.values()
            if gate.requires_human_review
            and gate.status in {ReviewGateStatus.OPEN.value, ReviewGateStatus.REJECTED.value}
            # Placed-metadata review covers only already_correct rows, which apply never moves.
            and gate.type != PLACED_REVIEW_GATE_TYPE
        ]
        if blocking_gates:
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_review_gate_blocked",
                severity=DiagnosticSeverity.ERROR,
                message="relocate apply is blocked by unresolved or rejected review gates",
                details={
                    "runId": run_id,
                    "blockingGateIds": [gate.id for gate in blocking_gates],
                    "blockingGateStatuses": {gate.id: gate.status for gate in blocking_gates},
                },
            ))
        return self._validate_owned_plan_artifact(store, run_id, artifact_id)

    def _validate_owned_plan_artifact(self, store: WorkflowStore, run_id: str, artifact_id: str) -> ArtifactRef:
        """Shared ownership/current/checksum checks, not physical authorization."""
        run = store.read_run(run_id)
        plan_artifact = run.artifacts.get(artifact_id)
        if plan_artifact is None:
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_plan_not_in_run",
                severity=DiagnosticSeverity.ERROR,
                message=f"relocate plan artifact does not belong to run {run_id}: {artifact_id}",
                details={"runId": run_id, "artifactId": artifact_id},
            ))
        if plan_artifact.type != "relocate_plan":
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_invalid_artifact_type",
                severity=DiagnosticSeverity.ERROR,
                message=f"artifact is not a relocate plan: {plan_artifact.type}",
                details={"runId": run_id, "artifactId": artifact_id, "artifactType": plan_artifact.type},
            ))
        if plan_artifact.status != ArtifactStatus.AVAILABLE.value:
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_plan_not_available",
                severity=DiagnosticSeverity.ERROR,
                message=f"relocate plan artifact is not available: {plan_artifact.status}",
                details={"runId": run_id, "artifactId": artifact_id, "artifactStatus": plan_artifact.status},
            ))
        plan_artifact_ids = [
            aid
            for aid in run.artifact_ids
            if aid in run.artifacts and run.artifacts[aid].type == "relocate_plan"
        ]
        if not plan_artifact_ids or plan_artifact_ids[-1] != artifact_id:
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_plan_not_current",
                severity=DiagnosticSeverity.ERROR,
                message=f"relocate plan artifact is not current for run {run_id}: {artifact_id}",
                details={
                    "runId": run_id,
                    "artifactId": artifact_id,
                    "currentArtifactId": plan_artifact_ids[-1] if plan_artifact_ids else None,
                },
            ))
        plan_path = Path(plan_artifact.path)
        if not plan_path.exists():
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_plan_missing",
                severity=DiagnosticSeverity.ERROR,
                message=f"relocate plan artifact file is missing: {plan_path}",
                details={"runId": run_id, "artifactId": artifact_id, "path": str(plan_path)},
            ))
        current_sha = sha256_file(plan_path)
        if current_sha != plan_artifact.sha256:
            raise RelocateApplyRejected(Diagnostic(
                code="relocate_apply_plan_checksum_mismatch",
                severity=DiagnosticSeverity.ERROR,
                message=f"relocate plan artifact checksum changed: {plan_path}",
                details={
                    "runId": run_id,
                    "artifactId": artifact_id,
                    "path": str(plan_path),
                    "expectedSha256": plan_artifact.sha256,
                    "actualSha256": current_sha,
                },
            ))
        scope = relocate_metadata_scope.resolve_scope(run, store.run_dir(run_id))
        if scope:
            if plan_artifact.metadata.get("metadataScopeHistory") != scope["history"]:
                raise ValueError("plan predates the approved metadata partition")
            relocate_metadata_scope.check_output(scope, list(iter_jsonl(plan_path)),
                subset=bool(plan_artifact.metadata.get("subsetSelection")))
        selection = plan_artifact.metadata.get("subsetSelection")
        if selection:
            from video_pipeline.workflows.relocate_subset import partition_plan
            parent = run.artifacts.get(selection.get("parentArtifactId"))
            if (not parent or parent.type != "relocate_plan" or parent.metadata.get("subsetSelection")
                    or not Path(parent.path).resolve().is_relative_to(store.run_dir(run_id).resolve())
                    or sha256_file(Path(parent.path)) != selection.get("parentSha256")
                    or parent.sha256 != selection.get("parentSha256")
                    or plan_artifact.input_artifact_ids != [parent.id]):
                raise ValueError("subset parent ownership/checksum changed")
            expected = partition_plan(read_jsonl_rows(Path(parent.path)),
                selection.get("selectedPathIds"), selection.get("heldPathIds"))
            if read_jsonl_rows(plan_path) != expected:
                raise ValueError("subset rows differ from immutable parent selection")
        return plan_artifact

    def _append_summary_diagnostics(self, store: WorkflowStore, run_id: str, summary: dict[str, Any]) -> None:
        diagnostics: list[Diagnostic] = []
        if int(summary.get("suspiciousProgramTitleSkipped") or 0) > 0:
            diagnostics.append(Diagnostic(
                code="relocate_suspicious_program_titles",
                severity=DiagnosticSeverity.WARNING,
                message="some relocate candidates have suspicious program titles",
                details={"suspiciousProgramTitleSkipped": int(summary.get("suspiciousProgramTitleSkipped") or 0)},
            ))
        if (int(summary.get("metadataMissingSkipped") or 0) > 0
                or int(summary.get("missingGenreSkipped") or 0) > 0
                or int(summary.get("metadataQueuePlannedCount") or 0) > 0):
            diagnostics.append(Diagnostic(
                code="relocate_metadata_preparation_required",
                severity=DiagnosticSeverity.INFO,
                message="metadata preparation is required before relocating some files",
                details={
                    "metadataMissingSkipped": int(summary.get("metadataMissingSkipped") or 0),
                    "missingGenreSkipped": int(summary.get("missingGenreSkipped") or 0),
                    "metadataQueuePlannedCount": int(summary.get("metadataQueuePlannedCount") or 0),
                },
            ))
        errors = summary.get("errors")
        if isinstance(errors, list) and errors:
            diagnostics.append(Diagnostic(
                code="relocate_summary_errors",
                severity=DiagnosticSeverity.ERROR,
                message="relocate_existing_files.py reported errors",
                details={"errors": errors},
            ))
        for diagnostic in diagnostics:
            self._append_diagnostic(store, run_id, diagnostic)

    def _append_diagnostic(self, store: WorkflowStore, run_id: str, diagnostic: Diagnostic) -> None:
        run = store.read_run(run_id)
        run.diagnostics.append(diagnostic)
        store.write_run(run)

    def _resume_metadata_action(self, store: WorkflowStore, run_id: str, action: str) -> WorkflowResult:
        try:
            run = store.read_run(run_id)
        except Exception as exc:
            return WorkflowResult(
                ok=False,
                run_id=run_id,
                flow=WorkflowFlow.RELOCATE,
                phase=WorkflowPhase.FAILED,
                outcome="relocate_resume_action_failed",
                diagnostics=[
                    Diagnostic(
                        code="relocate_resume_run_missing",
                        severity=DiagnosticSeverity.ERROR,
                        message=str(exc),
                        details={"exceptionType": type(exc).__name__, "action": action},
                    )
                ],
            )
        if run.flow != WorkflowFlow.RELOCATE.value:
            diagnostic = Diagnostic(
                code="relocate_resume_wrong_flow",
                severity=DiagnosticSeverity.ERROR,
                message=f"run is not a relocate workflow: {run.flow}",
                details={"runId": run_id, "flow": run.flow, "action": action},
            )
            return self._reject_call(run, "relocate_resume_action_rejected", diagnostic)
        if run.phase != WorkflowPhase.REVIEW_REQUIRED.value:
            diagnostic = Diagnostic(
                code="relocate_resume_wrong_phase",
                severity=DiagnosticSeverity.ERROR,
                message=f"relocate metadata resume requires phase review_required, got {run.phase}",
                details={"runId": run_id, "phase": run.phase, "action": action},
            )
            return self._reject_call(run, "relocate_resume_action_rejected", diagnostic)

        existing_review_gate = next(
            (
                gate
                for gate_id in reversed(run.review_gate_ids)
                if (gate := run.review_gates.get(gate_id)) is not None
                and gate.type == "metadata_review"
                and gate.status == ReviewGateStatus.OPEN.value
            ),
            None,
        )
        if existing_review_gate is not None:
            return self._metadata_review_result(store, run_id, existing_review_gate.id)

        queue_artifact = next(
            (
                run.artifacts[artifact_id]
                for artifact_id in reversed(run.artifact_ids)
                if artifact_id in run.artifacts
                and run.artifacts[artifact_id].type == "relocate_metadata_queue"
                and run.artifacts[artifact_id].status == ArtifactStatus.AVAILABLE.value
            ),
            None,
        )
        if queue_artifact is None:
            if action == "review_relocate_metadata":
                if not relocate_metadata_scope.resolve_scope(run, store.run_dir(run_id)):
                    self._approve_open_gates(
                        store, run_id, gate_type="relocate_metadata_review", action=action,
                    )
                rerun = store.read_run(run_id)
                cfg = self._config_from_run(rerun)
                result = self._dry_run_existing(
                    run_id,
                    cfg,
                    store,
                    str(local_path_from_any(str(rerun.config_snapshot.get("db") or ""))),
                )
                if result.outcome == "relocate_review_required":
                    result.outcome = "relocate_metadata_review_still_required"
                return result
            diagnostic = Diagnostic(
                code="relocate_metadata_queue_missing",
                severity=DiagnosticSeverity.ERROR,
                message="relocate metadata preparation requires a run-scoped metadata queue artifact",
                details={"runId": run_id, "action": action},
            )
            run.diagnostics.append(diagnostic)
            store.write_run(run)
            return self._result(
                ok=False,
                store=store,
                run_id=run_id,
                phase=run.phase,
                outcome="relocate_metadata_queue_missing",
            )

        try:
            return self._prepare_metadata_review(store, run_id, queue_artifact)
        except RelocateApplyRejected as exc:
            return self._reject_call(store.read_run(run_id), "planned_metadata_rejected", exc.diagnostic)
        except (ValueError, OSError, KeyError, TypeError, RuntimeError) as exc:
            return self._reject_call(store.read_run(run_id), "planned_metadata_rejected", Diagnostic(
                code="planned_metadata_rejected", severity=DiagnosticSeverity.ERROR, message=str(exc)))

    def _resume_planned_metadata(self, store: WorkflowStore, config: RelocateApplyConfig) -> WorkflowResult:
        """Reopen only owned planned candidates; no metadata or move acceptance."""
        run = store.read_run(config.run_id)
        try:
            action = available_planned_metadata_action(run)
            if action is None or action.params["artifactId"] != config.artifact_id:
                raise ValueError("planned metadata preparation is unavailable or already prepared")
            if chunked_apply.state_path(store.run_dir(config.run_id)).exists():
                raise ValueError("planned metadata preparation cannot follow a started apply")
            plan = self._validate_owned_plan_artifact(store, config.run_id, config.artifact_id)
            path = local_path_from_any(plan.path)
            if not path.resolve().is_relative_to(store.run_dir(config.run_id).resolve()):
                raise ValueError("planned metadata input escaped its run")
            rows = [row for row in iter_jsonl(path) if row.get("status") == "planned"]
            if not rows or any(not isinstance(row.get("path_id"), str) or not row["path_id"].strip()
                               or not isinstance(row.get("src"), str) or not row["src"].strip() for row in rows):
                raise ValueError("planned metadata review requires registered planned candidates")
            ids = [row["path_id"] for row in rows]
            if len(ids) != len(set(ids)):
                raise ValueError("planned metadata cohort has duplicate path identities")
            artifact_id = next_artifact_id(run, "relocate_metadata_queue")
            queue_path = store.run_dir(config.run_id) / "metadata" / f"{artifact_id}.jsonl"
            queue_path.parent.mkdir(parents=True, exist_ok=True)
            with queue_path.open("x", encoding="utf-8") as stream:
                for row in rows:
                    stream.write(json.dumps({"path_id": row["path_id"], "path": row["src"],
                        "name": PureWindowsPath(row["src"]).name,
                        "mtime_utc": (row.get("precondition") or {}).get("mtime_utc") or row.get("mtimeUtc")}, ensure_ascii=False) + "\n")
            queue = store.register_artifact(config.run_id, artifact_type="relocate_metadata_queue",
                path=queue_path, producer="RelocateWorkflowService.review_planned_metadata",
                artifact_id=artifact_id, input_artifact_ids=[plan.id], metadata={"refreshReviewed": True, "rows": len(rows)})
            store.create_review_gate(config.run_id, gate_type="relocate_metadata_review",
                artifact_ids=[queue.id], gate_id=next_gate_id(store.read_run(config.run_id), "relocate_metadata_review"))
            self._advance_to_phase(store, config.run_id, WorkflowPhase.REVIEW_REQUIRED)
            return self._prepare_metadata_review(store, config.run_id, queue)
        except RelocateApplyRejected as exc:
            return self._reject_call(store.read_run(config.run_id), "planned_metadata_rejected", exc.diagnostic)
        except (ValueError, OSError, KeyError, TypeError, RuntimeError) as exc:
            return self._reject_call(store.read_run(config.run_id), "planned_metadata_rejected", Diagnostic(
                code="planned_metadata_rejected", severity=DiagnosticSeverity.ERROR, message=str(exc)))

    def _resume_placed_metadata(self, store: WorkflowStore, config: RelocateApplyConfig) -> WorkflowResult:
        """Read-only review of already_correct rows (#209); never moves files or changes phase."""
        run = store.read_run(config.run_id)
        try:
            action = available_placed_metadata_action(run)
            if action is None or action.params["artifactId"] != config.artifact_id:
                raise ValueError("placed metadata preparation is unavailable, already open or already accepted")
            if chunked_apply.state_path(store.run_dir(config.run_id)).exists():
                raise ValueError("placed metadata preparation cannot follow a started apply")
            plan = self._validate_owned_plan_artifact(store, config.run_id, config.artifact_id)
            run_dir = store.run_dir(config.run_id).resolve()
            path = local_path_from_any(plan.path)
            if not path.resolve().is_relative_to(run_dir):
                raise ValueError("placed metadata input escaped its run")
            rows, scope = placed_cohort(read_jsonl_rows(path), config.selected_path_ids)
            if not rows or any(not isinstance(row.get("path_id"), str) or not row["path_id"].strip()
                               or not isinstance(row.get("src"), str) or not row["src"].strip() for row in rows):
                raise ValueError("placed metadata review requires registered already_correct rows")
            ids = [row["path_id"] for row in rows]
            if len(ids) != len(set(ids)):
                raise ValueError("placed metadata cohort has duplicate path identities")
            # Earlier preparations of this plan that never opened a gate (failed extraction).
            for artifact in run.artifacts.values():
                if (artifact.type == PLACED_QUEUE_TYPE and plan.id in artifact.input_artifact_ids
                        and artifact.status == ArtifactStatus.AVAILABLE.value):
                    artifact.status = ArtifactStatus.SUPERSEDED.value
            store.write_run(run)
            artifact_id = next_artifact_id(store.read_run(config.run_id), PLACED_QUEUE_TYPE)
            queue_path = store.run_dir(config.run_id) / "metadata" / f"{artifact_id}.jsonl"
            queue_path.parent.mkdir(parents=True, exist_ok=True)
            with queue_path.open("x", encoding="utf-8") as stream:
                for row in rows:
                    stream.write(json.dumps({"path_id": row["path_id"], "path": row["src"],
                        "name": PureWindowsPath(row["src"]).name,
                        "mtime_utc": (row.get("precondition") or {}).get("mtime_utc") or row.get("mtimeUtc")},
                        ensure_ascii=False) + "\n")
            suggestions = {row["path_id"]: {"series_abbr": row.get("series_abbr"), "series_order": row.get("series_order")}
                           for row in rows if row.get("series_order") is not None}
            queue = store.register_artifact(config.run_id, artifact_type=PLACED_QUEUE_TYPE,
                path=queue_path, producer="RelocateWorkflowService.review_placed_metadata",
                artifact_id=artifact_id, input_artifact_ids=[plan.id],
                metadata={"placedReview": True, "rows": len(rows), "scope": scope,
                          "seriesOrderSuggestions": suggestions})
            review_artifacts = self._extract_review_artifacts(
                store, config.run_id, queue, ignore_human_reviewed=False, immutable=True)
            gate = store.create_review_gate(config.run_id, gate_type=PLACED_REVIEW_GATE_TYPE,
                artifact_ids=[artifact.id for artifact in review_artifacts],
                gate_id=next_gate_id(store.read_run(config.run_id), PLACED_REVIEW_GATE_TYPE))
            current = store.read_run(config.run_id)
            return self._result(ok=False, store=store, run_id=config.run_id, phase=current.phase,
                                outcome="relocate_placed_metadata_review_required",
                                next_actions=[a for a in [placed_metadata_review_action(current)] if a])
        except RelocateApplyRejected as exc:
            return self._reject_call(store.read_run(config.run_id), "placed_metadata_rejected", exc.diagnostic)
        except (ValueError, OSError, KeyError, TypeError, RuntimeError) as exc:
            return self._reject_call(store.read_run(config.run_id), "placed_metadata_rejected", Diagnostic(
                code="placed_metadata_rejected", severity=DiagnosticSeverity.ERROR, message=str(exc)))

    def _resume_placed_acceptance(self, store: WorkflowStore, config: RelocateApplyConfig) -> WorkflowResult:
        """Commit reviewed metadata of already-placed rows, then re-plan read-only to prove 0 moves."""
        run = store.read_run(config.run_id)
        try:
            if placed_metadata_review_action(run) is None:
                raise ValueError("open placed_metadata_review gate is missing")
            gates = [g for g in run.review_gates.values()
                     if g.type == PLACED_REVIEW_GATE_TYPE and g.status == ReviewGateStatus.OPEN.value]
            run_dir = store.run_dir(config.run_id)
            scope = relocate_metadata_scope.resolve_scope(run, run_dir)
            if scope:
                for gate in gates:
                    for plan_id in placed_gate_plan_ids(run, gate):
                        self._validate_owned_plan_artifact(store, config.run_id, plan_id)
                    for aid in gate.artifact_ids:
                        for eid in run.artifacts[aid].input_artifact_ids:
                            relocate_metadata_scope.check_output(scope,
                                relocate_metadata_scope.owned_rows(run.artifacts[eid], run_dir), queue=True)
            summary = apply_reviewed_metadata(store, config, gate_type=PLACED_REVIEW_GATE_TYPE)
        except (ValueError, OSError, KeyError, TypeError, RuntimeError) as exc:
            return self._reject_call(store.read_run(config.run_id), "placed_metadata_rejected", Diagnostic(
                code="placed_metadata_rejected", severity=DiagnosticSeverity.ERROR, message=str(exc)))
        for gate in gates:
            store.update_review_gate(config.run_id, gate.id, status=ReviewGateStatus.APPROVED,
                                     resolution={"action": "apply_placed_metadata", "metadataApply": summary})
        cohort = {row["path_id"] for gate in gates for review_id in gate.artifact_ids
                  for extract_id in run.artifacts[review_id].input_artifact_ids
                  for row in read_jsonl_rows(local_path_from_any(run.artifacts[extract_id].path))
                  if "_meta" not in row and isinstance(row.get("path_id"), str)}
        try:
            recheck = self._placed_recheck(store, config.run_id, cohort)
        except Exception as exc:  # metadata is committed; report, never move
            current = store.read_run(config.run_id)
            current.diagnostics.append(Diagnostic(
                code="relocate_placed_recheck_failed", severity=DiagnosticSeverity.WARNING,
                message=f"metadata accepted; read-only re-plan failed: {exc}",
                details={"metadataCommitted": True, "metadataApply": summary}))
            store.write_run(current)
            return self._result(ok=False, store=store, run_id=config.run_id, phase=current.phase,
                                outcome="relocate_placed_metadata_accepted_recheck_failed")
        current = store.read_run(config.run_id)
        moved = recheck["cohortNotAlreadyCorrect"]
        current.diagnostics.append(Diagnostic(
            code="relocate_placed_metadata_accepted",
            severity=DiagnosticSeverity.INFO if not moved else DiagnosticSeverity.WARNING,
            message=(f"accepted metadata for {len(cohort)} already-placed files; re-plan keeps them in place"
                     if not moved else
                     f"accepted metadata; {len(moved)} files would now move — start a new relocate run to review"),
            details={"metadataApply": summary, "recheck": recheck}))
        store.write_run(current)
        return self._result(ok=not moved, store=store, run_id=config.run_id, phase=current.phase,
                            outcome="relocate_placed_metadata_accepted" if not moved
                            else "relocate_placed_metadata_accepted_moves_pending")

    def _placed_recheck(self, store: WorkflowStore, run_id: str, cohort: set[str]) -> dict[str, Any]:
        run = store.read_run(run_id)
        db_path = str(local_path_from_any(str(run.config_snapshot.get("db") or "")))
        scope = relocate_metadata_scope.resolve_scope(run, store.run_dir(run_id))
        summary = self._run_scoped_planner(self._config_from_run(run), db_path, store.run_dir(run_id), scope)
        if not summary or not isinstance(summary.get("planPath"), str) or not summary["planPath"]:
            raise RuntimeError("relocate_existing_files.py did not emit a plan for the recheck")
        artifact_id = next_artifact_id(run, PLACED_RECHECK_TYPE)
        target = store.run_dir(run_id) / "plan" / f"{artifact_id}.jsonl"
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local_path_from_any(summary["planPath"]), target)
        statuses = {row.get("path_id"): (row.get("status"), row.get("reason"))
                    for row in read_jsonl_rows(target) if "_meta" not in row}
        not_placed = sorted(pid for pid in cohort if statuses.get(pid) != ("skipped", "already_correct"))
        result = {"cohort": len(cohort), "cohortAlreadyCorrect": len(cohort) - len(not_placed),
                  "cohortNotAlreadyCorrect": not_placed,
                  "cohortStatuses": {pid: list(statuses[pid]) for pid in not_placed if pid in statuses},
                  "plannedMovesTotal": int(summary.get("plannedMoves") or 0), "artifactId": artifact_id}
        store.register_artifact(run_id, artifact_type=PLACED_RECHECK_TYPE, path=target,
                                producer="relocate_existing_files.py", artifact_id=artifact_id,
                                metadata={"summary": summary, "recheck": result})
        return result

    def _resume_reextract_metadata(self, store: WorkflowStore, run_id: str) -> WorkflowResult:
        run = store.read_run(run_id)
        if run.flow != WorkflowFlow.RELOCATE.value or run.phase != WorkflowPhase.REVIEW_REQUIRED.value:
            return self._reject_call(run, "relocate_metadata_reextract_failed", Diagnostic(
                code="relocate_metadata_reextract_wrong_phase", severity=DiagnosticSeverity.ERROR,
                message="metadata re-extraction requires a relocate run in review_required",
                details={"runId": run_id, "flow": run.flow, "phase": run.phase},
            ))
        try:
            gates = [
                gate for gate in run.review_gates.values()
                if gate.type == "metadata_review" and gate.status == ReviewGateStatus.OPEN.value
            ]
            if len(gates) != 1:
                raise ValueError("metadata re-extraction requires exactly one open metadata_review gate")
            old_gate = gates[0]
            extracts, queue = metadata_review_inputs(run, old_gate)
            if queue is None or queue.status != ArtifactStatus.AVAILABLE.value:
                raise ValueError("review lineage must identify one available run-scoped metadata queue")
            queue_path = local_path_from_any(queue.path)
            if not queue_path.is_relative_to(store.run_dir(run_id).resolve()):
                raise ValueError("metadata queue must belong to the current run directory")
            if sha256_file(queue_path) != queue.sha256:
                raise ValueError("metadata queue checksum mismatch")
            self._prepare_metadata_review(store, run_id, queue)
            current = store.read_run(run_id)
            new_gate_id = current.review_gate_ids[-1]
            if new_gate_id == old_gate.id:
                raise ValueError("re-extraction did not create a replacement review gate")
            store.update_review_gate(
                run_id, old_gate.id, status=ReviewGateStatus.SUPERSEDED,
                resolution={"action": "reextract_relocate_metadata", "supersededByGateId": new_gate_id},
            )
            current = store.read_run(run_id)
            for artifact_id in [*old_gate.artifact_ids, *(artifact.id for artifact in extracts)]:
                current.artifacts[artifact_id].status = ArtifactStatus.SUPERSEDED.value
            store.write_run(current)
            return self._metadata_review_result(store, run_id, new_gate_id)
        except Exception as exc:
            current = store.read_run(run_id)
            current.diagnostics.append(Diagnostic(
                code="relocate_metadata_reextract_failed", severity=DiagnosticSeverity.ERROR,
                message=str(exc), details={"runId": run_id, "exceptionType": type(exc).__name__},
            ))
            store.write_run(current)
            return self._result(
                ok=False, store=store, run_id=run_id, phase=current.phase,
                outcome="relocate_metadata_reextract_failed",
            )

    def _extract_review_artifacts(
        self,
        store: WorkflowStore,
        run_id: str,
        queue_artifact: ArtifactRef,
        *,
        ignore_human_reviewed: bool,
        immutable: bool,
    ) -> list[ArtifactRef]:
        """Output-only extraction of a run-owned queue plus review YAML export."""
        run = store.read_run(run_id)
        db_path = str(local_path_from_any(str(run.config_snapshot.get("db") or "")))
        run_dir = store.run_dir(run_id)
        metadata_dir = run_dir / "metadata"
        review_dir = run_dir / "review"
        preparation_id = next_artifact_id(run, "metadata_extract_output")
        preparation_dir = metadata_dir / preparation_id

        extract_raw = self.python_runner(
            self.py_root / "run_metadata_batches_promptv1.py",
            [
                "--db",
                db_path,
                "--queue",
                queue_artifact.path,
                "--outdir",
                str(preparation_dir),
                "--hints",
                str(default_program_aliases(self.py_root)),
                "--batch-size",
                "50",
                "--start-batch",
                "1",
                "--output-only",
                *(["--ignore-human-reviewed"] if ignore_human_reviewed else []),
                *(["--drive-routes", str(run.config_snapshot["driveRoutes"])]
                  if run.config_snapshot.get("driveRoutes") else []),
            ],
            str(self.py_root),
        )
        extract_summary = parse_last_json_object_line(extract_raw)
        if extract_summary.get("ok") is not True:
            raise RuntimeError(f"relocate metadata extraction failed: {extract_summary or extract_raw}")
        output_paths = string_array(extract_summary.get("outputJsonlPaths"))
        latest_output = extract_summary.get("latestOutputJsonlPath")
        if not output_paths and isinstance(latest_output, str) and latest_output:
            output_paths = [latest_output]
        if not output_paths:
            raise RuntimeError(
                f"relocate metadata extraction produced no output JSONL: {extract_summary or extract_raw}"
            )

        if immutable:
            expected = {row["path_id"]: canonicalize_windows_path(row["path"])
                        for row in iter_jsonl(local_path_from_any(queue_artifact.path)) if "_meta" not in row}
            observed: dict[str, str] = {}
            for output_path in output_paths:
                if not local_path_from_any(output_path).resolve().is_relative_to(run_dir.resolve()):
                    raise ValueError("planned extraction escaped its run")
                for row in iter_jsonl(local_path_from_any(output_path)):
                    if "_meta" in row:
                        continue
                    pid = row.get("path_id")
                    if not isinstance(pid, str) or pid in observed or pid not in expected:
                        raise ValueError("planned extraction changed its immutable path_id cohort")
                    path = row.get("path")
                    if not isinstance(path, str) or canonicalize_windows_path(path) != expected[pid]:
                        raise ValueError("planned extraction changed its immutable source path")
                    observed[pid] = expected[pid]
            if observed != expected:
                raise ValueError("planned extraction omitted immutable cohort rows")

        metadata_artifacts: list[ArtifactRef] = []
        for output_path in output_paths:
            current = store.read_run(run_id)
            artifact_id = next_artifact_id(current, "metadata_extract_output")
            metadata_artifacts.append(
                store.register_artifact(
                    run_id,
                    artifact_type="metadata_extract_output",
                    path=output_path,
                    producer="run_metadata_batches_promptv1.py",
                    artifact_id=artifact_id,
                    input_artifact_ids=[queue_artifact.id],
                    metadata={"summary": extract_summary},
                )
            )

        review_artifacts: list[ArtifactRef] = []
        for metadata_artifact in metadata_artifacts:
            current = store.read_run(run_id)
            artifact_id = next_artifact_id(current, "metadata_review_yaml")
            review_output_path = review_dir / f"{artifact_id}.yaml"
            review_raw = self.python_runner(
                self.py_root / "export_program_yaml.py",
                [
                    "--source-jsonl",
                    metadata_artifact.path,
                    "--output",
                    str(review_output_path),
                    *(["--dest-root", str(run.config_snapshot["destRoot"])]
                      if run.config_snapshot.get("destRoot") else []),
                    *(["--drive-routes", str(run.config_snapshot["driveRoutes"])]
                      if run.config_snapshot.get("driveRoutes") else []),
                ],
                str(self.py_root),
            )
            review_summary = parse_last_json_object_line(review_raw)
            if review_summary.get("ok") is not True:
                raise RuntimeError(
                    f"failed to export relocate review YAML for {metadata_artifact.path}: "
                    f"{review_summary or review_raw}"
                )
            review_yaml_path = review_summary.get("outputPath")
            if not isinstance(review_yaml_path, str) or not review_yaml_path:
                raise RuntimeError(
                    f"relocate review YAML path is missing for {metadata_artifact.path}"
                )
            review_artifacts.append(
                store.register_artifact(
                    run_id,
                    artifact_type="metadata_review_yaml",
                    path=review_yaml_path,
                    producer="export_program_yaml.py",
                    artifact_id=artifact_id,
                    input_artifact_ids=[metadata_artifact.id],
                    metadata={
                        "sourceJsonlPath": metadata_artifact.path,
                        "reviewSummary": review_summary.get("reviewSummary") or {},
                        "reviewCandidates": review_summary.get("reviewCandidates") or [],
                        "reviewCandidatesTruncated": bool(review_summary.get("reviewCandidatesTruncated")),
                    },
                )
            )

        return review_artifacts

    def _prepare_metadata_review(
        self,
        store: WorkflowStore,
        run_id: str,
        queue_artifact: ArtifactRef,
    ) -> WorkflowResult:
        run = store.read_run(run_id)
        run_dir = store.run_dir(run_id)
        scope = relocate_metadata_scope.resolve_scope(run, run_dir)
        if scope:
            relocate_metadata_scope.check_output(scope, relocate_metadata_scope.owned_rows(queue_artifact, run_dir),
                                                queue=True)
        if queue_artifact.metadata.get("refreshReviewed"):
            queue_path = local_path_from_any(queue_artifact.path)
            if (not queue_path.resolve().is_relative_to(run_dir.resolve())
                    or sha256_file(queue_path) != queue_artifact.sha256):
                raise ValueError("planned metadata queue ownership/checksum mismatch")
            if (len(queue_artifact.input_artifact_ids) != 1
                    or "relocate_internal_move_plan" in run.artifacts
                    or chunked_apply.state_path(run_dir).exists()):
                raise ValueError("planned metadata queue lineage/apply state is invalid")
            plan = self._validate_owned_plan_artifact(store, run_id, queue_artifact.input_artifact_ids[0])
            if not local_path_from_any(plan.path).resolve().is_relative_to(run_dir.resolve()):
                raise ValueError("planned metadata parent plan escaped its run")
            planned_rows = [r for r in iter_jsonl(local_path_from_any(plan.path)) if r.get("status") == "planned"]
            expected_rows = [{"path_id": r.get("path_id"), "path": r.get("src")} for r in planned_rows]
            queued_rows = [{"path_id": r.get("path_id"), "path": r.get("path")}
                           for r in iter_jsonl(queue_path) if "_meta" not in r]
            if not expected_rows or queued_rows != expected_rows:
                raise ValueError("planned metadata queue differs from its owned plan cohort")
        review_artifacts = self._extract_review_artifacts(
            store, run_id, queue_artifact,
            ignore_human_reviewed=queue_artifact.metadata.get("refreshReviewed") is True,
            immutable=bool(scope or queue_artifact.metadata.get("refreshReviewed")),
        )

        if scope or queue_artifact.metadata.get("refreshReviewed"):
            for gate in store.read_run(run_id).review_gates.values():
                if (gate.type == "relocate_metadata_review" and gate.status == ReviewGateStatus.OPEN.value
                        and gate.artifact_ids == [queue_artifact.id]):
                    store.update_review_gate(run_id, gate.id, status=ReviewGateStatus.APPROVED,
                                            resolution={"action": ("prepare_planned_metadata" if queue_artifact.metadata.get("refreshReviewed")
                                                                   else "prepare_relocate_metadata")})
        else:
            self._approve_open_gates(store, run_id, gate_type="relocate_metadata_review",
                                     action="prepare_relocate_metadata")
        current = store.read_run(run_id)
        gate_id = next_gate_id(current, "metadata_review")
        gate = store.create_review_gate(
            run_id,
            gate_type="metadata_review",
            artifact_ids=[artifact.id for artifact in review_artifacts],
            gate_id=gate_id,
        )
        return self._metadata_review_result(store, run_id, gate.id)

    def _metadata_review_result(
        self,
        store: WorkflowStore,
        run_id: str,
        gate_id: str,
    ) -> WorkflowResult:
        run = store.read_run(run_id)
        gate = run.review_gates[gate_id]
        review_yaml_paths = [
            run.artifacts[artifact_id].path
            for artifact_id in gate.artifact_ids
            if artifact_id in run.artifacts
            and run.artifacts[artifact_id].type == "metadata_review_yaml"
        ]
        repair = metadata_reextract_action(run, gate)
        return self._result(
            ok=False,
            store=store,
            run_id=run_id,
            phase=WorkflowPhase.REVIEW_REQUIRED,
            outcome="relocate_metadata_review_required",
            next_actions=([repair] if repair else []) + [
                NextAction(
                    action="review_metadata",
                    label="Review extracted relocate metadata YAML",
                    tool="video_pipeline_resume",
                    params={
                        "runId": run_id,
                        "gateId": gate.id,
                        "artifactIds": list(gate.artifact_ids),
                        "reviewYamlPaths": review_yaml_paths,
                        "resumeAction": "apply_reviewed_metadata",
                    },
                    requires_human_input=True,
                )
            ],
        )

    def _resume_reviewed_metadata(
        self,
        store: WorkflowStore,
        config: RelocateApplyConfig,
    ) -> WorkflowResult:
        run_id = config.run_id
        metadata_summary = None
        try:
            run = store.read_run(run_id)
            if run.flow != WorkflowFlow.RELOCATE.value:
                raise RelocateApplyRejected(Diagnostic(
                    code="relocate_review_wrong_flow",
                    severity=DiagnosticSeverity.ERROR,
                    message=f"run is not a relocate workflow: {run.flow}",
                    details={"runId": run_id, "flow": run.flow},
                ))
            if run.phase != WorkflowPhase.REVIEW_REQUIRED.value:
                raise RelocateApplyRejected(Diagnostic(
                    code="relocate_review_wrong_phase",
                    severity=DiagnosticSeverity.ERROR,
                    message=f"relocate metadata review requires phase review_required, got {run.phase}",
                    details={"runId": run_id, "phase": run.phase},
                ))
            open_metadata_gates = [
                gate
                for gate_id in run.review_gate_ids
                if (gate := run.review_gates.get(gate_id)) is not None
                and gate.type == "metadata_review"
                and gate.status == ReviewGateStatus.OPEN.value
            ]
            if not open_metadata_gates:
                raise RelocateApplyRejected(Diagnostic(
                    code="relocate_review_gate_missing",
                    severity=DiagnosticSeverity.ERROR,
                    message="open relocate metadata_review gate is missing",
                    details={"runId": run_id},
                ))
            run_dir = store.run_dir(run_id)
            scope = relocate_metadata_scope.resolve_scope(run, run_dir)
            if scope:
                for gate in open_metadata_gates:
                    extracts, queue = metadata_review_inputs(run, gate)
                    if queue is None:
                        raise ValueError("review lost its approved metadata cohort")
                    for extract in extracts:
                        relocate_metadata_scope.check_output(scope, relocate_metadata_scope.owned_rows(extract, run_dir),
                                                            queue=True)
                    relocate_metadata_scope.check_output(scope, relocate_metadata_scope.owned_rows(queue, run_dir),
                                                        queue=True)
            metadata_summary = apply_reviewed_metadata(store, config)
            record_held_rows(store, config.run_id, metadata_summary)
            for gate in open_metadata_gates:
                store.update_review_gate(
                    run_id,
                    gate.id,
                    status=ReviewGateStatus.APPROVED,
                    resolution={"action": "apply_reviewed_metadata", "metadataApply": metadata_summary},
                )
            rerun = store.read_run(run_id)
            if accepted_replan.pending_action(rerun):
                return self._attempt_accepted_preview(store, rerun, local_path_from_any(rerun.config_snapshot["db"]))
            cfg = self._config_from_run(rerun)
            return self._dry_run_existing(
                run_id,
                cfg,
                store,
                str(local_path_from_any(str(rerun.config_snapshot.get("db") or ""))),
            )
        except RelocateApplyRejected as exc:
            if metadata_summary is not None:
                exc.diagnostic.details.update(metadataCommitted=True, metadataApply=metadata_summary)
                return self._block_apply(store, run_id, "relocate_plan_after_review_failed", exc.diagnostic)
            return WorkflowResult(ok=False, run_id=run_id, flow="relocate", phase=run.phase,
                                  outcome="relocate_review_rejected", diagnostics=[exc.diagnostic])
        except Exception as exc:
            diagnostic = Diagnostic(
                code="relocate_review_failed",
                severity=DiagnosticSeverity.ERROR,
                message=str(exc),
                details={"exceptionType": type(exc).__name__, "metadataCommitted": metadata_summary is not None},
            )
            if metadata_summary is not None:
                diagnostic.details["metadataApply"] = metadata_summary
                return self._block_apply(store, run_id, "relocate_plan_after_review_failed", diagnostic)
            return WorkflowResult(ok=False, run_id=run_id, flow="relocate",
                                  phase=run.phase if 'run' in locals() else "unknown",
                                  outcome="relocate_review_failed", diagnostics=[diagnostic])

    def _approve_open_gates(
        self,
        store: WorkflowStore,
        run_id: str,
        *,
        gate_type: str,
        action: str,
    ) -> None:
        run = store.read_run(run_id)
        for gate_id in run.review_gate_ids:
            gate = run.review_gates.get(gate_id)
            if gate is not None and gate.type == gate_type and gate.status == ReviewGateStatus.OPEN.value:
                store.update_review_gate(
                    run_id,
                    gate_id,
                    status=ReviewGateStatus.APPROVED,
                    resolution={"action": action},
                )

    def _config_from_run(self, run: Any) -> RelocateDryRunConfig:
        snapshot = run.config_snapshot
        return RelocateDryRunConfig(
            windows_ops_root=str(snapshot.get("windowsOpsRoot") or ""),
            dest_root=str(snapshot.get("destRoot") or ""),
            ts_root=str(snapshot.get("tsRoot") or ""),
            db=str(snapshot.get("db") or ""),
            roots=[str(v) for v in snapshot.get("roots") or [] if isinstance(v, str) and v],
            roots_file_path=str(snapshot.get("rootsFilePath") or ""),
            program_titles=[str(v) for v in snapshot.get("programTitles") or [] if isinstance(v, str) and v],
            extensions=[str(v) for v in snapshot.get("extensions") or [] if isinstance(v, str) and v],
            drive_routes=str(snapshot.get("driveRoutes") or ""),
            limit=int(snapshot.get("limit") or 0),
            allow_needs_review=bool(snapshot.get("allowNeedsReview")),
            allow_unreviewed_metadata=bool(snapshot.get("allowUnreviewedMetadata")),
            queue_missing_metadata=bool(snapshot.get("queueMissingMetadata")),
            write_metadata_queue_on_dry_run=bool(snapshot.get("writeMetadataQueueOnDryRun")),
            scan_error_policy=str(snapshot.get("scanErrorPolicy") or "warn"),
            scan_error_threshold=int(snapshot.get("scanErrorThreshold") or 0),
            scan_retry_count=int(snapshot.get("scanRetryCount") or 1),
            on_dst_exists=str(snapshot.get("onDstExists") or "error"),
            skip_suspicious_title_check=bool(snapshot.get("skipSuspiciousTitleCheck")),
            run_id=run.run_id,
        )

    def _ensure_review_gate(
        self,
        store: WorkflowStore,
        run_id: str,
        *,
        gate_type: str,
        artifact_ids: list[str],
        gate_id: str,
    ) -> Any:
        run = store.read_run(run_id)
        if gate_id in run.review_gates and run.review_gates[gate_id].status == ReviewGateStatus.OPEN.value:
            return store.update_review_gate_artifacts(run_id, gate_id, artifact_ids=artifact_ids)
        if gate_id in run.review_gates:
            gate_id = next_gate_id(run, gate_id)
        return store.create_review_gate(
            run_id,
            gate_type=gate_type,
            artifact_ids=artifact_ids,
            gate_id=gate_id,
        )

    def _approve_blocking_metadata_gates(self, store: WorkflowStore, run_id: str, action: str) -> None:
        run = store.read_run(run_id)
        for gate_id in run.review_gate_ids:
            gate = run.review_gates.get(gate_id)
            if (
                gate is not None
                and gate.type == "relocate_metadata_review"
                and gate.status in {ReviewGateStatus.OPEN.value, ReviewGateStatus.REJECTED.value}
            ):
                store.update_review_gate(
                    run_id,
                    gate_id,
                    status=ReviewGateStatus.APPROVED,
                    resolution={"action": action},
                )

    def _advance_to_phase(self, store: WorkflowStore, run_id: str, target: WorkflowPhase) -> None:
        run = store.read_run(run_id)
        if run.phase == target.value:
            return
        if target == WorkflowPhase.REVIEW_REQUIRED:
            if run.phase == WorkflowPhase.CREATED.value:
                store.transition_run(run_id, WorkflowPhase.METADATA_EXTRACTED)
                store.transition_run(run_id, WorkflowPhase.REVIEW_REQUIRED)
            elif run.phase in {WorkflowPhase.METADATA_EXTRACTED.value, WorkflowPhase.PLAN_READY.value}:
                store.transition_run(run_id, WorkflowPhase.REVIEW_REQUIRED)
            return
        if target == WorkflowPhase.PLAN_READY:
            if run.phase == WorkflowPhase.REVIEW_REQUIRED.value:
                store.transition_run(run_id, WorkflowPhase.METADATA_ACCEPTED)
                store.transition_run(run_id, WorkflowPhase.PLAN_READY)
            elif run.phase == WorkflowPhase.METADATA_EXTRACTED.value:
                store.transition_run(run_id, WorkflowPhase.METADATA_ACCEPTED)
                store.transition_run(run_id, WorkflowPhase.PLAN_READY)
            elif run.phase == WorkflowPhase.CREATED.value:
                store.transition_run(run_id, WorkflowPhase.PLAN_READY)
            elif run.phase == WorkflowPhase.METADATA_ACCEPTED.value:
                store.transition_run(run_id, WorkflowPhase.PLAN_READY)
            return
        if target == WorkflowPhase.COMPLETE:
            self._advance_to_phase(store, run_id, WorkflowPhase.PLAN_READY)
            current = store.read_run(run_id)
            if current.phase == WorkflowPhase.PLAN_READY.value:
                store.transition_run(run_id, WorkflowPhase.COMPLETE)

    def _block_apply(
        self,
        store: WorkflowStore,
        run_id: str,
        outcome: str,
        diagnostic: Diagnostic,
    ) -> WorkflowResult:
        try:
            run = store.read_run(run_id)
        except Exception:
            return WorkflowResult(
                ok=False,
                run_id=run_id,
                flow=WorkflowFlow.RELOCATE,
                phase=WorkflowPhase.FAILED,
                outcome=outcome,
                diagnostics=[diagnostic],
            )
        if diagnostic.code in CALL_REJECTION_CODES:
            return self._reject_call(run, outcome, diagnostic)
        run.diagnostics.append(diagnostic)
        store.write_run(run)
        if run.flow == WorkflowFlow.RELOCATE.value and run.phase not in {
            WorkflowPhase.BLOCKED.value,
            WorkflowPhase.COMPLETE.value,
            WorkflowPhase.FAILED.value,
        }:
            store.transition_run(run_id, WorkflowPhase.BLOCKED)
        final_run = store.read_run(run_id)
        return self._result(
            ok=False,
            store=store,
            run_id=run_id,
            phase=final_run.phase,
            outcome=outcome,
        )

    def _reject_call(self, run: Any, outcome: str, diagnostic: Diagnostic) -> WorkflowResult:
        # Not persisted: repeating a bad call must not grow or alter the manifest.
        return WorkflowResult(
            ok=False,
            run_id=run.run_id,
            flow=run.flow,
            phase=run.phase,
            outcome=outcome,
            artifacts=[run.artifacts[aid] for aid in run.artifact_ids],
            gates=[run.review_gates[gid] for gid in run.review_gate_ids],
            diagnostics=[*run.diagnostics, diagnostic],
        )

    def _record_failure(self, store: WorkflowStore, run_id: str, diagnostic: Diagnostic) -> None:
        try:
            run = store.read_run(run_id)
            run.diagnostics.append(diagnostic)
            store.write_run(run)
            if run.phase != WorkflowPhase.FAILED.value:
                store.transition_run(run_id, WorkflowPhase.FAILED)
        except Exception:
            pass

    def _result(
        self,
        *,
        ok: bool,
        store: WorkflowStore,
        run_id: str,
        phase: WorkflowPhase | str,
        outcome: str,
        next_actions: list[NextAction] | None = None,
    ) -> WorkflowResult:
        run = store.read_run(run_id)
        actions = list(next_actions or [])
        if run.phase == WorkflowPhase.REVIEW_REQUIRED.value:
            planned = available_planned_metadata_action(run)
            if planned is not None and not any(a.action == planned.action for a in actions):
                actions.append(planned)
        for placed in placed_metadata_actions(run):
            if not any(a.action == placed.action for a in actions):
                actions.append(placed)
        return WorkflowResult(
            ok=ok,
            run_id=run_id,
            flow=run.flow,
            phase=phase,
            outcome=outcome,
            artifacts=[run.artifacts[aid] for aid in run.artifact_ids],
            gates=[run.review_gates[gid] for gid in run.review_gate_ids],
            next_actions=actions,
            diagnostics=run.diagnostics,
        )
