"""Thin CLI dispatcher for V2 run-based workflows."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any
from contextlib import redirect_stdout
import sys

from video_pipeline.platform.resources import default_program_aliases
from run_metadata_batches_promptv1 import HintLoadFailure, _load_hints_with_status
from video_pipeline.platform.pathscan_common import windows_to_wsl_path
from video_pipeline.workflows.relocate import metadata_reextract_action, subset_plan_actions, planned_metadata_action, available_planned_metadata_action, planned_metadata_retry_action, placed_metadata_actions
from video_pipeline.workflows.compact_response import compact_response
from video_pipeline.workflows import accepted_replan, apply_worker, chunked_apply, expired_plan, idle_runs
from video_pipeline.workflows import (
    NextAction,
    RelocateApplyConfig,
    RelocateDryRunConfig,
    RelocateWorkflowService,
    ReviewGateStatus,
    SourceRootApplyConfig,
    SourceRootDryRunConfig,
    SourceRootWorkflowService,
    WorkflowStore,
)


def _json_out(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))


def _local_path(value: str) -> Path:
    return Path(windows_to_wsl_path(str(value))).resolve()


def _parse_json_array(value: str) -> list[str]:
    if not value:
        return []
    parsed = json.loads(value)
    if not isinstance(parsed, list):
        raise ValueError("expected JSON array")
    return [str(item) for item in parsed if isinstance(item, str) and item]


def _store(windows_ops_root: str) -> WorkflowStore:
    return WorkflowStore(_local_path(windows_ops_root))


def _default_hints_path() -> Path:
    return default_program_aliases(Path(__file__).resolve().parent)


def _hints_status(path: str | None = None) -> dict[str, Any]:
    hints_path = str(path or _default_hints_path())
    try:
        _hints, status = _load_hints_with_status(hints_path)
        return {"ok": True, **status}
    except HintLoadFailure as exc:
        return {"ok": False, **exc.status}


def _run_to_status(run: Any, *, include_artifacts: bool, run_dir: Path | None = None,
                   expired: dict[str, Any] | None = None) -> dict[str, Any]:
    payload = run.to_dict()
    payload["nextActions"] = [action.to_dict() for action in _next_actions_for_run(run, run_dir, expired)]
    if expired:
        payload["planExpired"] = expired
    apply_progress = chunked_apply.progress(run_dir) if run_dir is not None and run.phase == "applying" else None
    if apply_progress is not None:
        payload["applyProgress"] = apply_progress
    if run.flow == "relocate":
        pending = accepted_replan.pending_action(run)
        checkpoint = next((d for d in reversed(run.diagnostics) if d.code.startswith("accepted_replan_")
                           and (not pending or d.details.get("gateId") == pending.params["gateId"])), None)
        if checkpoint:
            payload["acceptedReplanDiagnostic"] = checkpoint.to_dict()
        elif pending:
            payload["acceptedReplanDiagnostic"] = {
                "code": "accepted_replan_no_record", "severity": "info",
                "message": "Acceptance is recorded but no subsequent preview or exit reason was recorded. Check the writer before retrying.",
                "details": {"gateId": pending.params["gateId"], "queueId": pending.params["artifactIds"][0]},
            }
    if not include_artifacts:
        payload = {
            key: payload[key]
            for key in (
                "runId",
                "flow",
                "phase",
                "status",
                "createdAt",
                "updatedAt",
                "revision",
                "nextActions",
                "applyProgress",
                "acceptedReplanDiagnostic",
                "planExpired",
            )
            if key in payload
        }
    return payload


def _latest_artifact_id(run: Any, artifact_type: str) -> str | None:
    for artifact_id in reversed(run.artifact_ids):
        artifact = run.artifacts.get(artifact_id)
        if artifact is not None and artifact.type == artifact_type:
            return artifact.id
    return None


def _artifact_planned_count(run: Any, artifact_id: str) -> int | None:
    artifact = run.artifacts.get(artifact_id)
    if artifact is None or not isinstance(artifact.metadata, dict):
        return None
    summary = artifact.metadata.get("summary")
    if not isinstance(summary, dict):
        return None
    planned = summary.get("planned")
    return planned if isinstance(planned, int) and not isinstance(planned, bool) else None


def _next_actions_for_run(run: Any, run_dir: Path | None = None,
                          expired: dict[str, Any] | None = None) -> list[NextAction]:
    if expired:
        return [expired_plan.completion_action(run.run_id, expired)]
    recovery = accepted_replan.pending_action(run)
    if recovery:
        return [recovery]
    actions = _existing_next_actions_for_run(run, run_dir)
    if run.phase == "review_required":
        planned = available_planned_metadata_action(run)
        if planned is not None:
            actions.append(planned)
        retry = planned_metadata_retry_action(run)
        if retry is not None and not any(a.to_dict() == retry.to_dict() for a in actions):
            actions.append(retry)
    if run.flow == "relocate":
        # Already-placed rows (#209): offered on plan_ready/review_required and complete runs.
        actions.extend(a for a in placed_metadata_actions(run) if not any(x.action == a.action for x in actions))
    return actions


def _existing_next_actions_for_run(run: Any, run_dir: Path | None = None) -> list[NextAction]:
    if run_dir is not None:
        in_apply = chunked_apply.applying_next_actions(run, run_dir)
        if in_apply or run.phase == "applying":
            return in_apply
    if run.phase == "plan_ready":
        if run.flow == "source_root":
            plan_id = _latest_artifact_id(run, "source_root_move_plan")
            if plan_id:
                if _artifact_planned_count(run, plan_id) == 0:
                    return [
                        NextAction(
                            action="complete_empty_plan",
                            label="Complete empty sourceRoot run",
                            tool="video_pipeline_resume",
                            params={
                                "runId": run.run_id,
                                "artifactId": plan_id,
                                "resumeAction": "complete_empty_source_root_plan",
                            },
                            requires_human_input=False,
                        )
                    ]
                return [
                    NextAction(
                        action="apply_source_root_move_plan" if run.config_snapshot.get("autoApply") else "review_plan",
                        label="Apply policy-approved sourceRoot plan" if run.config_snapshot.get("autoApply") else "Review sourceRoot move plan",
                        tool="video_pipeline_resume",
                        params={
                            "runId": run.run_id,
                            "artifactId": plan_id,
                            "resumeAction": "apply_source_root_move_plan",
                        },
                        requires_human_input=not bool(run.config_snapshot.get("autoApply")),
                    )
                ]
        if run.flow == "relocate":
            plan_id = _latest_artifact_id(run, "relocate_plan")
            if plan_id:
                return [
                    NextAction(
                        action="review_plan",
                        label="Review relocate move plan",
                        tool="video_pipeline_resume",
                        params={
                            "runId": run.run_id,
                            "artifactId": plan_id,
                            "resumeAction": "apply_relocate_move_plan",
                        },
                        requires_human_input=True,
                    ),
                    *([planned_metadata_action(run.run_id, plan_id)]
                      if not run.artifacts[plan_id].metadata.get("subsetSelection") else []),
                    *subset_plan_actions(run, run.artifacts[plan_id]),
                ]
    if run.phase != "review_required":
        return []

    open_gates = [
        gate
        for gate_id in run.review_gate_ids
        if (gate := run.review_gates.get(gate_id)) is not None and gate.status == ReviewGateStatus.OPEN.value
    ]
    if run.flow == "source_root":
        metadata_gate = next((gate for gate in open_gates if gate.type == "metadata_review"), None)
        if metadata_gate is None:
            return []
        review_yaml_paths = [
            run.artifacts[artifact_id].path
            for artifact_id in metadata_gate.artifact_ids
            if artifact_id in run.artifacts and run.artifacts[artifact_id].type == "metadata_review_yaml"
        ]
        return [
            NextAction(
                action="review_metadata",
                label="Review extracted metadata YAML",
                tool="video_pipeline_resume",
                params={
                    "runId": run.run_id,
                    "gateId": metadata_gate.id,
                    "artifactIds": list(metadata_gate.artifact_ids),
                    "reviewYamlPaths": review_yaml_paths,
                    "resumeAction": "apply_reviewed_metadata",
                },
                requires_human_input=True,
            )
        ]
    if run.flow == "relocate":
        plan_id = _latest_artifact_id(run, "relocate_plan")
        subset_actions = subset_plan_actions(run, run.artifacts[plan_id]) if plan_id else []
        metadata_gate = next((gate for gate in open_gates if gate.type == "metadata_review"), None)
        if metadata_gate is not None:
            review_yaml_paths = [
                run.artifacts[artifact_id].path
                for artifact_id in metadata_gate.artifact_ids
                if artifact_id in run.artifacts
                and run.artifacts[artifact_id].type == "metadata_review_yaml"
            ]
            repair = metadata_reextract_action(run, metadata_gate)
            return ([repair] if repair else []) + [
                NextAction(
                    action="review_metadata",
                    label="Review extracted relocate metadata YAML",
                    tool="video_pipeline_resume",
                    params={
                        "runId": run.run_id,
                        "gateId": metadata_gate.id,
                        "artifactIds": list(metadata_gate.artifact_ids),
                        "reviewYamlPaths": review_yaml_paths,
                        "resumeAction": "apply_reviewed_metadata",
                    },
                    requires_human_input=True,
                )
            ]
        diagnostics_id = _latest_artifact_id(run, "relocate_diagnostics")
        diagnostics = run.artifacts.get(diagnostics_id) if diagnostics_id else None
        summary = (
            diagnostics.metadata.get("summary")
            if diagnostics is not None and isinstance(diagnostics.metadata, dict)
            else None
        )
        if isinstance(summary, dict) and int(summary.get("unregisteredSkipped") or 0) > 0:
            return [
                NextAction(
                    action="register_unregistered",
                    label="Register untracked files without moving them",
                    tool="video_pipeline_resume",
                    params={
                        "runId": run.run_id,
                        "artifactIds": [diagnostics_id],
                        "resumeAction": "register_unregistered",
                    },
                    requires_human_input=False,
                )
            ]
        queue_id = _latest_artifact_id(run, "relocate_metadata_queue")
        review_gate = next((gate for gate in open_gates if gate.type == "relocate_metadata_review"), None)
        if review_gate is not None:
            return [
                NextAction(
                    action="review_relocate_metadata",
                    label="Review blocked relocate metadata",
                    tool="video_pipeline_resume",
                    params={
                        "runId": run.run_id,
                        "gateId": review_gate.id,
                        "artifactIds": list(review_gate.artifact_ids),
                        "resumeAction": "review_relocate_metadata",
                    },
                    requires_human_input=True,
                )
            ]
        if queue_id:
            return [*subset_actions,
                NextAction(
                    action="prepare_relocate_metadata",
                    label="Prepare missing or blocked relocate metadata",
                    tool="video_pipeline_resume",
                    params={
                        "runId": run.run_id,
                        "artifactIds": [queue_id],
                        "resumeAction": "prepare_relocate_metadata",
                    },
                    requires_human_input=review_gate is not None,
                )
            ]
        if diagnostics_id:
            return [*subset_actions,
                NextAction(
                    action="prepare_relocate_metadata",
                    label="Prepare missing or blocked relocate metadata",
                    tool="video_pipeline_resume",
                    params={
                        "runId": run.run_id,
                        "artifactIds": [diagnostics_id],
                        "resumeAction": "prepare_relocate_metadata",
                    },
                    requires_human_input=False,
                )
            ]
    return []


def _with_current_next_actions(store: WorkflowStore, payload: dict[str, Any]) -> dict[str, Any]:
    """A rejected call leaves the run usable; tell the caller what is valid now."""
    if payload.get("ok") is False and not payload.get("nextActions"):
        try:
            run_id = str(payload.get("runId") or "")
            run = store.read_run(run_id)
            payload["nextActions"] = [item.to_dict() for item in _next_actions_for_run(
                run, store.run_dir(run_id), expired_plan.find_expired([run]).get(run_id))]
        except Exception:
            pass
    return payload


def _compacted(store: WorkflowStore, payload: dict[str, Any], before: dict[str, Any] | None) -> dict[str, Any]:
    """Shorten the response only; a completed action must never look failed because of this."""
    try:
        return compact_response(payload, before, store.read_run(str(payload["runId"])).to_dict())
    except Exception:
        return payload


def _cmd_start(args: argparse.Namespace) -> dict[str, Any]:
    return _compacted(_store(args.windows_ops_root), _start(args), None)


def _cmd_resume(args: argparse.Namespace) -> dict[str, Any]:
    store = _store(args.windows_ops_root)
    before = store.read_run(args.run_id).to_dict()
    return _compacted(store, _resume(args), before)


def _start(args: argparse.Namespace) -> dict[str, Any]:
    if args.flow == "source_root":
        result = SourceRootWorkflowService().dry_run(
            SourceRootDryRunConfig(
                windows_ops_root=args.windows_ops_root,
                source_root=args.source_root,
                dest_root=args.dest_root,
                db=args.db,
                drive_routes=args.drive_routes_path,
                max_files_per_run=args.max_files_per_run,
                allow_needs_review=args.allow_needs_review,
                run_id=args.run_id or None,
            )
        )
        return result.to_dict()
    if args.flow == "relocate":
        result = RelocateWorkflowService().dry_run(
            RelocateDryRunConfig(
                windows_ops_root=args.windows_ops_root,
                dest_root=args.dest_root,
                db=args.db,
                roots=_parse_json_array(args.roots_json),
                roots_file_path=args.roots_file_path,
                source_root=args.source_root,
                ts_root=args.ts_root,
                program_titles=_parse_json_array(args.program_titles_json),
                extensions=_parse_json_array(args.extensions_json),
                drive_routes=args.drive_routes_path,
                limit=args.limit,
                allow_needs_review=args.allow_needs_review,
                allow_unreviewed_metadata=args.allow_unreviewed_metadata,
                queue_missing_metadata=args.queue_missing_metadata,
                write_metadata_queue_on_dry_run=args.write_metadata_queue_on_dry_run,
                scan_error_policy=args.scan_error_policy,
                scan_error_threshold=args.scan_error_threshold,
                scan_retry_count=args.scan_retry_count,
                on_dst_exists=args.on_dst_exists,
                skip_suspicious_title_check=args.skip_suspicious_title_check,
                run_id=args.run_id or None,
            )
        )
        return result.to_dict()
    raise ValueError(f"unsupported flow: {args.flow}")


def _resume(args: argparse.Namespace) -> dict[str, Any]:
    store = _store(args.windows_ops_root)
    run = store.read_run(args.run_id)
    action = args.action or None
    artifact_id = args.artifact_id or None
    if action is None:
        # Never guess: an omitted action used to mean "apply" and broke runs.
        return {
            "ok": False,
            "runId": run.run_id,
            "flow": run.flow,
            "phase": run.phase,
            "outcome": "resume_action_required",
            "artifacts": [],
            "gates": [],
            "nextActions": [item.to_dict() for item in _next_actions_for_run(
                run, store.run_dir(run.run_id), expired_plan.find_expired([run]).get(run.run_id))],
            "diagnostics": [{
                "code": "resume_action_required",
                "severity": "error",
                "message": "resumeAction is required; pass the exact params from nextActions",
                "details": {"runId": run.run_id, "phase": run.phase},
            }],
        }
    if action == "cancel_stale_gates":
        cancelled = store.cancel_stale_gates(args.run_id)
        done = store.read_run(args.run_id)
        return {
            "ok": True, "runId": done.run_id, "flow": done.flow, "phase": done.phase,
            "outcome": "stale_gates_cancelled", "artifacts": [], "gates": [], "nextActions": [],
            "diagnostics": [{"code": "stale_gates_cancelled", "severity": "info",
                             "message": f"cancelled {len(cancelled)} open gate(s) of a {done.phase} run",
                             "details": {"gateIds": cancelled}}],
        }
    if action == "supersede_idle_runs":
        # runId is the successor: the run to keep. Every safe idle run of its flow is superseded.
        result = idle_runs.supersede_idle_runs(
            store, args.run_id, idle_days=int(getattr(args, "idle_days", 0) or 0), reason=args.reason)
        kept = store.read_run(args.run_id)
        return {
            "ok": True, "runId": kept.run_id, "flow": kept.flow, "phase": kept.phase,
            "outcome": "idle_runs_superseded", "artifacts": [], "gates": [], "nextActions": [],
            "diagnostics": [{
                "code": "idle_runs_superseded", "severity": "info",
                "message": f"superseded {len(result['superseded'])} idle run(s); skipped {len(result['skipped'])}",
                "details": result,
            }],
        }
    if action == "supersede_run":
        superseded_run = store.supersede_run(
            args.run_id,
            superseded_by_run_id=args.superseded_by_run_id,
            reason=args.reason,
        )
        return {
            "ok": True,
            "runId": superseded_run.run_id,
            "flow": superseded_run.flow,
            "phase": superseded_run.phase,
            "outcome": "workflow_run_superseded",
            "artifacts": [
                superseded_run.artifacts[artifact_id].to_dict()
                for artifact_id in superseded_run.artifact_ids
            ],
            "gates": [
                superseded_run.review_gates[gate_id].to_dict()
                for gate_id in superseded_run.review_gate_ids
            ],
            "nextActions": [],
            "diagnostics": [diagnostic.to_dict() for diagnostic in superseded_run.diagnostics],
        }
    if run.flow == "source_root":
        result = SourceRootWorkflowService().resume(
            SourceRootApplyConfig(
                windows_ops_root=args.windows_ops_root,
                run_id=args.run_id,
                artifact_id=artifact_id or "source_root_move_plan",
                db=args.db or None,
                gate_id=getattr(args, "gate_id", ""),
                artifact_ids=_parse_json_array(getattr(args, "artifact_ids_json", "")),
                review_yaml_paths=_parse_json_array(getattr(args, "review_yaml_paths_json", "")),
                run_revision=getattr(args, "run_revision", None),
                review_digests=json.loads(getattr(args, "review_digests_json", "") or "{}"),
                acceptance=getattr(args, "acceptance", "agent_accepted"),
                human_confirmation=json.loads(args.human_confirmation_json) if getattr(args, "human_confirmation_json", "") else None,
            ),
            action=action,
        )
        return _with_current_next_actions(store, result.to_dict())
    if run.flow == "relocate":
        # A public call never moves files itself: it starts a detached worker and reports (#213).
        launcher = apply_worker.launch if apply_worker.supported() else None
        result = RelocateWorkflowService(apply_launcher=launcher).resume(
            RelocateApplyConfig(
                windows_ops_root=args.windows_ops_root,
                run_id=args.run_id,
                artifact_id=artifact_id or "relocate_plan",
                db=args.db or None,
                on_dst_exists=args.on_dst_exists or None,
                selected_path_ids=json.loads(getattr(args, "selected_path_ids_json", "") or "null"),
                held_path_ids=json.loads(getattr(args, "held_path_ids_json", "") or "null"),
                gate_id=getattr(args, "gate_id", ""),
                artifact_ids=_parse_json_array(getattr(args, "artifact_ids_json", "")),
                review_yaml_paths=_parse_json_array(getattr(args, "review_yaml_paths_json", "")),
                run_revision=getattr(args, "run_revision", None),
                review_digests=json.loads(getattr(args, "review_digests_json", "") or "{}"),
                acceptance=getattr(args, "acceptance", "agent_accepted"),
                human_confirmation=json.loads(args.human_confirmation_json) if getattr(args, "human_confirmation_json", "") else None,
            ),
            action=action,
        )
        return _with_current_next_actions(store, result.to_dict())
    raise ValueError(f"unsupported run flow: {run.flow}")


def _cmd_apply_worker(args: argparse.Namespace) -> dict[str, Any]:
    """Internal: the process behind a running relocate apply. Started only by resume."""
    config = RelocateApplyConfig(windows_ops_root=args.windows_ops_root, run_id=args.run_id)
    return RelocateWorkflowService().run_apply_worker(config, args.action, args.lock_fd)


def _cmd_status(args: argparse.Namespace) -> dict[str, Any]:
    store = _store(args.windows_ops_root)
    hints = _hints_status(getattr(args, "hints_path", "") or None)
    if args.run_id:
        run = store.read_run(args.run_id)
        return {
            "ok": True,
            "hints": hints,
            "run": _run_to_status(run, include_artifacts=args.include_artifacts, run_dir=store.run_dir(run.run_id),
                                  expired=expired_plan.find_expired([run]).get(run.run_id)),
        }

    runs_root = store.runs_root
    page: list[Any] = []
    full_runs: list[dict[str, Any]] = []
    if runs_root.exists():
        manifests = sorted(runs_root.glob("*/run.json"), key=lambda p: p.stat().st_mtime, reverse=True)
        for manifest in manifests:
            beyond_page = len(page) >= args.limit
            # Past the requested page only runs with an open gate matter; skip parsing the rest.
            if beyond_page and not args.include_artifacts and '"status": "open"' not in manifest.read_text(encoding="utf-8"):
                continue
            run = store.read_run(manifest.parent.name)
            full_runs.append(run.to_dict())
            if not beyond_page:
                page.append(run)
    # One probe for the whole page: each Windows process costs far more than the paths in it.
    expired = expired_plan.find_expired(page)
    runs = [_run_to_status(run, include_artifacts=args.include_artifacts, run_dir=store.run_dir(run.run_id),
                           expired=expired.get(run.run_id)) for run in page]
    open_gates = []
    open_gates_total = 0
    stale_open_gates = 0
    latest_artifacts = []
    for run in full_runs:
        review_gates = run.get("reviewGates") if isinstance(run.get("reviewGates"), dict) else {}
        for gate in review_gates.values():
            if isinstance(gate, dict) and gate.get("status") == "open":
                # A placed-metadata review (#209) stays actionable on a complete relocate run.
                placed_live = (gate.get("type") == "placed_metadata_review" and run.get("status") == "complete"
                               and not run.get("resolution"))
                if run.get("status") == "active" or placed_live:
                    open_gates_total += 1
                    # Newest runs first; the rest is only counted so the response stays bounded.
                    if len(open_gates) < args.limit:
                        open_gates.append({"runId": run.get("runId"), **gate})
                else:
                    stale_open_gates += 1
        artifacts = run.get("artifacts") if isinstance(run.get("artifacts"), dict) else {}
        for artifact in artifacts.values():
            if isinstance(artifact, dict):
                latest_artifacts.append({"runId": run.get("runId"), **artifact})
    idle_days = int(getattr(args, "idle_days", 0) or 0)
    result = {
        "ok": True,
        "hints": hints,
        "runs": runs,
        "openGates": open_gates,
        "openGatesTotal": open_gates_total,
        # Open gates of blocked/failed/complete runs: not actionable, counted so they are not hidden.
        # Close them with resumeAction "cancel_stale_gates" (blocked/failed) or "supersede_run" (active).
        "staleOpenGates": stale_open_gates,
        "latestArtifacts": latest_artifacts[: args.limit] if args.include_artifacts else [],
    }
    if idle_days:
        idle = idle_runs.idle_active_runs(store, idle_days)
        result["idleActiveRuns"] = {
            "idleDays": idle_days,
            "total": len(idle),
            "supersedable": sum(1 for item in idle if not item["protected"]),
            "runs": idle[: args.limit],
        }
    return result


def _cmd_inspect_artifact(args: argparse.Namespace) -> dict[str, Any]:
    store = _store(args.windows_ops_root)
    run = store.read_run(args.run_id)
    artifact = run.artifacts.get(args.artifact_id)
    if artifact is None:
        return {"ok": False, "error": f"artifact not found: {args.artifact_id}", "runId": args.run_id}
    payload = artifact.to_dict()
    path = Path(artifact.path)
    related_gates = [
        gate.to_dict()
        for gate in run.review_gates.values()
        if args.artifact_id in gate.artifact_ids
    ]
    out: dict[str, Any] = {
        "ok": True,
        "runId": args.run_id,
        "artifact": payload,
        "exists": path.exists(),
        "relatedGates": related_gates,
    }
    if args.include_content_preview and path.exists() and path.is_file():
        with path.open("r", encoding="utf-8", errors="replace") as f:
            out["contentPreview"] = f.read(args.preview_bytes)
    return out


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    start = sub.add_parser("start")
    start.add_argument("--flow", choices=["source_root", "relocate"], required=True)
    start.add_argument("--windows-ops-root", required=True)
    start.add_argument("--source-root", default="")
    start.add_argument("--ts-root", default="")
    start.add_argument("--dest-root", required=True)
    start.add_argument("--db", required=True)
    start.add_argument("--drive-routes-path", default="")
    start.add_argument("--run-id", default="")
    start.add_argument("--max-files-per-run", type=int, default=200)
    start.add_argument("--allow-needs-review", action="store_true")
    start.add_argument("--roots-json", default="[]")
    start.add_argument("--program-titles-json", default="[]")
    start.add_argument("--roots-file-path", default="")
    start.add_argument("--extensions-json", default="[]")
    start.add_argument("--limit", type=int, default=0)
    start.add_argument("--allow-unreviewed-metadata", action="store_true")
    start.add_argument("--queue-missing-metadata", action="store_true")
    start.add_argument("--write-metadata-queue-on-dry-run", action="store_true")
    start.add_argument("--scan-error-policy", choices=["warn", "fail", "threshold"], default="warn")
    start.add_argument("--scan-error-threshold", type=int, default=0)
    start.add_argument("--scan-retry-count", type=int, default=1)
    start.add_argument("--on-dst-exists", choices=["error", "rename_suffix"], default="error")
    start.add_argument("--skip-suspicious-title-check", action="store_true")

    resume = sub.add_parser("resume")
    resume.add_argument("--windows-ops-root", required=True)
    resume.add_argument("--db", default="")
    resume.add_argument("--run-id", required=True)
    resume.add_argument("--action", default="")
    resume.add_argument("--artifact-id", default="")
    resume.add_argument("--on-dst-exists", choices=["error", "rename_suffix"], default="")
    resume.add_argument("--superseded-by-run-id", default="")
    resume.add_argument("--reason", default="")
    resume.add_argument("--idle-days", type=int, default=0)
    resume.add_argument("--gate-id", default="")
    resume.add_argument("--selected-path-ids-json", default="")
    resume.add_argument("--held-path-ids-json", default="")
    resume.add_argument("--artifact-ids-json", default="")
    resume.add_argument("--review-yaml-paths-json", default="")
    resume.add_argument("--run-revision", type=int)
    resume.add_argument("--review-digests-json", default="")
    resume.add_argument("--acceptance", choices=["agent_accepted", "human_confirmed"], default="agent_accepted")
    resume.add_argument("--human-confirmation-json", default="")

    worker = sub.add_parser("apply-worker")
    worker.add_argument("--windows-ops-root", required=True)
    worker.add_argument("--run-id", required=True)
    worker.add_argument("--action", choices=apply_worker.WORKER_ACTIONS, required=True)
    worker.add_argument("--lock-fd", type=int, required=True)

    status = sub.add_parser("status")
    status.add_argument("--windows-ops-root", required=True)
    status.add_argument("--run-id", default="")
    status.add_argument("--limit", type=int, default=10)
    status.add_argument("--include-artifacts", action="store_true")
    status.add_argument("--idle-days", type=int, default=0)
    status.add_argument("--hints-path", default="")

    inspect = sub.add_parser("inspect-artifact")
    inspect.add_argument("--windows-ops-root", required=True)
    inspect.add_argument("--run-id", required=True)
    inspect.add_argument("--artifact-id", required=True)
    inspect.add_argument("--include-content-preview", action="store_true")
    inspect.add_argument("--preview-bytes", type=int, default=4096)
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        commands = {"start": _cmd_start, "resume": _cmd_resume, "apply-worker": _cmd_apply_worker,
                    "status": _cmd_status, "inspect-artifact": _cmd_inspect_artifact}
        # Helpers may log, but the protocol always has exactly one JSON object.
        with redirect_stdout(sys.stderr):
            payload = commands[args.command](args)
        _json_out(payload)
        return 0 if payload.get("ok") is True else 1
    except Exception as exc:
        _json_out({"ok": False, "error": str(exc), "exceptionType": type(exc).__name__})
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
