"""Detect sourceRoot move plans whose files have all left the source (issue #225).

A plan_ready run keeps offering its apply action until someone applies it. When a
later run moved the same files, that offer can no longer do anything useful.
A plan counts as expired only on positive evidence: every source is reported
missing while the drives and the source root are readable. An unreadable drive,
a failed probe or an unexpected plan row means "not known", never "expired".
"""

from __future__ import annotations

import json
from pathlib import Path, PureWindowsPath
from typing import Any, Callable, Iterable

from video_pipeline.platform.pathscan_common import canonicalize_windows_path
from video_pipeline.platform.windows_probe_batch import windows_entry_reader

from .models import ArtifactStatus, NextAction, WorkflowFlow, WorkflowPhase

EntryReader = Callable[[list[str]], dict[str, dict[str, Any]]]

RESUME_ACTION = "complete_expired_source_root_plan"
BATCH_SIZE = 256


def current_plan(run: Any) -> Any | None:
    """The newest available move plan of a plan_ready sourceRoot run."""
    if run.flow != WorkflowFlow.SOURCE_ROOT.value or run.phase != WorkflowPhase.PLAN_READY.value:
        return None
    plans = [run.artifacts[aid] for aid in run.artifact_ids
             if aid in run.artifacts and run.artifacts[aid].type == "source_root_move_plan"]
    if not plans or plans[-1].status != ArtifactStatus.AVAILABLE.value:
        return None
    return plans[-1]


def _plan_videos(plan_path: str | Path) -> list[tuple[str, str]]:
    """(src, dst) of every planned recording, for bundle rows and older flat rows."""
    videos = []
    for line in Path(plan_path).read_text(encoding="utf-8-sig").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        if "_meta" in row:
            continue
        members = row.get("members")
        video = next(m for m in members if m.get("kind") == "video") if members else row
        videos.append((str(video["src"]), str(video["dst"])))
    return videos


def find_expired(runs: Iterable[Any], reader: EntryReader | None = None) -> dict[str, dict[str, Any]]:
    """Expiry details by run id. Read-only; one Windows process serves up to BATCH_SIZE paths."""
    candidates = {}
    for run in runs:
        plan = current_plan(run)
        if plan is None:
            continue
        try:
            videos = _plan_videos(plan.path)
        except (OSError, ValueError, KeyError, TypeError, AttributeError, StopIteration):
            continue
        # The run may have been started with a /mnt/<drive> path; planning converts it the same way.
        source_root = PureWindowsPath(canonicalize_windows_path(str(run.config_snapshot.get("sourceRoot") or "")))
        if videos and source_root.drive:
            roots = {PureWindowsPath(src).anchor for src, _ in videos} | {str(source_root)}
            candidates[run.run_id] = (plan.id, videos, roots)
    if not candidates:
        return {}

    paths = list(dict.fromkeys(
        path for _, videos, roots in candidates.values()
        for path in (*sorted(roots), *(p for pair in videos for p in pair))))
    entries: dict[str, dict[str, Any]] = {}
    try:
        reader = reader or windows_entry_reader()
        for start in range(0, len(paths), BATCH_SIZE):
            entries.update(reader(paths[start:start + BATCH_SIZE]))
    except Exception:
        # status must still answer when Windows cannot be asked.
        return {}

    def kind(path: str) -> str | None:
        return (entries.get(path) or {}).get("kind")

    expired = {}
    for run_id, (plan_id, videos, roots) in candidates.items():
        if any(kind(root) != "directory" for root in roots):
            continue
        if any(kind(src) != "missing" for src, _ in videos):
            continue
        at_destination = sum(kind(dst) == "file" for _, dst in videos)
        expired[run_id] = {
            "reason": "all_sources_missing",
            "artifactId": plan_id,
            "planned": len(videos),
            "atDestination": at_destination,
            "notAtDestination": len(videos) - at_destination,
        }
    return expired


def completion_action(run_id: str, details: dict[str, Any]) -> NextAction:
    return NextAction(
        action="complete_expired_plan",
        label="Close expired sourceRoot plan without moving files",
        tool="video_pipeline_resume",
        params={"runId": run_id, "artifactId": details["artifactId"], "resumeAction": RESUME_ACTION},
        requires_human_input=False,
    )
