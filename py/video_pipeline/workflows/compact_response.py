"""Bounded start/resume responses (#222).

The run manifest keeps every record in full. A tool response carries only what this call
added or changed, plus counts. Nothing is dropped that cannot be read back: artifact records
come from inspect_artifact, gates and recorded diagnostics from status with includeArtifacts.
"""
from __future__ import annotations

import json
from typing import Any

MAX_TEXT = 200
MAX_VERBATIM_CHARS = 600
DETAILS_HINT = (
    "Only records added or changed by this call are listed. Full artifact metadata: "
    "video_pipeline_inspect_artifact. All gates and diagnostics: video_pipeline_status with "
    "runId and includeArtifacts=true."
)


def _size(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False))


def _compact_mapping(value: dict[str, Any]) -> dict[str, Any]:
    """Scalars verbatim, collections as counts, long text named but not repeated."""
    out: dict[str, Any] = {}
    omitted: list[str] = []
    for key, item in value.items():
        if isinstance(item, (list, dict)):
            if item:
                out[f"{key}Count"] = len(item)
        elif isinstance(item, str) and len(item) > MAX_TEXT:
            omitted.append(key)
        elif item is not None and item != "":
            out[key] = item
    if omitted:
        out["omittedFields"] = omitted
    return out


def _compact_artifact(artifact: dict[str, Any], seen: list[tuple[str, Any]]) -> dict[str, Any]:
    out = {key: artifact[key] for key in ("id", "type", "path", "status")}
    metadata = dict(artifact.get("metadata") or {})
    summary = metadata.pop("summary", None)
    if isinstance(summary, dict) and summary:
        # Plan, queue and diagnostics of one preview carry the same summary; state it once.
        same = next((aid for aid, other in seen if other == summary), None)
        if same:
            out["summarySameAs"] = same
        else:
            seen.append((artifact["id"], summary))
            out["summary"] = _compact_mapping(summary)
    if metadata:
        out["metadata"] = metadata if _size(metadata) <= MAX_VERBATIM_CHARS else _compact_mapping(metadata)
    return out


def _compact_gate(gate: dict[str, Any]) -> dict[str, Any]:
    if _size(gate.get("resolution") or {}) <= MAX_VERBATIM_CHARS:
        return gate
    return {**gate, "resolution": _compact_mapping(gate["resolution"])}


def _compact_diagnostic(diagnostic: dict[str, Any], recorded: list[dict[str, Any]]) -> dict[str, Any]:
    # A rejected call's diagnostic exists only in this response, so it is never shortened.
    if _size(diagnostic) <= MAX_VERBATIM_CHARS or diagnostic not in recorded:
        return diagnostic
    message = diagnostic["message"]
    return {
        **diagnostic,
        "message": message if len(message) <= MAX_TEXT * 2 else message[:MAX_TEXT * 2] + "...",
        "details": _compact_mapping(diagnostic.get("details") or {}),
    }


def compact_response(payload: dict[str, Any], before: dict[str, Any] | None,
                     after: dict[str, Any]) -> dict[str, Any]:
    """Reduce a full WorkflowResult payload to what changed between two run manifests."""
    before = before or {}
    old_artifacts = before.get("artifacts") or {}
    old_gates = before.get("reviewGates") or {}
    old_diagnostics = list(before.get("diagnostics") or [])
    recorded = after.get("diagnostics") or []

    artifacts = [a for a in payload["artifacts"] if old_artifacts.get(a["id"]) != a]
    gates = [g for g in payload["gates"] if g["status"] == "open" or old_gates.get(g["id"]) != g]
    diagnostics = []
    for item in payload["diagnostics"]:
        if item in old_diagnostics:
            old_diagnostics.remove(item)  # A repeat of an earlier problem is still news.
        else:
            diagnostics.append(item)

    seen: list[tuple[str, Any]] = []
    out = {
        **payload,
        "artifacts": [_compact_artifact(a, seen) for a in artifacts],
        "gates": [_compact_gate(g) for g in gates],
        "diagnostics": [_compact_diagnostic(d, recorded) for d in diagnostics],
        "totals": {
            "artifacts": len(after.get("artifacts") or {}),
            "gates": len(after.get("reviewGates") or {}),
            "diagnostics": len(recorded),
        },
        "detailsHint": DETAILS_HINT,
    }
    return out
