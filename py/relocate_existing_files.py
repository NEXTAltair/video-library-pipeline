#!/usr/bin/env python3
r"""Relocate existing files under arbitrary roots to current placement rules based on DB metadata.

- Dry-run: writes relocate_plan JSONL, no file moves
- Apply: executes Windows move plan via apply_move_plan.ps1 and updates DB paths
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import uuid
from pathlib import Path
from typing import Any

from video_pipeline.domain.review_provenance import confirmed_placement, is_agent_accepted_metadata
from db_helpers import latest_path_metadata, metadata_source_flags
from broadcast_frame_titles import reviewed_title_conflicts_with_filename
from video_pipeline.domain.series_order import parse_series_order
from run_metadata_batches_promptv1 import strip_suffix, _load_hints_with_status, _match_from_known_programs
from mediaops_schema import begin_immediate, connect_db, create_schema_if_needed, fetchone
from move_apply_stats import aggregate_move_apply
from path_placement_rules import (
    has_required_db_contract,
    load_drive_routes,
)
from plan_validation import (
    folder_title_from_path,
    validate_move_candidate,
)
from pathscan_common import (
    DEFAULT_EXTENSIONS,
    DEFAULT_SCAN_RETRY_COUNT,
    MAX_SUMMARY_WARNINGS,
    as_bool,
    canonicalize_windows_path,
    ensure_exts,
    iter_jsonl,
    now_iso,
    parse_json_arg,
    parse_simple_yaml_lists,
    path_id_for,
    safe_json,
    scan_files,
    split_win,
    ts_compact,
    normalize_win_for_id,
    windows_to_wsl_path,
    wsl_to_windows_path,
)
from windows_pwsh_bridge import run_pwsh_json
from video_pipeline.domain.routing_inventory import is_recording_path, is_excluded_media_path, title_in_scope, summarize_routing
from video_pipeline.domain.move_preflight import inspect_move, _mtime_timestamp
from video_pipeline.domain.relocate_probe import inspect_windows_moves
from video_pipeline.domain.companion_bundle import capture_bundle, parent_move_succeeded, companion_paths
from video_pipeline.workflows.relocate_metadata_scope import check_output, physical_paths
from video_pipeline.platform.resources import default_program_aliases
from video_pipeline.db.external_moves import find_external_moves, link_external_move, location_state
from video_pipeline.db.file_identity import ensure_identity_schema

MAX_SUMMARY_AUTOREGISTER_FILES = 100


def _inspect_one(src, dst, size, mtime, ops_root):
    """Original local/apply preflight: do not reuse planning evidence at apply."""
    def probe(source, destination):
        return run_pwsh_json(str(ops_root / "scripts" / "inspect_move.ps1"),
                             ["-Src", source, "-Dst", destination], normalize_args=False)

    precondition, reason = inspect_move(src, dst, {"size": size, "mtimeUtc": mtime}, windows_probe=probe)
    if reason:
        return None, reason
    try:
        bundle = capture_bundle(src, dst, windows_probe=probe)
    except (OSError, ValueError, KeyError) as exc:
        return None, str(exc)
    captured = bundle["members"][0]["precondition"]
    if (captured["size_bytes"] != precondition["size_bytes"] or
            abs(_mtime_timestamp(captured["mtime_utc"]) - _mtime_timestamp(precondition["mtime_utc"])) > 0.005):
        return None, "source_changed"
    return bundle, None


def metadata_needs_queue(md: dict[str, Any] | None) -> bool:
    if not md or not isinstance(md, dict):
        return True
    if not has_required_db_contract(md):
        return True
    if md.get("needs_review") is True:
        return True
    if not md.get("program_title"):
        return True
    if not md.get("air_date"):
        return True
    return False


def genre_unresolved_default_fallback(routes: Any, md: dict[str, Any], genre_route: str | None) -> bool:
    """True when routing fell back to the default destination only because genre is unknown.

    With genre routes configured, a missing genre (and no EPG/title/work evidence)
    makes ``build_routed_dest_path`` fall back to ``default_dest``. That is not a
    placement decision, so the file must not be judged ``already_correct`` or
    planned for a move there.
    """
    if not routes or not getattr(routes, "routes", None):
        return False
    if str(md.get("genre") or "").strip():
        return False
    if genre_route != "default":
        return False
    title = str(md.get("program_title") or "")
    if title and routes.resolve_work(title):
        return False
    return True


def parse_last_json_object(stdout: str) -> dict[str, Any] | None:
    for line in reversed((stdout or "").splitlines()):
        s = line.strip()
        if not s:
            continue
        try:
            obj = json.loads(s)
        except Exception:
            continue
        if isinstance(obj, dict):
            return obj
    return None


def mark_metadata_needs_review(
    con,
    path_id: str,
    md: dict[str, Any],
    md_source: str | None,
    reason: str,
) -> bool:
    if not isinstance(md, dict):
        return False
    next_md = dict(md)
    next_md["needs_review"] = True
    existing_reason = str(next_md.get("needs_review_reason") or "").strip()
    reason_parts = [p.strip() for p in existing_reason.split(",") if p.strip()]
    if reason not in reason_parts:
        reason_parts.append(reason)
    if reason_parts:
        next_md["needs_review_reason"] = ",".join(reason_parts)
    source = str(md_source or "llm")
    con.execute(
        """
        INSERT INTO path_metadata (path_id, source, data_json, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(path_id) DO UPDATE SET
          source=excluded.source,
          data_json=excluded.data_json,
          updated_at=excluded.updated_at
        """,
        (path_id, source, safe_json(next_md), now_iso()),
    )
    return True


def run_uv_python_json(script: Path, args: list[str], cwd: str | None = None) -> tuple[dict[str, Any] | None, str, str, int]:
    cp = subprocess.run(
        ["uv", "run", "python", str(script), *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        cwd=cwd,
    )
    stdout = cp.stdout or ""
    stderr = cp.stderr or ""
    return parse_last_json_object(stdout), stdout, stderr, int(cp.returncode or 0)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--windows-ops-root", required=True)
    ap.add_argument("--dest-root", required=True)
    ap.add_argument("--ts-root", default="", help="Recording/encoding intake excluded even under explicit scan roots")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument(
        "--register-unregistered-only",
        action="store_true",
        help="Register scanned paths missing from the DB without applying any move plan",
    )
    ap.add_argument("--roots-json", default="")
    ap.add_argument("--roots-file-path", default="")
    ap.add_argument("--program-titles-json", default="[]")
    ap.add_argument("--extensions-json", default="")
    ap.add_argument("--metadata-scope-file", help="Internal non-applying metadata review cohort")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--allow-needs-review", default="false")
    ap.add_argument(
        "--allow-unreviewed-metadata",
        default="false",
        help="Allow metadata outside human_reviewed/agent_accepted/llm to generate relocation plans",
    )
    ap.add_argument("--queue-missing-metadata", default="false")
    ap.add_argument("--write-metadata-queue-on-dry-run", default="false")
    ap.add_argument("--scan-error-policy", choices=["warn", "fail", "threshold"], default="warn")
    ap.add_argument("--scan-error-threshold", type=int, default=0)
    ap.add_argument("--scan-retry-count", type=int, default=DEFAULT_SCAN_RETRY_COUNT)
    ap.add_argument("--on-dst-exists", choices=["error", "rename_suffix"], default="error")
    ap.add_argument("--drive-routes", default="", help="Path to drive_routes.yaml for multi-dest routing")
    ap.add_argument(
        "--skip-suspicious-title-check",
        default="false",
        help="Skip suspicious program_title checks (swallowed/shortened title, subtitle separator)",
    )
    args = ap.parse_args()
    scope = None
    if args.metadata_scope_file is not None:
        if args.apply or args.register_unregistered_only:
            ap.error("a metadata review scope is dry-run only")
        scope = json.loads(Path(args.metadata_scope_file).read_text(encoding="utf-8"))
        if not isinstance(scope, dict) or not scope.get("selected"):
            ap.error("empty metadata review scope")
    program_titles = parse_json_arg(args.program_titles_json, [])
    if not isinstance(program_titles, list) or any(not isinstance(t, str) or not t.strip() for t in program_titles):
        raise SystemExit("program titles must be a JSON array of nonempty titles")
    program_titles = [t.strip() for t in program_titles]
    # Explicit routing configuration must not silently fall back to B.
    routes = load_drive_routes(windows_to_wsl_path(args.drive_routes)) if args.drive_routes else None

    db_path = windows_to_wsl_path(args.db)
    if not os.path.exists(db_path):
        raise SystemExit(f"DB not found: {args.db}")

    ops_root = Path(windows_to_wsl_path(args.windows_ops_root)).resolve()
    move_dir = ops_root / "move"
    llm_dir = ops_root / "llm"
    move_dir.mkdir(parents=True, exist_ok=True)
    llm_dir.mkdir(parents=True, exist_ok=True)

    dest_root_win = canonicalize_windows_path(args.dest_root)
    ops_root_win = canonicalize_windows_path(args.windows_ops_root)
    scripts_root_win = canonicalize_windows_path(str(ops_root / "scripts"))

    roots: list[str] = []
    roots_param = parse_json_arg(args.roots_json, None)
    if roots_param is not None:
        if not isinstance(roots_param, list):
            raise SystemExit("roots must be JSON array")
        roots = [windows_to_wsl_path(str(x)) for x in roots_param if str(x).strip()]
    else:
        rfp = str(args.roots_file_path or "").strip()
        if not rfp:
            raise SystemExit("roots or rootsFilePath is required")
        parsed = parse_simple_yaml_lists(Path(windows_to_wsl_path(rfp)))
        roots_yaml = parsed.get("roots", [])
        if not isinstance(roots_yaml, list):
            raise SystemExit("rootsFilePath must contain list key 'roots'")
        roots = [windows_to_wsl_path(str(x)) for x in roots_yaml if str(x).strip()]
        if not args.extensions_json.strip():
            yaml_ext = parsed.get("extensions", [])
            if isinstance(yaml_ext, list):
                args.extensions_json = safe_json(yaml_ext)

    if not roots:
        raise SystemExit("roots or rootsFilePath is required (no roots resolved)")
    roots_win = [canonicalize_windows_path(r) for r in roots]

    exts_raw = parse_json_arg(args.extensions_json, DEFAULT_EXTENSIONS)
    if exts_raw and not isinstance(exts_raw, list):
        raise SystemExit("extensions must be JSON array")
    extensions = ensure_exts(exts_raw if isinstance(exts_raw, list) else DEFAULT_EXTENSIONS)
    limit = max(0, int(args.limit or 0))
    allow_needs_review = as_bool(args.allow_needs_review, False)
    allow_unreviewed_metadata = as_bool(args.allow_unreviewed_metadata, False)
    queue_missing_metadata = as_bool(args.queue_missing_metadata, False)
    write_metadata_queue_on_dry_run = as_bool(args.write_metadata_queue_on_dry_run, False)
    scan_retry_count = max(0, int(args.scan_retry_count or DEFAULT_SCAN_RETRY_COUNT))
    skip_suspicious_title_check = as_bool(args.skip_suspicious_title_check, False)

    scanned, scan_warnings, scan_errors, fallback_stats = scan_files(
        roots=roots,
        exts=set(extensions),
        detect_corruption=False,
        read_bytes=4096,
        scan_retry_count=scan_retry_count,
        windows_ops_root=str(ops_root),
    )
    recording_root_excluded = sum(is_recording_path(sf.win_path, args.ts_root) for sf in scanned)
    scanned = [sf for sf in scanned if not is_excluded_media_path(sf.win_path, args.ts_root)]

    if args.apply or args.register_unregistered_only:
        con = connect_db(db_path)
        create_schema_if_needed(con)
    else:
        con = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True)
        con.row_factory = sqlite3.Row
    # One lookup pass avoids a full paths-table scan per media file.
    path_rows = {}
    expected_paths = set(scope["sources"].values()) if scope else set()
    for row in con.execute("SELECT p.path_id,p.path,m.program_title FROM paths p LEFT JOIN path_metadata m ON m.path_id=p.path_id"):
        path = normalize_win_for_id(row["path"])
        if path in expected_paths and path in path_rows:
            raise ValueError("ambiguous registered source in metadata scope")
        path_rows[path] = row
    if scope:
        if any(path not in path_rows or path_rows[path]["path_id"] != pid
               for pid, path in scope["sources"].items()):
            raise ValueError("registered source differs from approved metadata cohort")
        selected_paths = set(scope["selected"].values())
        reserved = set(scope["reserved"])
        for sf in scanned:
            if normalize_win_for_id(sf.win_path) not in selected_paths:
                reserved.update(physical_paths(sf.win_path))
        scope["reserved"] = sorted(reserved)
        scanned = [sf for sf in scanned if normalize_win_for_id(sf.win_path) in selected_paths]
    hints_path = default_program_aliases(Path(__file__).resolve().parent)
    alias_hints, _ = _load_hints_with_status(str(hints_path))
    holds = {}
    if con.execute("SELECT 1 FROM sqlite_master WHERE name='recording_holds'").fetchone():
        holds = {str(r["path_id"]): str(r["reason"]) for r in con.execute("SELECT path_id,reason FROM recording_holds WHERE resolved_at IS NULL")}
    file_states = {}
    if con.execute("SELECT 1 FROM sqlite_master WHERE name='path_file_state'").fetchone():
        file_states = {str(r["path_id"]): str(r["file_id"]) for r in con.execute("SELECT path_id,file_id FROM path_file_state")}

    ts = ts_compact()
    plan_path = move_dir / f"relocate_plan_{ts}.jsonl"
    apply_path = move_dir / f"relocate_apply_{ts}.jsonl"
    internal_move_plan_path = move_dir / f"_relocate_move_plan_internal_{ts}.jsonl"
    queue_path = llm_dir / f"relocate_metadata_queue_{ts}.jsonl"
    inventory_path = move_dir / f"relocate_routing_inventory_{ts}.json"

    rows_for_plan: list[dict[str, Any]] = []
    rows_for_move: list[dict[str, Any]] = []
    rows_for_autoreg: list[dict[str, Any]] = []
    queue_candidates: list[dict[str, Any]] = []
    plan_reason_map: dict[tuple[str | None, str | None, str | None], str] = {}

    registered_files = 0
    planned_moves = 0
    already_correct = 0
    unregistered_skipped = 0
    metadata_missing_skipped = 0
    missing_genre_skipped = 0
    invalid_contract_skipped = 0
    suspicious_program_title_skipped = 0
    needs_review_skipped = 0
    unreviewed_metadata_skipped = 0
    corrupt_candidates = 0
    dst_exists_errors = 0
    auto_registered_paths = 0
    auto_registered_observations = 0
    auto_registered_files_committed: list[dict[str, Any]] = []
    external_moves_linked: list[dict[str, Any]] = []
    external_move_reviews: list[dict[str, Any]] = []
    errors: list[str] = list(scan_errors)
    selected_files = 0
    held_skipped = 0
    metadata_mismatch_skipped = 0
    preflight_skipped = 0
    # A preview batches Windows observations; one PowerShell per row exceeds the call deadline.
    # Apply keeps the per-file preflight.
    native_preview = bool(not args.apply and fallback_stats.get("windowsFallbackUsed"))
    pending_preflight = []
    pending_rows = []
    candidate_info: dict[str, dict[str, Any]] = {}

    def record_preflight(plan_row, bundle, refusal):
        nonlocal preflight_skipped, planned_moves
        if refusal:
            preflight_skipped += 1
            plan_row.pop("file_id")
            plan_row.pop("air_date")
            plan_row.update(status="skipped", reason=refusal)
            return
        precondition = bundle["members"][0]["precondition"]
        plan_row.update(status="planned", reason="recompute_destination", precondition=precondition, **bundle)
        planned_moves += 1
        row_move = {k: plan_row[k] for k in ("path_id", "src", "dst", "precondition", "file_id")}
        row_move.update(bundle)
        rows_for_move.append(row_move)
        plan_reason_map[(plan_row["path_id"], plan_row["src"], plan_row["dst"])] = plan_row["reason"]

    try:
        for sf in scanned:
            path_row = path_rows.get(normalize_win_for_id(sf.win_path))
            if scope:
                for previous in scope.get("observedMtimes", {}).get(path_row["path_id"], []):
                    if not sf.mtime_utc or abs(_mtime_timestamp(previous) - _mtime_timestamp(sf.mtime_utc)) > 0.005:
                        raise ValueError("selected recording changed since metadata review")
            title = str(path_row["program_title"] or "") if path_row else ""
            in_scope, title_mismatch = title_in_scope(program_titles, title, str(sf.name or ""))
            if not in_scope:
                continue
            if limit > 0 and selected_files >= limit:
                break
            selected_files += 1
            candidate_info[normalize_win_for_id(sf.win_path)] = {"size_bytes": sf.size, "mtimeUtc": sf.mtime_utc,
                                                               "program_title": title or None}
            # Owner numbering (ゴジラ#03 …) is recognized only inside a curated series folder,
            # so an ordinary episode marker elsewhere is never mistaken for it.
            series_order = None
            if routes and routes.movie_grouping and routes.movie_grouping.series_containing(sf.win_path):
                series_order = parse_series_order(strip_suffix(str(sf.name or "")))
            if series_order:
                candidate_info[normalize_win_for_id(sf.win_path)].update(series_order.metadata_fields())
            ts_row = now_iso()
            pid = str(path_row["path_id"]) if path_row else None
            if pid in holds:
                held_skipped += 1
                rows_for_plan.append({"path_id": pid, "src": sf.win_path, "status": "skipped",
                                      "reason": "recording_hold", "hold_reason": holds[pid], "ts": ts_row})
                continue
            if title_mismatch:
                metadata_mismatch_skipped += 1
                rows_for_plan.append({"path_id": pid, "src": sf.win_path, "status": "skipped",
                                      "reason": "program_title_mismatch", "ts": ts_row})
                continue
            if sf.corrupt_candidate or sf.size == 0:
                corrupt_candidates += 1
                rows_for_plan.append(
                    {
                        "src": sf.win_path,
                        **({"path_id": pid} if scope else {}),
                        "status": "error",
                        "reason": f"corrupt_candidate:{sf.corrupt_reason or 'size_zero'}",
                        "ts": ts_row,
                    }
                )
                continue

            if not path_row:
                unregistered_skipped += 1
                pending_auto = bool(args.apply or args.register_unregistered_only)
                rows_for_plan.append(
                    {
                        "src": sf.win_path,
                        "status": "skipped",
                        "reason": "unregistered_path",
                        "auto_register_on_apply": pending_auto,
                        "ts": ts_row,
                    }
                )
                if pending_auto:
                    pid = path_id_for(sf.win_path)
                    drive, dir_path, name, ext = split_win(sf.win_path)
                    rows_for_autoreg.append(
                        {
                            "path_id": pid,
                            "path": sf.win_path,
                            "drive": drive,
                            "dir": dir_path,
                            "name": name or sf.name,
                            "ext": ext or sf.ext,
                            "size_bytes": int(sf.size or 0),
                            "mtime_utc": sf.mtime_utc,
                            "type": "file",
                        }
                    )
                    if queue_missing_metadata:
                        queue_candidates.append(
                            {"path_id": pid, "path": sf.win_path, "name": sf.name, "mtime_utc": sf.mtime_utc}
                        )
                continue

            registered_files += 1
            path_id = str(path_row["path_id"])
            md, md_source = latest_path_metadata(con, path_id)
            if md is None:
                metadata_missing_skipped += 1
                rows_for_plan.append(
                    {"path_id": path_id, "src": sf.win_path, "status": "skipped", "reason": "missing_metadata", "ts": ts_row}
                )
                if queue_missing_metadata:
                    queue_candidates.append(
                        {"path_id": path_id, "path": sf.win_path, "name": sf.name, "mtime_utc": sf.mtime_utc}
                    )
                continue

            is_human_reviewed, is_llm = metadata_source_flags(md, md_source)
            is_review_accepted = is_human_reviewed or is_agent_accepted_metadata(md_source, md)

            # A reviewer already decided this file belongs here (#215): no route, genre
            # or title check may turn that back into a move or a review.
            confirmed = confirmed_placement(md, sf.win_path) if is_review_accepted and not md.get("needs_review") else None
            if confirmed:
                already_correct += 1
                rows_for_plan.append({"path_id": path_id, "src": sf.win_path, "dst": sf.win_path,
                                      "status": "skipped", "reason": "already_correct",
                                      "placement": "confirmed", "placement_note": confirmed.get("note"),
                                      "program_title": md.get("program_title"),
                                      "air_date": md.get("air_date"), "ts": ts_row})
                continue

            recording_base = series_order.rest if series_order else strip_suffix(str(sf.name or ""))
            canonical = _match_from_known_programs(recording_base, None, alias_hints)
            if reviewed_title_conflicts_with_filename(str(md.get("program_title") or ""), recording_base, canonical):
                suspicious_program_title_skipped += 1
                rows_for_plan.append({"path_id": path_id, "src": sf.win_path, "status": "skipped",
                                      "reason": "suspicious_program_title", "ts": ts_row,
                                      "program_title": md.get("program_title")})
                if queue_missing_metadata:
                    queue_candidates.append({"path_id": path_id, "path": sf.win_path,
                                             "name": sf.name, "mtime_utc": sf.mtime_utc})
                continue

            if not is_human_reviewed and not is_llm and not is_agent_accepted_metadata(md_source, md) and not allow_unreviewed_metadata:
                unreviewed_metadata_skipped += 1
                rows_for_plan.append(
                    {
                        "path_id": path_id,
                        "src": sf.win_path,
                        "status": "skipped",
                        "reason": "unreviewed_metadata",
                        "metadata_source": md_source,
                        "ts": ts_row,
                    }
                )
                if queue_missing_metadata:
                    queue_candidates.append(
                        {"path_id": path_id, "path": sf.win_path, "name": sf.name, "mtime_utc": sf.mtime_utc}
                    )
                continue

            vr = validate_move_candidate(
                sf.win_path, md,
                allow_needs_review=allow_needs_review,
                check_swallowed_title=not skip_suspicious_title_check and not is_review_accepted,
                check_subtitle_separator=not skip_suspicious_title_check and not is_review_accepted,
                routes=routes,
                dest_root=dest_root_win if not routes else None,
            )
            if not vr.ok:
                skip_reason = vr.skip_reason or "unknown"
                # Counter increments
                if skip_reason == "needs_review":
                    needs_review_skipped += 1
                elif skip_reason in ("suspicious_program_title", "suspicious_program_title_shortened",
                                     "subtitle_separator_in_program_title"):
                    suspicious_program_title_skipped += 1
                else:
                    invalid_contract_skipped += 1
                # Mark for review in apply mode
                if args.apply and skip_reason in ("suspicious_program_title", "suspicious_program_title_shortened"):
                    if is_llm:
                        mark_metadata_needs_review(con, path_id, md, md_source, f"relocate_{skip_reason}")
                elif args.apply and skip_reason == "subtitle_separator_in_program_title":
                    mark_metadata_needs_review(con, path_id, md, md_source, f"relocate_{skip_reason}")
                # Plan row
                plan_row_skip: dict[str, Any] = {
                    "path_id": path_id,
                    "src": sf.win_path,
                    "status": "skipped",
                    "reason": skip_reason,
                    "metadata_source": md_source,
                    "ts": ts_row,
                }
                if skip_reason in ("suspicious_program_title", "suspicious_program_title_shortened",
                                   "subtitle_separator_in_program_title"):
                    plan_row_skip["program_title"] = md.get("program_title")
                    plan_row_skip["folderTitle"] = folder_title_from_path(sf.win_path)
                rows_for_plan.append(plan_row_skip)
                # Queue candidates
                if queue_missing_metadata:
                    # For dest-build errors, only queue if metadata actually needs reprocessing
                    should_queue = skip_reason in (
                        "invalid_metadata_contract", "needs_review", "missing_required_fields",
                        "suspicious_program_title", "suspicious_program_title_shortened",
                        "subtitle_separator_in_program_title",
                    ) or metadata_needs_queue(md)
                    if should_queue:
                        queue_candidates.append(
                            {"path_id": path_id, "path": sf.win_path, "name": sf.name, "mtime_utc": sf.mtime_utc}
                        )
                continue

            # Applies to reviewed rows too: legacy human_reviewed rows (e.g. source=llm with
            # human_reviewed=1) can lack genre, and the default fallback is not a placement decision.
            if genre_unresolved_default_fallback(routes, md, vr.genre_route):
                missing_genre_skipped += 1
                rows_for_plan.append(
                    {
                        "path_id": path_id,
                        "src": sf.win_path,
                        "status": "skipped",
                        "reason": "missing_genre",
                        "metadata_source": md_source,
                        "program_title": md.get("program_title"),
                        "ts": ts_row,
                    }
                )
                if queue_missing_metadata:
                    queue_candidates.append(
                        {"path_id": path_id, "path": sf.win_path, "name": sf.name, "mtime_utc": sf.mtime_utc}
                    )
                continue

            dst = canonicalize_windows_path(vr.dst)
            if sf.win_path.lower() == dst.lower():
                already_correct += 1
                rows_for_plan.append(
                    {
                        "path_id": path_id,
                        "src": sf.win_path,
                        "dst": dst,
                        "status": "skipped",
                        "reason": "already_correct",
                        "program_title": md.get("program_title"),
                        "air_date": md.get("air_date"),
                        "genre_route": vr.genre_route,
                        "ts": ts_row,
                    }
                )
                continue

            plan_row = {"path_id": path_id, "src": sf.win_path, "dst": dst,
                        "ts": ts_row, "program_title": md.get("program_title"),
                        "air_date": md.get("air_date"), "file_id": file_states.get(path_id)}
            if vr.genre_route:
                plan_row["genre_route"] = vr.genre_route
            rows_for_plan.append(plan_row)
            if native_preview:
                pending_preflight.append((sf.win_path, dst, sf.size, sf.mtime_utc))
                pending_rows.append(plan_row)
            else:
                record_preflight(plan_row, *_inspect_one(sf.win_path, dst, sf.size, sf.mtime_utc, ops_root))

        # Skip metadata holds and already-correct files before any physical
        # probes. Fill the reserved plan rows without reordering the scan.
        if pending_preflight:
            observations = inspect_windows_moves(pending_preflight)
            for plan_row, (bundle, refusal) in zip(pending_rows, observations, strict=True):
                record_preflight(plan_row, bundle, refusal)

        # No arbitrary winner when two sources resolve to the same destination.
        destination_counts: dict[str, int] = {}
        def destination_keys(row):
            return {normalize_win_for_id(p) for p in [row["dst"], *companion_paths(row["dst"]).values()]}

        for row in rows_for_move:
            for key in destination_keys(row):
                destination_counts[key] = destination_counts.get(key, 0) + 1
        for row in rows_for_plan:
            row.update({k: v for k, v in candidate_info[normalize_win_for_id(row["src"])].items() if k not in row})
            if row["status"] == "planned" and any(destination_counts.get(key, 0) > 1 for key in destination_keys(row)):
                row.update(status="skipped", reason="destination_collision_in_plan")
                planned_moves -= 1
                preflight_skipped += 1
        rows_for_move = [r for r in rows_for_move if all(destination_counts[key] == 1 for key in destination_keys(r))]
        if scope:
            check_output(scope, rows_for_plan)
            check_output(scope, queue_candidates, queue=True)
        routing_inventory = summarize_routing(rows_for_plan, roots_win, scanned, program_titles)
        routing_inventory.update({"excludedRecordingRoot": args.ts_root, "recordingRootExcludedFiles": recording_root_excluded})
        inventory_path.write_text(json.dumps(routing_inventory, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        # commit any mark_metadata_needs_review writes (apply mode only)
        if args.apply:
            con.commit()

        with plan_path.open("w", encoding="utf-8") as w:
            w.write(
                safe_json(
                    {
                        "_meta": {
                            "kind": "relocate_plan",
                            "generated_at": now_iso(),
                            "db": db_path,
                            "dest_root": dest_root_win,
                            "roots": roots_win,
                            "program_titles": program_titles,
                            "apply": bool(args.apply),
                            "allow_needs_review": allow_needs_review,
                            "allow_unreviewed_metadata": allow_unreviewed_metadata,
                            "queue_missing_metadata": queue_missing_metadata,
                            "skip_suspicious_title_check": skip_suspicious_title_check,
                            "extensions": extensions,
                            "on_dst_exists": str(args.on_dst_exists),
                        }
                    }
                )
                + "\n"
            )
            for row in rows_for_plan:
                w.write(safe_json(row) + "\n")

        raw_move_apply_path: str | None = None
        relocate_apply_rows: list[dict[str, Any]] = []
        moved_files = 0
        db_updated_paths = 0
        metadata_queue_path: str | None = None
        internal_move_plan_out: str | None = None

        should_register_unregistered = bool(args.apply or args.register_unregistered_only)
        if should_register_unregistered and rows_for_autoreg:
            prereg_run_id = str(uuid.uuid4())
            try:
                prereg_auto_registered_paths = 0
                prereg_auto_registered_observations = 0
                prereg_auto_registered_files: list[dict[str, Any]] = []
                prereg_linked: list[dict[str, Any]] = []
                ensure_identity_schema(con)
                con.commit()
                links, move_reviews = find_external_moves(
                    con, rows_for_autoreg,
                    unregistered=[{"path": sf.win_path, "size_bytes": int(sf.size or 0), "mtime_utc": sf.mtime_utc}
                                  for sf in scanned if normalize_win_for_id(sf.win_path) not in path_rows],
                    scanned_paths=[sf.win_path for sf in scanned],
                    probe=location_state,
                )
                begin_immediate(con)
                con.execute(
                    """
                    INSERT INTO runs (run_id, kind, target_root, started_at, finished_at, tool_version, notes)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        prereg_run_id,
                        "relocate_preregister",
                        dest_root_win,
                        now_iso(),
                        None,
                        "relocate_existing_files.py",
                        f"roots={len(roots)} autoreg={len(rows_for_autoreg)}",
                    ),
                )
                for row in rows_for_autoreg:
                    pid = str(row["path_id"])
                    pth = str(row["path"])
                    source = links.get(pth)
                    if source:
                        pid = link_external_move(con, row, source, prereg_run_id)
                        prereg_linked.append({"path_id": pid, "path": pth, "previousPathId": source["path_id"],
                                              "previousPath": source["path"]})
                        con.execute("INSERT INTO observations (run_id, path_id, size_bytes, mtime_utc, type, name_flags) "
                                    "VALUES (?, ?, ?, ?, ?, NULL)",
                                    (prereg_run_id, pid, int(row["size_bytes"]), row["mtime_utc"], row["type"]))
                        continue
                    con.execute(
                        """
                        INSERT INTO paths (path_id, path, drive, dir, name, ext, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(path_id) DO UPDATE SET
                          path=excluded.path,
                          drive=excluded.drive,
                          dir=excluded.dir,
                          name=excluded.name,
                          ext=excluded.ext,
                          updated_at=excluded.updated_at
                        """,
                        (
                            pid,
                            pth,
                            row.get("drive"),
                            row.get("dir"),
                            row.get("name"),
                            row.get("ext"),
                            now_iso(),
                            now_iso(),
                        ),
                    )
                    prereg_auto_registered_paths += 1
                    con.execute(
                        """
                        INSERT INTO observations (run_id, path_id, size_bytes, mtime_utc, type, name_flags)
                        VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT(run_id, path_id) DO UPDATE SET
                          size_bytes=excluded.size_bytes,
                          mtime_utc=excluded.mtime_utc,
                          type=excluded.type,
                          name_flags=excluded.name_flags
                        """,
                        (
                            prereg_run_id,
                            pid,
                            int(row.get("size_bytes") or 0),
                            row.get("mtime_utc"),
                            row.get("type"),
                            None,
                        ),
                    )
                    prereg_auto_registered_observations += 1
                    con.execute(
                        """
                        INSERT INTO events (run_id, ts, kind, src_path_id, dst_path_id, detail_json, ok, error)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            prereg_run_id,
                            now_iso(),
                            "relocate_register",
                            pid,
                            None,
                            safe_json({"path": pth, "op": "register_missing_path_for_relocate",
                                       **({"externalMoveReview": move_reviews[pth]} if pth in move_reviews else {})}),
                            1,
                            None,
                        ),
                    )
                    prereg_auto_registered_files.append(
                        {
                            "path_id": pid,
                            "path": pth,
                            "name": row.get("name"),
                            "size_bytes": int(row.get("size_bytes") or 0),
                            "mtime_utc": row.get("mtime_utc"),
                        }
                    )
                con.execute("UPDATE runs SET finished_at=? WHERE run_id=?", (now_iso(), prereg_run_id))
                con.commit()
                auto_registered_paths += prereg_auto_registered_paths
                auto_registered_observations += prereg_auto_registered_observations
                auto_registered_files_committed.extend(prereg_auto_registered_files)
                external_moves_linked.extend(prereg_linked)
                external_move_reviews.extend(move_reviews.values())
                # Linked files keep their accepted metadata; only a file that never had any stays queued.
                linked_ids = {row["path"]: row["path_id"] for row in prereg_linked}
                queue_candidates[:] = [
                    {**row, "path_id": linked_ids[row["path"]]} if row["path"] in linked_ids else row
                    for row in queue_candidates
                    if row["path"] not in linked_ids or not con.execute(
                        "SELECT 1 FROM path_metadata WHERE path_id=?", (linked_ids[row["path"]],)).fetchone()
                ]
            except Exception as e:
                con.rollback()
                errors.append(f"relocate auto-register failed: {e}")

        if args.apply and rows_for_move:

            if errors:
                raw_move_apply_path = None
                internal_move_plan_out = None
                moved_files = 0
                db_updated_paths = 0
            else:
                with internal_move_plan_path.open("w", encoding="utf-8") as w:
                    w.write(safe_json({"_meta": {"kind": "relocate_move_plan_internal", "generated_at": now_iso()}}) + "\n")
                    for row in rows_for_move:
                        w.write(safe_json(row) + "\n")
                internal_move_plan_out = str(internal_move_plan_path)

                apply_meta = run_pwsh_json(
                    scripts_root_win + r"\apply_move_plan.ps1",
                    [
                        "-PlanJsonl",
                        wsl_to_windows_path(str(internal_move_plan_path)),
                        "-OpsRoot",
                        ops_root_win,
                        "-OnDstExists",
                        str(args.on_dst_exists),
                    ],
                )
                raw_move_apply_win = str(apply_meta.get("out_jsonl") or "")
                raw_move_apply_path = windows_to_wsl_path(raw_move_apply_win) if raw_move_apply_win else None
                if not raw_move_apply_path or not os.path.exists(raw_move_apply_path):
                    errors.append("apply_move_plan.ps1 did not return valid out_jsonl")
                else:
                    for rec in iter_jsonl(raw_move_apply_path):
                        if rec.get("op") != "move":
                            continue
                        path_id = str(rec.get("path_id") or "") or None
                        src = str(rec.get("src") or "") or None
                        dst = str(rec.get("dst") or "") or None
                        ok = parent_move_succeeded(rec)
                        err = str(rec.get("error") or "") if rec.get("error") is not None else None
                        if (err or "") == "dst_exists":
                            dst_exists_errors += 1
                        if ok:
                            moved_files += 1
                        relocate_apply_rows.append(
                            {
                                "path_id": path_id,
                                "src": src,
                                "dst": dst,
                                "ok": ok,
                                "status": "moved" if ok else "error",
                                "error": err,
                                "reason": plan_reason_map.get((path_id, src, dst), "recompute_destination"),
                                "ts": rec.get("ts") or now_iso(),
                            }
                        )

                    if any(not bool(r.get("ok")) for r in relocate_apply_rows):
                        fail_count = sum(1 for r in relocate_apply_rows if not bool(r.get("ok")))
                        errors.append(f"move apply had failures: {fail_count}")

                    here = Path(__file__).resolve().parent
                    db_res, db_stdout, db_stderr, db_rc = run_uv_python_json(
                        here / "update_db_paths_from_move_apply.py",
                        [
                            "--db",
                            db_path,
                            "--applied",
                            str(raw_move_apply_path),
                            "--run-kind",
                            "relocate",
                            "--notes",
                            f"relocate_existing_files {Path(str(raw_move_apply_path)).name}",
                        ],
                        cwd=str(here),
                    )
                    if db_rc != 0:
                        errors.append(f"update_db_paths_from_move_apply failed rc={db_rc}: {(db_stderr or db_stdout).strip()}")
                        db_update_meta = {
                            "ok": False,
                            "exitCode": db_rc,
                            "stdout": db_stdout,
                            "stderr": db_stderr,
                        }
                    else:
                        db_updated_paths = int((db_res or {}).get("updated") or 0)
                        db_update_meta = {
                            "ok": True,
                            "exitCode": db_rc,
                            "result": db_res,
                        }

                    with apply_path.open("w", encoding="utf-8") as w:
                        w.write(
                            safe_json(
                                {
                                    "_meta": {
                                        "kind": "relocate_apply",
                                        "generated_at": now_iso(),
                                        "relocate_plan": str(plan_path),
                                        "raw_move_apply": str(raw_move_apply_path),
                                        "db_update": db_update_meta,
                                        "run_kind": "relocate",
                                    }
                                }
                            )
                            + "\n"
                        )
                        for row in relocate_apply_rows:
                            w.write(safe_json(row) + "\n")

        elif args.apply:
            # Apply requested but no candidate rows; still emit empty apply audit file.
            with apply_path.open("w", encoding="utf-8") as w:
                w.write(
                    safe_json(
                        {
                            "_meta": {
                                "kind": "relocate_apply",
                                "generated_at": now_iso(),
                                "relocate_plan": str(plan_path),
                                "raw_move_apply": None,
                                "db_update": {"ok": True, "result": {"updated": 0, "events": 0, "run_kind": "relocate"}},
                                "run_kind": "relocate",
                                "rows": 0,
                            }
                        }
                    )
                    + "\n"
                )
            internal_move_plan_out = None
            raw_move_apply_path = None
            moved_files = 0
            db_updated_paths = 0

        metadata_queue_planned_count = len(queue_candidates) if queue_missing_metadata else 0
        should_write_metadata_queue = bool(
            queue_missing_metadata and queue_candidates and (args.apply or write_metadata_queue_on_dry_run)
        )
        if should_write_metadata_queue:
            metadata_queue_path = str(queue_path)
            with queue_path.open("w", encoding="utf-8") as w:
                w.write(
                    safe_json(
                        {
                            "_meta": {
                                "kind": "relocate_metadata_queue",
                                "generated_at": now_iso(),
                                "source": "relocate_existing_files.py",
                                "rows": len(queue_candidates),
                                "apply": bool(args.apply),
                                "write_on_dry_run": bool(write_metadata_queue_on_dry_run),
                            }
                        }
                    )
                    + "\n"
                )
                for row in queue_candidates:
                    w.write(safe_json(row) + "\n")

        if args.scan_error_policy == "fail" and scan_warnings:
            errors.append(f"scan warnings treated as fatal by policy=fail: count={len(scan_warnings)}")
        if args.scan_error_policy == "threshold":
            threshold = max(0, int(args.scan_error_threshold or 0))
            if threshold <= 0:
                errors.append("scanErrorThreshold must be > 0 when scanErrorPolicy=threshold")
            elif len(scan_warnings) > threshold:
                errors.append(f"scan warnings exceeded threshold: {len(scan_warnings)} > {threshold}")

        warning_count = len(scan_warnings)
        warnings_out = scan_warnings
        warnings_truncated = False
        if warning_count > MAX_SUMMARY_WARNINGS:
            warnings_out = scan_warnings[:MAX_SUMMARY_WARNINGS]
            warnings_truncated = True

        auto_registered_files_out = auto_registered_files_committed
        auto_registered_files_truncated = False
        if len(auto_registered_files_out) > MAX_SUMMARY_AUTOREGISTER_FILES:
            auto_registered_files_out = auto_registered_files_out[:MAX_SUMMARY_AUTOREGISTER_FILES]
            auto_registered_files_truncated = True

        requires_metadata_preparation = (
            metadata_queue_planned_count > 0 or suspicious_program_title_skipped > 0 or missing_genre_skipped > 0
        )
        requires_human_review = bool(
            requires_metadata_preparation or needs_review_skipped > 0 or unreviewed_metadata_skipped > 0
        )
        can_proceed_to_relocate_apply = bool(
            (not args.apply)
            and planned_moves > 0
            and metadata_queue_planned_count == 0
            and suspicious_program_title_skipped == 0
            and needs_review_skipped == 0
            and unreviewed_metadata_skipped == 0
            and len(errors) == 0
        )

        if len(errors) > 0:
            outcome_type = "error"
        elif args.apply and planned_moves > 0 and moved_files > 0 and moved_files == planned_moves:
            outcome_type = "apply_completed"
        elif args.apply and planned_moves > 0 and moved_files == 0:
            outcome_type = "apply_failed_no_moves"
        elif args.apply and requires_metadata_preparation and planned_moves == 0:
            outcome_type = "metadata_preparation_required"
        elif (not args.apply) and requires_metadata_preparation and planned_moves == 0:
            outcome_type = "metadata_preparation_required"
        elif (not args.apply) and planned_moves > 0:
            outcome_type = "plan_ready_for_apply"
        elif already_correct > 0 and planned_moves == 0 and metadata_queue_planned_count == 0 and suspicious_program_title_skipped == 0:
            outcome_type = "already_correct_or_no_action_needed"
        else:
            outcome_type = "no_action_needed"

        next_actions: list[str] = []
        if metadata_queue_planned_count > 0:
            if metadata_queue_path:
                next_actions.append(
                    "Run video_pipeline_reextract using metadataQueuePath, then export YAML, perform human review, apply reviewed metadata, and rerun relocate."
                )
            elif (not args.apply) and (not write_metadata_queue_on_dry_run):
                next_actions.append(
                    "Rerun relocate with writeMetadataQueueOnDryRun=true or use video_pipeline_prepare_relocate_metadata to generate the queue and start extraction."
                )
            next_actions.append(
                "Do not treat this as physical-move failure: move-decision metadata is missing for some files."
            )
        if suspicious_program_title_skipped > 0:
            next_actions.append(
                "Some machine-extracted program titles look suspicious (swallowed or shortened vs folder title, or subtitle separator); regenerate/review metadata before relocate apply."
            )
        if unreviewed_metadata_skipped > 0:
            next_actions.append(
                "Some files were skipped because latest metadata source is not human_reviewed, agent_accepted or llm; review/apply metadata, or rerun with allowUnreviewedMetadata=true only when intentionally accepting other sources."
            )
        if (not args.apply) and unregistered_skipped > 0:
            next_actions.append(
                "If desired, rerun relocate with apply=true to auto-register unregistered files into DB tracking (paths/observations/events); this does not move them until metadata exists."
            )
        if can_proceed_to_relocate_apply:
            next_actions.append("Review relocate plan and rerun with apply=true to perform physical relocation.")
        if args.apply and planned_moves > 0 and moved_files < planned_moves:
            next_actions.append(
                "Inspect relocate_apply and move_apply JSONL files for error breakdown (e.g., src_not_found, dst_exists) before retrying."
            )

        move_apply_stats = aggregate_move_apply(raw_move_apply_path) if raw_move_apply_path else None

        summary = {
            "ok": len(errors) == 0,
            "tool": "video_pipeline_relocate_existing_files",
            "apply": bool(args.apply),
            "registerUnregisteredOnly": bool(args.register_unregistered_only),
            "db": db_path,
            "destRoot": dest_root_win,
            "roots": roots_win,
            "programTitles": program_titles,
            "selectedFiles": selected_files,
            "routingInventoryPath": str(inventory_path),
            "heldSkipped": held_skipped,
            "metadataMismatchSkipped": metadata_mismatch_skipped,
            "preflightSkipped": preflight_skipped,
            "planPath": str(plan_path),
            "applyPath": str(apply_path) if args.apply else None,
            "metadataQueuePath": metadata_queue_path,
            "writeMetadataQueueOnDryRun": bool(write_metadata_queue_on_dry_run),
            "internalMovePlanPath": internal_move_plan_out if args.apply else None,
            "scannedFiles": len(scanned),
            "excludedRecordingRoot": args.ts_root,
            "recordingRootExcludedFiles": recording_root_excluded,
            "registeredFiles": registered_files,
            "plannedMoves": planned_moves,
            "movedFiles": moved_files if args.apply else 0,
            "dbUpdatedPaths": db_updated_paths if args.apply else 0,
            "alreadyCorrect": already_correct,
            "unregisteredSkipped": unregistered_skipped,
            "externalMovesLinked": len(external_moves_linked),
            "externalMoves": external_moves_linked[:MAX_SUMMARY_AUTOREGISTER_FILES],
            "externalMoveReviewCount": len(external_move_reviews),
            "externalMoveReviews": external_move_reviews[:MAX_SUMMARY_AUTOREGISTER_FILES],
            "autoRegisteredPaths": auto_registered_paths if should_register_unregistered else 0,
            "autoRegisteredObservations": auto_registered_observations if should_register_unregistered else 0,
            "autoRegisteredFiles": auto_registered_files_out if should_register_unregistered else [],
            "autoRegisteredFilesTruncated": (
                bool(auto_registered_files_truncated) if should_register_unregistered else False
            ),
            "metadataMissingSkipped": metadata_missing_skipped,
            "missingGenreSkipped": missing_genre_skipped,
            "invalidContractSkipped": invalid_contract_skipped,
            "suspiciousProgramTitleSkipped": suspicious_program_title_skipped,
            "needsReviewSkipped": needs_review_skipped,
            "unreviewedMetadataSkipped": unreviewed_metadata_skipped,
            "corruptCandidates": corrupt_candidates,
            "dstExistsErrors": dst_exists_errors,
            "moveApplyStats": move_apply_stats,
            "metadataQueuePlannedCount": metadata_queue_planned_count,
            "requiresMetadataPreparation": bool(requires_metadata_preparation),
            "requiresHumanReview": bool(requires_human_review),
            "canProceedToRelocateApply": bool(can_proceed_to_relocate_apply),
            "outcomeType": outcome_type,
            "scanErrorPolicy": args.scan_error_policy,
            "scanErrorThreshold": int(args.scan_error_threshold or 0),
            "scanRetryCount": scan_retry_count,
            "onDstExists": str(args.on_dst_exists),
            "warningCount": warning_count,
            "warningsTruncated": warnings_truncated,
            "warnings": warnings_out,
            "windowsFallbackUsed": bool(fallback_stats.get("windowsFallbackUsed")),
            "windowsFallbackDirs": int(fallback_stats.get("windowsFallbackDirs") or 0),
            "windowsFallbackFiles": int(fallback_stats.get("windowsFallbackFiles") or 0),
            "windowsFallbackErrorCount": int(fallback_stats.get("windowsFallbackErrorCount") or 0),
            "nextActions": next_actions,
            "errors": errors,
        }
        print(safe_json(summary))
        return 0 if summary["ok"] else 1
    finally:
        con.close()


if __name__ == "__main__":
    raise SystemExit(main())
