"""Recognize recordings that were moved outside the plugin.

Size/mtime never proves content identity on its own (ADR 0009). A move is linked only when the
name, size and mtime all match exactly one registered location, that location is verifiably
empty, and exactly one unregistered file claims it. Everything else is reported for review.
"""
from __future__ import annotations

import os
from pathlib import PureWindowsPath

from video_pipeline.db.file_identity import record_move
from video_pipeline.domain.move_preflight import _mtime_timestamp
from video_pipeline.platform.pathscan_common import normalize_win_for_id, now_iso, windows_to_wsl_path

MTIME_TOLERANCE_SECONDS = 0.005


def location_state(path, localize=windows_to_wsl_path):
    """Return present, missing or unknown. An unreachable drive is never evidence of a move."""
    win = PureWindowsPath(path)
    # Win32 strips trailing dots/spaces, so a Linux miss on such a name proves nothing.
    if not win.drive or any(part != part.rstrip(" .") for part in win.parts[1:]):
        return "unknown"
    try:
        os.lstat(localize(path))
        return "present"
    except (FileNotFoundError, NotADirectoryError):
        pass
    except OSError:
        return "unknown"
    try:
        with os.scandir(localize(win.anchor)) as entries:
            return "missing" if next(entries, None) is not None else "unknown"
    except OSError:
        return "unknown"


def _same_mtime(left, right):
    if not left or not right:
        return False
    try:
        return abs(_mtime_timestamp(left) - _mtime_timestamp(right)) <= MTIME_TOLERANCE_SECONDS
    except (TypeError, ValueError):
        return False


def _registered_by_size(con, sizes):
    states = {r[0]: (r[1], r[2], r[3]) for r in con.execute(
        "SELECT path_id,file_id,size_bytes,mtime_utc FROM path_file_state")}
    # A location without state is still current only if no recording was moved or replaced away.
    departed = {r[0] for r in con.execute("SELECT src_path_id FROM move_receipts")}
    departed.update(r[0] for r in con.execute("SELECT path_id FROM file_paths WHERE is_current=0"))
    # Moves recorded before receipts existed survive only as events.
    departed.update(r[0] for r in con.execute(
        "SELECT src_path_id FROM events WHERE kind='move' AND ok=1 AND src_path_id IS NOT NULL"))
    observed = {r[0]: (None, r[1], r[2]) for r in con.execute(
        "SELECT path_id,size_bytes,mtime_utc FROM observations ORDER BY rowid")}
    result = {}
    for pid, path in con.execute("SELECT path_id,path FROM paths"):
        known = states.get(pid) or (None if pid in departed else observed.get(pid))
        if known and known[1] in sizes:
            result.setdefault(known[1], []).append(
                {"path_id": pid, "path": path, "file_id": known[0], "mtime_utc": known[2]})
    return result


def find_external_moves(con, rows, *, unregistered, scanned_paths, probe=location_state):
    """Match rows being registered against registered locations.

    Returns (links, reviews), both keyed by the new path. `unregistered` holds every scanned
    unregistered file, including ones a title filter or limit leaves out of `rows`, so a second
    claimant is always seen.
    """
    by_size = _registered_by_size(con, {int(r["size_bytes"]) for r in rows})
    present = {normalize_win_for_id(p) for p in scanned_paths}
    states = {}

    def state(path):
        key = normalize_win_for_id(path)
        if key not in states:
            states[key] = "present" if key in present else probe(path)
        return states[key]

    def matches(candidate, file):
        return (PureWindowsPath(candidate["path"]).name.lower() == PureWindowsPath(file["path"]).name.lower(),
                _same_mtime(candidate["mtime_utc"], file["mtime_utc"]))

    links, reviews = {}, {}
    for row in rows:
        size = int(row["size_bytes"])
        candidates = [c for c in by_size.get(size, []) if any(matches(c, row))]
        found = [{**c, "location": state(c["path"])} for c in candidates]
        # Every match is still in place: this file is a copy, not a move.
        if all(c["location"] == "present" for c in found):
            continue
        reason = None
        if len(found) > 1:
            reason = "multiple_registered_matches"
        elif not all(matches(found[0], row)):
            reason = "name_or_mtime_differs"
        elif found[0]["location"] != "missing":
            reason = "previous_location_unverified"
        elif sum(int(f["size_bytes"]) == size and any(matches(found[0], f)) for f in unregistered) != 1:
            reason = "multiple_files_match"
        if reason:
            reviews[row["path"]] = {"path": row["path"], "reason": reason, "candidates": [
                {k: c[k] for k in ("path_id", "path", "location")} for c in found]}
        else:
            links[row["path"]] = found[0]
    return links, reviews


def link_external_move(con, row, source, run_id):
    """Carry identity, accepted metadata and history to the new location."""
    src = source["path_id"]
    if source["file_id"] is None:
        # Legacy rows predate path_file_state. Adopt their file instead of minting another one.
        current = con.execute("SELECT file_id FROM file_paths WHERE path_id=? AND is_current=1", (src,)).fetchall()
        if len(current) > 1:
            raise ValueError("previous location has several current files: " + source["path"])
        if current:
            con.execute("INSERT INTO path_file_state VALUES(?,?,?,?)",
                        (src, current[0][0], int(row["size_bytes"]), source["mtime_utc"]))
    move = {"src": source["path"], "dst": row["path"], "ok": True, "ts": now_iso(), "external": True,
            "evidence": {"size_bytes": int(row["size_bytes"]), "mtime_utc": row["mtime_utc"],
                         "previous_location": "missing"}}
    if source["file_id"]:
        move["file_id"] = source["file_id"]
    record_move(con, move, f"external:{run_id}:{src}", run_id)
    dst = con.execute("SELECT dst_path_id FROM move_receipts WHERE receipt_id=?",
                      (f"external:{run_id}:{src}",)).fetchone()[0]
    # observe_file compares mtime text exactly, so keep what was observed here, not the old value.
    con.execute("UPDATE path_file_state SET mtime_utc=? WHERE path_id=?", (row["mtime_utc"], dst))
    # A plugin move never touches held files, so only an external move has a hold to carry.
    columns = ",".join(r[1] for r in con.execute("PRAGMA table_info(recording_holds)") if r[1] != "path_id")
    con.execute(f"INSERT OR IGNORE INTO recording_holds(path_id,{columns}) "
                f"SELECT ?,{columns} FROM recording_holds WHERE path_id=? AND resolved_at IS NULL", (dst, src))
    return dst
