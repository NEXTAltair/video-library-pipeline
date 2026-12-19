#!/usr/bin/env python3
"""Transcript ingest / backfill / search CLI (video_pipeline_transcribe, video_pipeline_transcript_search)."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from video_pipeline.application import transcripts as T  # noqa: E402
from video_pipeline.platform.pathscan_common import windows_to_wsl_path, wsl_to_windows_path  # noqa: E402
from video_pipeline.platform.windows_exec import run_windows  # noqa: E402


def connect(db: str):
    import sqlite3
    con = sqlite3.connect(windows_to_wsl_path(db), timeout=30)
    T.ensure_schema(con)
    return con


def ops_dir(root: str) -> Path:
    return Path(windows_to_wsl_path(root)) / "transcripts"


def emit(payload: dict) -> int:
    print(json.dumps(payload, ensure_ascii=False))
    return 0 if payload.get("ok") else 1


def write_job(path: Path, job: dict) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(job, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def cmd_plan(a) -> int:
    con = connect(a.db)
    path_ids = json.loads(a.path_ids_json) if a.path_ids_json else None
    return emit(T.make_plan(con, ops_dir(a.windows_ops_root) / "plans", title=a.title, aired_from=a.aired_from,
                            aired_to=a.aired_to, episode=a.episode, broadcaster=a.broadcaster,
                            path_ids=path_ids, force=a.force))


def cmd_apply(a) -> int:
    base = ops_dir(a.windows_ops_root)
    plan_path = base / "plans" / f"{a.plan_id}.json"
    if not plan_path.is_file():
        return emit({"ok": False, "error": "plan_not_found", "plan_id": a.plan_id})
    jobs = base / "jobs"
    jobs.mkdir(parents=True, exist_ok=True)
    job_path = jobs / f"{a.plan_id}.json"
    if job_path.is_file() and json.loads(job_path.read_text(encoding="utf-8")).get("state") == "running":
        return emit({"ok": False, "error": "already_running", "job_id": a.plan_id})
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    write_job(job_path, {"job_id": a.plan_id, "state": "queued", "total": len(plan["items"]),
                         "done": 0, "failed": 0, "items": [], "created_at": T.now_iso()})
    cmd = [sys.executable, str(Path(__file__).resolve()), "run-plan", "--db", a.db,
           "--windows-ops-root", a.windows_ops_root, "--plan-id", a.plan_id, "--edcb-root", a.edcb_root]
    if a.force:
        cmd.append("--force")
    log = open(jobs / f"{a.plan_id}.log", "ab")
    subprocess.Popen(cmd, stdout=log, stderr=log, stdin=subprocess.DEVNULL, start_new_session=True)
    return emit({"ok": True, "job_id": a.plan_id, "state": "queued", "total": len(plan["items"]),
                 "next": f'video_pipeline_status {{"transcribeJobId": "{a.plan_id}"}}'})


def encoder_runtime(edcb_root: str) -> dict:
    from video_pipeline.application.encoder_deploy import CONFIG_NAME, DeployOptions, detect_target, local
    detected = detect_target(DeployOptions(edcb_root=edcb_root))
    if not detected.get("target_dir"):
        raise RuntimeError("encoder_not_detected: " + json.dumps(detected["blockers"], ensure_ascii=False))
    target = local(detected["target_dir"])
    config = json.loads((target / CONFIG_NAME).read_text(encoding="utf-8"))
    return {"config": config, "script": detected["target_dir"].rstrip("\\") + "\\transcribe_batch.py"}


def handbrake_running() -> bool:
    try:
        r = run_windows(["/mnt/c/Windows/System32/tasklist.exe", "/FI", "IMAGENAME eq HandBrakeCLI.exe"], capture_output=True,
                           text=True, errors="replace", timeout=30)
        return "HandBrakeCLI.exe" in r.stdout
    except (OSError, subprocess.SubprocessError):
        return False


def cmd_run_plan(a) -> int:
    base = ops_dir(a.windows_ops_root)
    plan = json.loads((base / "plans" / f"{a.plan_id}.json").read_text(encoding="utf-8"))
    job_path = base / "jobs" / f"{a.plan_id}.json"
    job = json.loads(job_path.read_text(encoding="utf-8"))
    job.update(state="running", started_at=T.now_iso())
    write_job(job_path, job)
    try:
        rt = encoder_runtime(a.edcb_root)
    except Exception as exc:
        job.update(state="failed", error=str(exc), finished_at=T.now_iso())
        write_job(job_path, job)
        return 1
    cfg = rt["config"]
    python = windows_to_wsl_path(cfg["python"])
    force = a.force or plan.get("force")
    con = connect(a.db)
    for item in plan["items"]:
        video = wsl_to_windows_path(item["path"]) if item["path"].startswith("/") else item["path"]
        entry = {"path_id": item["path_id"], "path": video, "steps": {}}
        common = ["--ffmpeg", cfg["ffmpeg"], "--ffprobe", cfg["ffprobe"]] + (["--force"] if force else [])
        # TS が残っていれば放送字幕も取る (recording.json の source_path)
        rec = Path(windows_to_wsl_path(video + ".recording.json"))
        try:
            ts = json.loads(rec.read_text(encoding="utf-8-sig")).get("source_path") if rec.is_file() else None
        except (OSError, ValueError):
            ts = None
        if ts and Path(windows_to_wsl_path(ts)).is_file():
            r = run_windows([python, rt["script"], "caption", ts, "--video", video] + common,
                               capture_output=True, text=True, errors="replace")
            entry["steps"]["caption"] = r.returncode
        threads = 8 if handbrake_running() else int(cfg.get("haas_threads") or 16)
        r = run_windows([python, rt["script"], "stt", video, "--haas", cfg["haas_exe"],
                            "--model", cfg["haas_model"], "--threads", str(threads)] + common,
                           capture_output=True, text=True, errors="replace")
        entry["steps"]["stt"] = r.returncode
        if r.returncode:
            entry["error"] = (r.stderr or r.stdout).strip()[-500:]
        jp = Path(windows_to_wsl_path(video + T.TRANSCRIPT_SUFFIX))
        if jp.is_file():
            T.ingest_json(con, jp, display_path=video + T.TRANSCRIPT_SUFFIX)
            con.commit()
        job["items"].append(entry)
        job["done"] += 1
        job["failed"] += 1 if r.returncode else 0
        write_job(job_path, job)
    job.update(state="completed", finished_at=T.now_iso())
    write_job(job_path, job)
    return 0


def cmd_job_status(a) -> int:
    p = ops_dir(a.windows_ops_root) / "jobs" / f"{a.job_id}.json"
    if not p.is_file():
        return emit({"ok": False, "error": "job_not_found", "job_id": a.job_id})
    job = json.loads(p.read_text(encoding="utf-8"))
    return emit({"ok": True, **{k: job.get(k) for k in ("job_id", "state", "total", "done", "failed", "error",
                                                         "started_at", "finished_at")},
                 "failures": [i for i in job.get("items", []) if i.get("error")][:10]})


def cmd_ingest(a) -> int:
    con = connect(a.db)
    return emit(T.ingest_roots(con, json.loads(a.roots_json)))


def cmd_search(a) -> int:
    con = connect(a.db)
    return emit(T.search(con, a.query, kind=a.kind, limit=a.limit))


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="command", required=True)

    def add(name, fn):
        s = sub.add_parser(name)
        s.add_argument("--db", required=True)
        s.set_defaults(fn=fn)
        return s

    s = add("plan", cmd_plan)
    s.add_argument("--windows-ops-root", required=True)
    for opt in ("--title", "--aired-from", "--aired-to", "--episode", "--broadcaster", "--path-ids-json"):
        s.add_argument(opt)
    s.add_argument("--force", action="store_true")
    for name, fn in (("apply", cmd_apply), ("run-plan", cmd_run_plan)):
        s = add(name, fn)
        s.add_argument("--windows-ops-root", required=True)
        s.add_argument("--plan-id", required=True)
        s.add_argument("--edcb-root", default=r"C:\TVRec\EDCB")
        s.add_argument("--force", action="store_true")
    s = add("job-status", cmd_job_status)
    s.add_argument("--windows-ops-root", required=True)
    s.add_argument("--job-id", required=True)
    s = add("ingest", cmd_ingest)
    s.add_argument("--roots-json", required=True)
    s = add("search", cmd_search)
    s.add_argument("--query", required=True)
    s.add_argument("--kind", choices=list(T.KINDS))
    s.add_argument("--limit", type=int, default=20)
    a = p.parse_args(argv)
    try:
        return a.fn(a)
    except Exception as exc:
        return emit({"ok": False, "error": f"{type(exc).__name__}: {exc}"})


if __name__ == "__main__":
    sys.exit(main())
