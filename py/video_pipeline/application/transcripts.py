"""Transcript index (broadcast captions + Haas STT), backfill planning and search.

`<video>.transcript.json` files are the source of truth. The DB tables here are a
rebuildable index: `transcripts` (one row per json track) and `transcript_fts`
(FTS5, one row per segment) for full-text search.
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import unicodedata
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from video_pipeline.platform.pathscan_common import windows_to_wsl_path, wsl_to_windows_path

TRANSCRIPT_SUFFIX = ".transcript.json"
KINDS = ("broadcast_caption", "stt")
PLAN_MAX_ITEMS = 50
PLAN_MAX_SECONDS = 10 * 3600
STT_SPEED = 27.0  # Windows end-to-end, Issue #248 measurement
DEFAULT_DURATION_SEC = 30 * 60  # unknown duration is estimated as a 30 minute programme

DDL = (
    """
    CREATE TABLE IF NOT EXISTS transcripts (
      transcript_id TEXT PRIMARY KEY,
      json_path TEXT NOT NULL,
      video_path TEXT NOT NULL,
      path_id TEXT NULL,
      file_id TEXT NULL,
      kind TEXT NOT NULL,
      source TEXT NULL,
      model TEXT NULL,
      mode TEXT NULL,
      created_at TEXT NULL,
      chars INTEGER NOT NULL DEFAULT 0,
      segments INTEGER NOT NULL DEFAULT 0,
      json_sha256 TEXT NOT NULL,
      status TEXT NOT NULL,
      reason TEXT NULL,
      ingested_at TEXT NOT NULL,
      UNIQUE (json_path, kind)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_transcripts_path ON transcripts(path_id)",
    "CREATE INDEX IF NOT EXISTS idx_transcripts_video ON transcripts(video_path)",
    # trigram works for Japanese without a word segmenter. 1-2 char queries use LIKE.
    """
    CREATE VIRTUAL TABLE IF NOT EXISTS transcript_fts USING fts5(
      text, transcript_id UNINDEXED, start UNINDEXED, end UNINDEXED, tokenize='trigram'
    )
    """,
)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ensure_schema(con: sqlite3.Connection) -> None:
    for stmt in DDL:
        con.execute(stmt)


def normalize_title(value: str) -> str:
    """表記ゆれ吸収: NFKC、大小、空白と記号を落とす。"""
    text = unicodedata.normalize("NFKC", value or "").casefold()
    return re.sub(r"[\s\u3000・:：\-‐ー―〜~!！?？、。,.「」『』【】\[\]()（）]+", "", text)


def video_for_json(json_path: str) -> str:
    return json_path[: -len(TRANSCRIPT_SUFFIX)] if json_path.endswith(TRANSCRIPT_SUFFIX) else json_path


def _lookup_path(con: sqlite3.Connection, video_path: str) -> tuple[str | None, str | None]:
    for candidate in {video_path, wsl_to_windows_path(video_path)}:
        row = con.execute(
            "SELECT p.path_id, fp.file_id FROM paths p LEFT JOIN file_paths fp ON fp.path_id=p.path_id "
            "WHERE p.path=? ORDER BY fp.is_current DESC LIMIT 1", (candidate,)).fetchone()
        if row:
            return row[0], row[1]
    return None, None


def ingest_json(con: sqlite3.Connection, json_path: Path, *, display_path: str | None = None) -> dict:
    """Upsert every track of one transcript json. Unchanged files are skipped by hash."""
    data = json_path.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    key = display_path or str(json_path)
    existing = con.execute("SELECT kind, json_sha256 FROM transcripts WHERE json_path=?", (key,)).fetchall()
    if existing and all(r[1] == digest for r in existing):
        return {"json_path": key, "skipped": True}
    doc = json.loads(data.decode("utf-8"))
    video = video_for_json(key)
    path_id, file_id = _lookup_path(con, video)
    for (tid,) in con.execute("SELECT transcript_id FROM transcripts WHERE json_path=?", (key,)).fetchall():
        con.execute("DELETE FROM transcript_fts WHERE transcript_id=?", (tid,))
    con.execute("DELETE FROM transcripts WHERE json_path=?", (key,))
    tracks = 0
    for track in doc.get("tracks", []):
        kind = track.get("kind")
        if kind not in KINDS:
            continue
        segments = [s for s in track.get("segments", []) if str(s.get("text", "")).strip()]
        engine = track.get("engine") or {}
        tid = uuid.uuid5(uuid.NAMESPACE_URL, f"{key}#{kind}").hex
        con.execute(
            "INSERT INTO transcripts(transcript_id,json_path,video_path,path_id,file_id,kind,source,model,mode,"
            "created_at,chars,segments,json_sha256,status,reason,ingested_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (tid, key, video, path_id, file_id, kind, track.get("source"), engine.get("model"), engine.get("mode"),
             track.get("created_at") or doc.get("created_at"), sum(len(s["text"]) for s in segments),
             len(segments), digest, track.get("status") or "unknown", track.get("reason"), now_iso()))
        con.executemany("INSERT INTO transcript_fts(text,transcript_id,start,end) VALUES(?,?,?,?)",
                        [(s["text"], tid, s.get("start"), s.get("end")) for s in segments])
        tracks += 1
    return {"json_path": key, "tracks": tracks, "path_id": path_id}


def find_transcript_jsons(roots: Iterable[str]) -> list[Path]:
    found = []
    for root in roots:
        base = Path(windows_to_wsl_path(root))
        if base.is_dir():
            found.extend(sorted(base.rglob("*" + TRANSCRIPT_SUFFIX)))
    return found


def ingest_roots(con: sqlite3.Connection, roots: Iterable[str]) -> dict:
    ensure_schema(con)
    results = []
    errors = []
    for path in find_transcript_jsons(roots):
        try:
            results.append(ingest_json(con, path, display_path=wsl_to_windows_path(str(path))
                                       if str(path).startswith("/mnt/") else str(path)))
        except (OSError, ValueError) as exc:
            errors.append({"json_path": str(path), "error": str(exc)})
    con.commit()
    return {"ok": not errors, "found": len(results) + len(errors),
            "ingested": sum(1 for r in results if not r.get("skipped")),
            "skipped": sum(1 for r in results if r.get("skipped")), "errors": errors}


# ---------------------------------------------------------------- plan

def _date_bounds(value: str | None, *, upper: bool) -> str | None:
    if not value:
        return None
    if re.fullmatch(r"\d{4}-\d{2}", value):
        return value + ("-31" if upper else "-01")
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return value
    raise ValueError(f"date must be YYYY-MM or YYYY-MM-DD: {value}")


def query_candidates(con: sqlite3.Connection, *, title=None, aired_from=None, aired_to=None,
                     episode=None, broadcaster=None, path_ids=None) -> list[dict]:
    sql = ("SELECT p.path_id, p.path, pm.program_title, pm.air_date, pm.episode_no, pm.broadcaster, "
           "f.duration_sec, f.size_bytes FROM paths p "
           "JOIN path_metadata pm ON pm.path_id=p.path_id "
           "LEFT JOIN file_paths fp ON fp.path_id=p.path_id AND fp.is_current=1 "
           "LEFT JOIN files f ON f.file_id=fp.file_id WHERE lower(p.ext) IN ('mp4','.mp4','mkv','.mkv','ts','.ts')")
    params: list = []
    if path_ids:
        sql += f" AND p.path_id IN ({','.join('?' * len(path_ids))})"
        params += list(path_ids)
    lo, hi = _date_bounds(aired_from, upper=False), _date_bounds(aired_to, upper=True)
    if lo:
        sql += " AND pm.air_date >= ?"
        params.append(lo)
    if hi:
        sql += " AND pm.air_date <= ?"
        params.append(hi)
    if episode not in (None, ""):
        sql += " AND CAST(pm.episode_no AS TEXT) = ?"
        params.append(str(episode))
    rows = [dict(zip(("path_id", "path", "program_title", "air_date", "episode_no", "broadcaster",
                      "duration_sec", "size_bytes"), r)) for r in con.execute(sql, params).fetchall()]
    if title:
        needle = normalize_title(title)
        rows = [r for r in rows if needle in normalize_title(r["program_title"] or "")]
    if broadcaster:
        needle = normalize_title(broadcaster)
        rows = [r for r in rows if needle in normalize_title(r["broadcaster"] or "")]
    return sorted(rows, key=lambda r: (r["air_date"] or "", r["path"]))


def make_plan(con: sqlite3.Connection, plans_dir: Path, *, title=None, aired_from=None, aired_to=None,
              episode=None, broadcaster=None, path_ids=None, force=False,
              max_items=PLAN_MAX_ITEMS, max_seconds=PLAN_MAX_SECONDS) -> dict:
    ensure_schema(con)
    if not any([title, aired_from, aired_to, episode, broadcaster, path_ids]):
        return {"ok": False, "error": "filter_required",
                "next": 'video_pipeline_transcribe {"title": "番組名", "aired_from": "2026-12"}'}
    rows = query_candidates(con, title=title, aired_from=aired_from, aired_to=aired_to,
                            episode=episode, broadcaster=broadcaster, path_ids=path_ids)
    if not rows:
        return {"ok": False, "error": "no_match", "items": []}
    titles = sorted({r["program_title"] or "" for r in rows})
    if title and len(titles) > 1 and normalize_title(title) not in {normalize_title(t) for t in titles}:
        return {"ok": False, "error": "title_ambiguous", "candidates": titles[:30],
                "next": 'video_pipeline_transcribe {"title": "<候補のどれか>"}'}
    done = {r[0] for r in con.execute("SELECT path_id FROM transcripts WHERE kind='stt' AND status='ok' AND path_id IS NOT NULL")}
    items = []
    for r in rows:
        r["has_stt"] = r["path_id"] in done
        if r["has_stt"] and not force:
            continue
        items.append(r)
    total = sum(r["duration_sec"] or DEFAULT_DURATION_SEC for r in items)
    summary = {"items": len(items), "skipped_existing": len(rows) - len(items),
               "total_sec": round(total), "estimated_sec": round(total / STT_SPEED)}
    if len(items) > max_items or total > max_seconds:
        return {"ok": False, "error": "too_many", "summary": summary,
                "limits": {"max_items": max_items, "max_hours": max_seconds / 3600},
                "message": "対象が多すぎます。title / aired_from / aired_to / episode で絞ってください。"}
    if not items:
        return {"ok": True, "plan_id": None, "summary": summary, "items": [],
                "message": "すべて文字起こし済みです (作り直すなら force=true)。"}
    plan_id = "tp_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:6]
    plan = {"plan_id": plan_id, "created_at": now_iso(), "force": bool(force),
            "filters": {"title": title, "aired_from": aired_from, "aired_to": aired_to, "episode": episode,
                        "broadcaster": broadcaster, "path_ids": path_ids},
            "summary": summary, "items": items}
    plans_dir.mkdir(parents=True, exist_ok=True)
    (plans_dir / f"{plan_id}.json").write_text(json.dumps(plan, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return {"ok": True, "plan_id": plan_id, "summary": summary,
            "items": [{k: r[k] for k in ("path_id", "program_title", "air_date", "episode_no", "duration_sec")}
                      for r in items[:20]],
            "next": f'video_pipeline_transcribe {{"apply": true, "plan_id": "{plan_id}"}}'}


# ---------------------------------------------------------------- search

def search(con: sqlite3.Connection, query: str, *, kind: str | None = None, limit: int = 20) -> dict:
    ensure_schema(con)
    q = (query or "").strip()
    if not q:
        return {"ok": False, "error": "query_required"}
    base = ("SELECT f.text, f.start, f.end, t.kind, t.video_path, t.path_id, pm.program_title, pm.air_date, "
            "pm.episode_no FROM transcript_fts f JOIN transcripts t ON t.transcript_id=f.transcript_id "
            "LEFT JOIN path_metadata pm ON pm.path_id=t.path_id WHERE ")
    params: list = []
    if len(q) >= 3:
        base += "transcript_fts MATCH ?"
        params.append('"' + q.replace('"', '""') + '"')
    else:
        base += "f.text LIKE ?"
        params.append(f"%{q}%")
    if kind:
        base += " AND t.kind=?"
        params.append(kind)
    base += " ORDER BY pm.air_date DESC, t.video_path, f.start LIMIT ?"
    params.append(int(limit))
    hits = []
    for text, start, end, k, video, path_id, title, air_date, ep in con.execute(base, params).fetchall():
        hits.append({"source": "字幕" if k == "broadcast_caption" else "STT", "kind": k,
                     "program_title": title, "air_date": air_date, "episode_no": ep,
                     "at": _clock(start), "start": start, "end": end, "text": text,
                     "video_path": video, "path_id": path_id})
    return {"ok": True, "query": q, "count": len(hits), "hits": hits}


def _clock(sec) -> str | None:
    if sec is None:
        return None
    s = int(float(sec))
    return f"{s // 3600:d}:{s % 3600 // 60:02d}:{s % 60:02d}"
