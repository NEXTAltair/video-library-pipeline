"""Issue #248: encoder deploy, ARIB caption fixes, transcript json, companion, FTS, transcribe plan."""
import importlib.util
import json
import os
import shutil
import sqlite3
import stat
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

from video_pipeline.application import encoder_deploy as D
from video_pipeline.application import transcripts as T
from video_pipeline.domain.companion_bundle import KINDS, capture_bundle, companion_paths
from video_pipeline.db.mediaops_schema import create_schema_if_needed

ROOT = Path(__file__).resolve().parents[2]
ASSETS = ROOT / "assets" / "encoder"


def load_batch():
    spec = importlib.util.spec_from_file_location("transcribe_batch_asset", ASSETS / "transcribe_batch.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


TB = load_batch()


# ---------------------------------------------------------------- INI

def write_utf16(path: Path, text: str):
    path.write_bytes(b"\xff\xfe" + text.replace("\n", "\r\n").encode("utf-16-le"))


def make_edcb(tmp_path: Path, bats=None, reserve_bats=None):
    edcb = tmp_path / "EDCB"
    (edcb / "Setting").mkdir(parents=True)
    target = edcb / "autoencode"
    target.mkdir()
    bat = str(target / "autoencode.bat")
    bats = bats or [bat, bat + "*TEST録画タグ"]
    sections = "".join(f"[REC_DEF{i or ''}]\nBatFilePath={b}\nRecFolderNum=0\n" for i, b in enumerate(bats))
    write_utf16(edcb / "EpgTimerSrv.ini", "[SET]\nFoo=1\n" + sections)
    write_utf16(edcb / "Common.ini", "[SET]\nRecFolderPath1=C:\\TVRec\\TVFile\nRecFolderPath0=J:\\TVFile\n")
    rows = [f"1\t2026/12/19\t{b}\t0" for b in (reserve_bats or [bat] * 3)]
    (edcb / "Setting" / "Reserve.txt").write_bytes(b"\xef\xbb\xbf" + "\r\n".join(rows).encode("utf-8"))
    # production-like original files
    (target / "autoencode.bat").write_bytes((ASSETS / "autoencode.bat").read_bytes())
    (target / "autoencode.ps1").write_text('$outputDir = "B:\\未視聴"\n$logDir = "C:\\X\\Log"\n', encoding="utf-8-sig")
    for name in ("EncodePreset01.json", "EncodePreset02.json"):
        shutil.copy(ASSETS / name, target / name)
    haas = tmp_path / "haas"
    haas.mkdir()
    (haas / D.HAAS_EXE).write_bytes(b"MZ fake exe")
    (haas / D.HAAS_MODEL).write_bytes(b"GGUF" + b"0" * 1000)
    return edcb, target, haas


def opts(edcb, haas, **kw):
    clock = iter(datetime(2026, 12, 19, 2, 0, s, tzinfo=timezone.utc) for s in range(60))
    return D.DeployOptions(edcb_root=str(edcb), haas_source=str(haas), python="python",
                           probe=lambda name, value: {"name": name, "path": value, "ok": True},
                           syntax_check=kw.pop("syntax_check", lambda p: {"ok": True}),
                           now=lambda: next(clock), **kw)


def test_ini_utf16_and_tag_strip(tmp_path):
    edcb, target, _ = make_edcb(tmp_path)
    ini = D.read_ini(edcb / "EpgTimerSrv.ini")
    paths = D.bat_file_paths(ini)
    assert [p["path"] for p in paths] == [str(target / "autoencode.bat")] * 2
    assert paths[1]["raw"].endswith("*TEST録画タグ")
    assert D.rec_folders(D.read_ini(edcb / "Common.ini")) == ["J:\\TVFile", "C:\\TVRec\\TVFile"]
    assert D.strip_bat_tag(r"C:\a\b.bat*タグ") == r"C:\a\b.bat"


def test_detect_stops_on_ambiguous_bat(tmp_path):
    edcb, target, haas = make_edcb(tmp_path, reserve_bats=[str(tmp_path / "other.bat")])
    result = D.plan(opts(edcb, haas))
    assert result["ok"] is False
    assert result["blockers"][0]["code"] == "bat_file_path_ambiguous"


def test_deploy_dry_run_apply_rollback(tmp_path):
    edcb, target, haas = make_edcb(tmp_path)
    original_ps1 = (target / "autoencode.ps1").read_bytes()
    dry = D.plan(opts(edcb, haas))
    assert dry["ok"] and dry["blockers"] == []
    actions = {f["name"]: f["action"] for f in dry["files"]}
    assert actions["autoencode.ps1"] == "update" and actions["transcribe_batch.py"] == "create"
    assert actions["autoencode.bat"] == "unchanged" and actions["encoder.config.json"] == "create"
    assert dry["config"]["output_dir"] == "B:\\未視聴" and dry["config"]["log_dir"] == "C:\\X\\Log"
    assert {h["action"] for h in dry["haas"]} == {"copy"}
    assert not (target / "manifest.json").exists(), "dry-run must not write"

    applied = D.apply(opts(edcb, haas))
    assert applied["ok"] and applied["applied"], applied
    manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    for name, sha in manifest["files"].items():
        assert D.sha256_file(target / name) == sha
    assert manifest["haas"][D.HAAS_MODEL]["sha256"] == D.sha256_file(haas / D.HAAS_MODEL)
    backup = target / manifest["backup_dir"]
    assert (backup / "autoencode.ps1").read_bytes() == original_ps1

    # A second run is a no-op plan without blockers.
    again = D.plan(opts(edcb, haas))
    assert again["ok"] and {f["action"] for f in again["files"]} == {"unchanged"}
    assert {h["action"] for h in again["haas"]} == {"present"}

    rolled = D.rollback(opts(edcb, haas))
    assert rolled["ok"], rolled
    assert (target / "autoencode.ps1").read_bytes() == original_ps1
    assert not (target / "transcribe_batch.py").exists()
    assert not (target / "encoder.config.json").exists()
    assert not (target / "manifest.json").exists()
    assert not (target / "haas" / D.HAAS_MODEL).exists()


def test_deploy_stops_on_manual_edit(tmp_path):
    edcb, target, haas = make_edcb(tmp_path)
    assert D.apply(opts(edcb, haas))["ok"]
    (target / "autoencode.ps1").write_text("# hand edit\n", encoding="utf-8")
    result = D.apply(opts(edcb, haas))
    assert result["ok"] is False and result["applied"] is False
    assert {"code": "manual_edit_detected", "file": "autoencode.ps1"} in result["blockers"]
    assert (target / "autoencode.ps1").read_text(encoding="utf-8") == "# hand edit\n"
    assert D.rollback(opts(edcb, haas))["ok"] is False


def test_deploy_restores_when_syntax_check_fails(tmp_path):
    edcb, target, haas = make_edcb(tmp_path)
    original = (target / "autoencode.ps1").read_bytes()
    result = D.apply(opts(edcb, haas, syntax_check=lambda p: {"ok": False, "output": "boom"}))
    assert result["ok"] is False and result["error"] == "pwsh_syntax_check_failed"
    assert (target / "autoencode.ps1").read_bytes() == original
    assert not (target / "transcribe_batch.py").exists() and not (target / "manifest.json").exists()


@pytest.mark.skipif(not shutil.which("pwsh"), reason="pwsh not installed")
def test_bundled_autoencode_parses():
    assert D.default_syntax_check(ASSETS / "autoencode.ps1")["ok"]


# ---------------------------------------------------------------- caption fixes

def test_caption_ffmpeg_args_match_issue():
    args = TB.caption_ffmpeg_args("ffmpeg", "in.ts", "out.srt")
    assert args[args.index("-analyzeduration") + 1] == "30M"
    assert args[args.index("-probesize") + 1] == "200M"
    i = args.index("-i")
    assert args[i - 4:i] == ["-c:s", "libaribcaption", "-sub_type", "ass"]
    assert args[i + 1:] == ["in.ts", "-map", "0:s:0", "-c:s", "srt", "out.srt"]


RAW = """1
00:00:01,000 --> 1193:02:48,000
<font face="Rounded M+ 1m for ARIB" color="#ffffff">{\\an7}こんにちは</font>

2
00:00:04,500 --> 1193:02:50,000
{\\an7}

3
00:00:06,000 --> 1193:02:55,000
<font color="#ffff00">二行目</font>
<font color="#ffff00">　つづき</font>

4
00:00:09,000 --> 1193:03:00,000
最後
"""


def test_fix_caption_cues():
    fixed = TB.fix_caption_cues(TB.parse_srt(RAW), duration=12.0)
    assert fixed == [
        {"start": 1.0, "end": 4.5, "text": "こんにちは"},  # closed by the empty (clear) cue
        {"start": 6.0, "end": 9.0, "text": "二行目\nつづき"},
        {"start": 9.0, "end": 12.0, "text": "最後"},  # last cue: +5s capped at duration
    ]
    out = TB.render_srt(fixed)
    assert "1193" not in out and "font" not in out and "\\an7" not in out


def test_save_track_keeps_one_previous_generation(tmp_path):
    video = tmp_path / "番組 #1.mp4"
    video.write_bytes(b"x")
    TB.save_track(video, {"kind": "stt", "status": "ok", "segments": [{"start": 0, "end": 1, "text": "a"}]}, 60.0)
    TB.save_track(video, {"kind": "broadcast_caption", "status": "failed", "reason": "no caption cues", "segments": []})
    assert not TB.transcript_prev_path(video).exists(), "adding another kind is not a rebuild"
    TB.save_track(video, {"kind": "stt", "status": "ok", "segments": [{"start": 0, "end": 1, "text": "b"}]})
    prev = json.loads(TB.transcript_prev_path(video).read_text(encoding="utf-8"))
    cur = json.loads(TB.transcript_json_path(video).read_text(encoding="utf-8"))
    assert [t["segments"][0]["text"] for t in prev["tracks"] if t["kind"] == "stt"] == ["a"]
    assert [t["kind"] for t in cur["tracks"]] == ["broadcast_caption", "stt"]
    assert cur["schema_version"] == 1 and cur["source"]["duration_sec"] == 60.0
    assert b"\r\n" not in TB.transcript_json_path(video).read_bytes()
    assert TB.has_ok_track(video, "stt") and not TB.has_ok_track(video, "broadcast_caption")


def test_caption_failure_is_recorded_not_raised(tmp_path):
    ts = tmp_path / "broken.ts"
    ts.write_bytes(b"\x47" * 188)
    video = tmp_path / "broken.mp4"
    video.write_bytes(b"x")
    rc = TB.main(["caption", str(ts), "--video", str(video), "--ffmpeg", str(tmp_path / "no-ffmpeg"),
                  "--ffprobe", str(tmp_path / "no-ffprobe")])
    assert rc == 1
    doc = json.loads(TB.transcript_json_path(video).read_text(encoding="utf-8"))
    assert doc["tracks"][0]["status"] == "failed" and doc["tracks"][0]["reason"]
    assert not TB.caption_srt_path(video).exists()


# ---------------------------------------------------------------- companion

def test_companion_paths_include_transcripts():
    paths = companion_paths(r"B:\未視聴\番組.mp4")
    assert {"transcript_json", "caption_srt", "stt_srt"} <= set(KINDS)
    assert paths["transcript_json"] == r"B:\未視聴\番組.mp4.transcript.json"
    assert paths["caption_srt"] == r"B:\未視聴\番組.ja.srt"
    assert paths["stt_srt"] == r"B:\未視聴\番組.stt.srt"


def test_capture_bundle_moves_transcripts(tmp_path):
    src, dst = tmp_path / "a" / "x.mp4", tmp_path / "b" / "x.mp4"
    src.parent.mkdir()
    dst.parent.mkdir()
    src.write_bytes(b"v")
    for p in companion_paths(str(src)).values():
        if p.endswith((".transcript.json", ".ja.srt", ".stt.srt")):
            Path(p).write_text("t", encoding="utf-8")
    fields = capture_bundle(str(src), str(dst), localize=lambda s: s)
    assert fields["companion_cohort"] == ["transcript_json", "caption_srt", "stt_srt"]


# ---------------------------------------------------------------- DB / FTS / plan

def make_db(tmp_path, rows):
    con = sqlite3.connect(tmp_path / "mediaops.sqlite")
    con.row_factory = sqlite3.Row
    create_schema_if_needed(con)
    con.row_factory = None
    now = "2026-12-19T00:00:00Z"
    for i, (title, air, dur) in enumerate(rows):
        pid, fid = f"p{i}", f"f{i}"
        path = str(tmp_path / f"{title}_{i}.mp4")
        con.execute("INSERT INTO paths(path_id,path,ext,created_at,updated_at) VALUES(?,?,?,?,?)", (pid, path, ".mp4", now, now))
        con.execute("INSERT INTO files(file_id,size_bytes,duration_sec,created_at,updated_at) VALUES(?,?,?,?,?)", (fid, 1, dur, now, now))
        con.execute("INSERT INTO file_paths(file_id,path_id,is_current) VALUES(?,?,1)", (fid, pid))
        con.execute("INSERT INTO path_metadata(path_id,source,data_json,updated_at,program_title,air_date,episode_no) "
                    "VALUES(?,?,?,?,?,?,?)", (pid, "test", "{}", now, title, air, str(i + 1)))
    con.commit()
    return con


def write_transcript(video: Path, caption=(), stt=()):
    video.write_bytes(b"v")
    for kind, segs in (("broadcast_caption", caption), ("stt", stt)):
        if segs:
            TB.save_track(video, {"kind": kind, "status": "ok", "engine": {"model": "m", "mode": "intended"},
                                  "segments": [{"start": s, "end": s + 2, "text": t} for s, t in segs]})


def test_ingest_and_search(tmp_path):
    con = make_db(tmp_path, [("ドキュメント72時間", "2026-11-20", 1740)])
    video = tmp_path / "ドキュメント72時間_0.mp4"
    write_transcript(video, caption=[(65, "都会の格闘技ジムで")], stt=[(3700, "ボクシングジムに通う人たち")])
    res = T.ingest_roots(con, [str(tmp_path)])
    assert res["ok"] and res["ingested"] == 1
    assert T.ingest_roots(con, [str(tmp_path)])["skipped"] == 1
    hit = T.search(con, "ボクシングジム")
    assert hit["count"] == 1
    h = hit["hits"][0]
    assert (h["source"], h["program_title"], h["air_date"], h["at"]) == ("STT", "ドキュメント72時間", "2026-11-20", "1:01:40")
    assert h["path_id"] == "p0"
    assert T.search(con, "ジム", kind="broadcast_caption")["hits"][0]["source"] == "字幕"
    row = con.execute("SELECT chars, status, segments FROM transcripts WHERE kind='stt'").fetchone()
    assert row == (len("ボクシングジムに通う人たち"), "ok", 1)


def test_plan_limits_and_candidates(tmp_path):
    rows = [("ニュース7", f"2026-11-{d:02d}", 1800) for d in range(1, 29)]
    rows += [("ニュース7 特集", "2026-11-03", 1800), ("ブラタモリ", "2026-10-01", 2700)]
    con = make_db(tmp_path, rows)
    plans = tmp_path / "plans"
    assert T.make_plan(con, plans)["error"] == "filter_required"
    amb = T.make_plan(con, plans, title="ニュース")
    assert amb["error"] == "title_ambiguous" and amb["candidates"] == ["ニュース7", "ニュース7 特集"]
    big = T.make_plan(con, plans, title="ニュース7", max_seconds=10 * 3600)
    assert big["error"] == "too_many" and big["summary"]["items"] == 29
    ok = T.make_plan(con, plans, title="ﾆｭｰｽ7", aired_from="2026-11-01", aired_to="2026-11-05")
    assert ok["ok"] and ok["summary"]["items"] == 6 and ok["plan_id"]
    assert (plans / f"{ok['plan_id']}.json").is_file()
    assert "apply" in ok["next"]
    few = T.make_plan(con, plans, title="ブラタモリ")
    assert few["summary"]["estimated_sec"] == round(2700 / T.STT_SPEED)
    # an already transcribed path is skipped unless force
    write_transcript(tmp_path / "ブラタモリ_29.mp4", stt=[(0, "坂")])
    T.ingest_roots(con, [str(tmp_path)])
    assert T.make_plan(con, plans, title="ブラタモリ")["plan_id"] is None
    assert T.make_plan(con, plans, title="ブラタモリ", force=True)["summary"]["items"] == 1
    with pytest.raises(ValueError):
        T.make_plan(con, plans, aired_from="2026/11")


# ---------------------------------------------------------------- autoencode.ps1 end to end (linux pwsh)

def _fake_exe(path: Path, body: str):
    path.write_text("#!/bin/sh\n" + body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


@pytest.mark.skipif(
    not all(shutil.which(executable) for executable in ("pwsh", "ffmpeg", "ffprobe")),
    reason="pwsh, ffmpeg and ffprobe required for encoder integration test",
)
@pytest.mark.parametrize("handbrake_ok, probe_available", [(True, True), (False, True), (True, False)])
def test_autoencode_exit_code_ignores_transcription_failures(tmp_path, handbrake_ok, probe_available):
    work = tmp_path / "autoencode"
    work.mkdir()
    shutil.copy(ASSETS / "autoencode.ps1", work / "autoencode.ps1")
    out_dir, err_dir, log_dir = tmp_path / "out", tmp_path / "err", tmp_path / "log"
    hb = tmp_path / "HandBrakeCLI"
    if handbrake_ok:
        sample = tmp_path / "sample.mp4"
        subprocess.run([
            "ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=128x96",
            "-f", "lavfi", "-i", "anullsrc", "-t", "1", "-c:v", "mpeg4",
            "-c:a", "aac", str(sample),
        ], check=True, timeout=30)
        # A valid MP4 free box pads the sample above the production size floor.
        with sample.open("ab") as f:
            size = 2 * 1024 * 1024
            f.write(size.to_bytes(4, "big") + b"free" + bytes(size - 8))
        _fake_exe(hb, f'while [ "$1" != "-o" ]; do shift; done; cp "{sample}" "$2"\n')
    else:
        _fake_exe(hb, "exit 3\n")
    calls = tmp_path / "calls.txt"
    fake_py = tmp_path / "python"
    _fake_exe(fake_py, f'echo "$2" >> "{calls}"; echo "simulated $2 failure" >&2; exit 1\n')
    haas = tmp_path / "haas.exe"
    haas.write_bytes(b"x")
    (work / "encoder.config.json").write_text(json.dumps({
        "handbrake_cli": str(hb), "output_dir": str(out_dir), "log_dir": str(log_dir), "error_dir": str(err_dir),
        "transcribe_enabled": True, "python": str(fake_py), "haas_exe": str(haas), "haas_model": str(haas),
        "ffprobe": "ffprobe" if probe_available else str(tmp_path / "missing-ffprobe"),
    }), encoding="utf-8")
    ts = tmp_path / "rec" / "番組 テスト.ts"
    ts.parent.mkdir()
    ts.write_bytes(b"ts")
    (Path(str(ts) + ".program.txt")).write_text("ジャンル : \nニュース - 報道\n\n", encoding="utf-8")
    r = subprocess.run(["pwsh", "-NoProfile", "-File", str(work / "autoencode.ps1"), str(ts)],
                       capture_output=True, text=True, timeout=120,
                       env={**os.environ, "Result": "次の予約開始のためにキャンセルされました"})
    log = "\n".join(p.read_text(encoding="utf-8-sig") for p in log_dir.glob("*.log"))
    if not probe_available:
        assert r.returncode == 1, log
        assert ts.exists() and not err_dir.exists() and not out_dir.exists()
        assert "エンコード開始" not in log and not calls.exists()
    elif handbrake_ok:
        assert r.returncode == 0, log
        assert not ts.exists(), "TS deletion unchanged"
        assert (out_dir / "番組 テスト.mp4").is_file()
        assert calls.read_text().split() == ["caption", "stt"]
        assert "[caption] simulated caption failure" in log and "[haas] simulated stt failure" in log
    else:
        assert r.returncode == 1
        assert (err_dir / ts.name).is_file()
        assert not calls.exists()
