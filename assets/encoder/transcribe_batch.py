#!/usr/bin/env python3
"""録画の放送字幕 (ARIB) 取り出しと Haas-ja-v1.5 (haas-gguf) の文字起こし。

autoencode.ps1 と video_pipeline_transcribe の両方から呼ばれる。
元はゴマの transcribe_batch.py (C:\\Users\\altai\\goma\\haas\\) で、次を変えた。

- 出力は `<mp4>.transcript.json` (大元) と `<stem>.ja.srt` (放送字幕) /
  `<stem>.stt.srt` (Haas)。.txt は作らない (必要なら json から書き出す)。
- 既存トラックを作り直すときは旧 json を `<mp4>.transcript.prev.json` に1世代残す。
- `caption` サブコマンドで TS から ARIB 字幕を取り出し、壊れた終了時刻・空 cue・
  タグを補正する。

    python transcribe_batch.py caption <ts> --video <mp4> --ffmpeg ffmpeg.exe
    python transcribe_batch.py stt <mp4> --haas haas-gguf.exe --model haas-ja-v1.5-q8_0.gguf

失敗した場合も transcript.json に status=failed と理由を残し、終了コード 1 を返す。
呼び出し側 (autoencode.ps1) は終了コードをエンコード結果に混ぜない。

依存は Python 標準ライブラリと ffmpeg / ffprobe のみ。
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

SCHEMA_VERSION = 1
CAPTION_LAST_CUE_SEC = 5.0
CAPTION_MAX_CUE_SEC = 60.0


def run(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                          errors="replace", **kw)


def now_iso():
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


# ---------------------------------------------------------------- paths / json

def transcript_json_path(video):
    return Path(str(video) + ".transcript.json")


def transcript_prev_path(video):
    return Path(str(video) + ".transcript.prev.json")


def caption_srt_path(video):
    return Path(video).with_suffix(".ja.srt")


def stt_srt_path(video):
    return Path(video).with_suffix(".stt.srt")


def source_info(video, duration=None):
    p = Path(video)
    info = {"name": p.name, "size": None, "mtime": None, "duration_sec": duration}
    try:
        st = p.stat()
        info["size"] = st.st_size
        info["mtime"] = datetime.fromtimestamp(st.st_mtime, timezone.utc).isoformat(timespec="seconds")
    except OSError:
        pass
    return info


def load_transcript(video):
    path = transcript_json_path(video)
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def write_text_lf(path, text):
    tmp = Path(str(path) + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
    os.replace(tmp, path)


def save_track(video, track, duration=None):
    """Replace one kind of track in <video>.transcript.json; keep the previous json once."""
    path = transcript_json_path(video)
    doc = load_transcript(video)
    if doc and any(t.get("kind") == track["kind"] for t in doc.get("tracks", [])):
        shutil.copyfile(path, transcript_prev_path(video))
    if not doc:
        doc = {"schema_version": SCHEMA_VERSION, "source": source_info(video, duration),
               "created_at": now_iso(), "tracks": []}
    if duration is not None:
        doc.setdefault("source", {})["duration_sec"] = duration
    doc["schema_version"] = SCHEMA_VERSION
    doc["updated_at"] = now_iso()
    doc["tracks"] = [t for t in doc.get("tracks", []) if t.get("kind") != track["kind"]] + [track]
    write_text_lf(path, json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
    return doc


def has_ok_track(video, kind):
    try:
        doc = load_transcript(video)
    except (OSError, ValueError):
        return False
    return bool(doc) and any(t.get("kind") == kind and t.get("status") == "ok" for t in doc.get("tracks", []))


# ---------------------------------------------------------------- srt

def srt_time(sec):
    ms = int(round(sec * 1000))
    h, ms = divmod(ms, 3600000)
    m, ms = divmod(ms, 60000)
    s, ms = divmod(ms, 1000)
    return f"{h:02d}:{m:02d}:{s:02d},{ms:03d}"


def parse_srt_time(value):
    m = re.match(r"\s*(\d+):(\d{2}):(\d{2})[,.](\d{1,3})", value)
    if not m:
        raise ValueError(f"bad srt time: {value!r}")
    h, mi, s, ms = m.groups()
    return int(h) * 3600 + int(mi) * 60 + int(s) + int(ms.ljust(3, "0")) / 1000


def parse_srt(text):
    cues = []
    for block in re.split(r"\r?\n\s*\r?\n", text.replace("\ufeff", "").strip()):
        lines = block.splitlines()
        idx = next((i for i, line in enumerate(lines) if "-->" in line), None)
        if idx is None:
            continue
        start, end = lines[idx].split("-->", 1)
        cues.append({"start": parse_srt_time(start), "end": parse_srt_time(end),
                     "text": "\n".join(lines[idx + 1:])})
    return cues


def render_srt(segments):
    body = "\n\n".join(
        f"{i + 1}\n{srt_time(seg['start'])} --> {srt_time(seg['end'])}\n{seg['text']}"
        for i, seg in enumerate(segments))
    return body + "\n" if body else ""


TAG_RE = re.compile(r"</?font[^>]*>|\{\\[^}]*\}|</?[a-zA-Z][^>]*>")


def clean_caption_text(text):
    lines = [TAG_RE.sub("", line).replace("\u3000", " ").strip() for line in text.splitlines()]
    return "\n".join(line for line in lines if line)


def fix_caption_cues(cues, duration=None):
    """libaribcaption の SRT を補正する。

    - 終了時刻は壊れている (全 cue が +1193h など) ので、次の cue の開始で閉じる。
      画面消去を表す空 cue も「次の cue」として終了時刻に使ってから捨てる。
    - 最後の cue は開始から 5 秒 (尺が分かればそこで打ち切る)。
    - <font> や {\\an7} などのタグを除き、空になった cue は捨てる。
    """
    ordered = sorted(cues, key=lambda c: c["start"])
    fixed = []
    for i, cue in enumerate(ordered):
        text = clean_caption_text(cue["text"])
        nxt = next((c["start"] for c in ordered[i + 1:] if c["start"] > cue["start"]), None)
        end = cue.get("end")
        sane = end is not None and cue["start"] < end <= cue["start"] + CAPTION_MAX_CUE_SEC
        if nxt is not None:
            end = min(end, nxt) if sane else nxt
        elif not sane:
            end = cue["start"] + CAPTION_LAST_CUE_SEC
        if duration:
            end = min(end, max(duration, cue["start"]))
        if not text or end <= cue["start"]:
            continue
        fixed.append({"start": round(cue["start"], 3), "end": round(end, 3), "text": text})
    return fixed


def caption_ffmpeg_args(ffmpeg, ts, out_srt):
    # Issue #248 実測どおり。-sub_type text -> srt は失敗するので ass を経由する。
    return [ffmpeg, "-y", "-hide_banner", "-analyzeduration", "30M", "-probesize", "200M",
            "-c:s", "libaribcaption", "-sub_type", "ass", "-i", str(ts),
            "-map", "0:s:0", "-c:s", "srt", str(out_srt)]


# ---------------------------------------------------------------- caption

def duration_seconds(ffprobe, path):
    r = run([ffprobe, "-v", "error", "-show_entries", "format=duration",
             "-of", "csv=p=0", str(path)])
    if r.returncode != 0:
        raise RuntimeError(f"ffprobe failed for {path}: {r.stderr.strip()[-300:]}")
    return float(r.stdout.strip())


def try_duration(ffprobe, path):
    try:
        return duration_seconds(ffprobe, path)
    except (RuntimeError, ValueError, OSError):
        return None


def do_caption(args):
    ts, video = Path(args.ts), Path(args.video or args.ts)
    if has_ok_track(video, "broadcast_caption") and not args.force:
        print(f"skip (caption exists): {video.name}")
        return 0
    duration = try_duration(args.ffprobe, video)
    track = {"kind": "broadcast_caption", "source": ts.name,
             "engine": {"model": "libaribcaption", "mode": "ass->srt", "noise_db": None, "max_chunk": None},
             "created_at": now_iso(), "status": "failed", "reason": None, "segments": []}
    try:
        with tempfile.TemporaryDirectory(prefix="arib-caption-") as td:
            raw = Path(td) / "raw.srt"
            r = run(caption_ffmpeg_args(args.ffmpeg, ts, raw))
            for line in r.stderr.splitlines()[-20:]:
                print(line, file=sys.stderr)
            if r.returncode != 0 or not raw.exists():
                raise RuntimeError(f"ffmpeg caption extract failed ({r.returncode})")
            cues = parse_srt(raw.read_text(encoding="utf-8", errors="replace"))
        segments = fix_caption_cues(cues, duration)
        if not segments:
            raise RuntimeError("no caption cues")
        write_text_lf(caption_srt_path(video), render_srt(segments))
        track.update(status="ok", segments=segments)
        print(f"done: {video.name} -> {caption_srt_path(video).name} ({len(segments)} cues, raw {len(cues)})")
        return_code = 0
    except Exception as exc:  # 抽出失敗は正常系 (壊れ録画・字幕なし番組)
        track["reason"] = str(exc)
        print(f"error: caption {ts}: {exc}", file=sys.stderr)
        return_code = 1
    save_track(video, track, duration)
    return return_code


# ---------------------------------------------------------------- stt (Haas)

def silence_intervals(ffmpeg, wav, noise_db, min_silence):
    r = run([ffmpeg, "-i", str(wav), "-af",
             f"silencedetect=noise={noise_db}dB:d={min_silence}", "-f", "null", "-"])
    intervals, start = [], None
    for line in r.stderr.splitlines():
        m = re.search(r"silence_start:\s*([\d.]+)", line)
        if m:
            start = float(m.group(1))
        m = re.search(r"silence_end:\s*([\d.]+)", line)
        if m and start is not None:
            intervals.append((start, float(m.group(1))))
            start = None
    return intervals


def speech_chunks(total, silences, max_chunk, pad=0.2):
    speech, cursor = [], 0.0
    for s, e in silences:
        if s > cursor:
            speech.append((cursor, s))
        cursor = max(cursor, e)
    if cursor < total:
        speech.append((cursor, total))
    if not speech:
        speech = [(0.0, total)]
    chunks = []
    for s, e in speech:
        while e - s > max_chunk:
            chunks.append((s, s + max_chunk))
            s += max_chunk
        if chunks and s - chunks[-1][0] <= max_chunk and e - chunks[-1][0] <= max_chunk \
                and s - chunks[-1][1] < 2.0:
            chunks[-1] = (chunks[-1][0], e)
        else:
            chunks.append((s, e))
    return [(max(0.0, s - pad), min(total, e + pad)) for s, e in chunks]


def extract_chunk(ffmpeg, wav, start, end, out):
    r = run([ffmpeg, "-y", "-v", "error", "-ss", f"{start:.3f}", "-to", f"{end:.3f}",
             "-i", str(wav), "-ar", "16000", "-ac", "1", "-c:a", "pcm_s16le", str(out)])
    if r.returncode != 0:
        raise RuntimeError(f"ffmpeg chunk extract failed: {r.stderr.strip()[-300:]}")


def transcribe_chunks(args, wavs):
    """全区間を -f 複数指定の1回起動で処理する (モデル読み直しを避ける)。"""
    base = [args.haas, "-m", args.model, "--mode", args.mode, "--backend", args.backend]
    if args.threads:
        base += ["-t", str(args.threads)]
    for word in args.word:
        base += ["--word", word]
    batches, current, length = [], [], sum(len(x) + 3 for x in base)
    for wav in wavs:
        n = len(str(wav)) + 6
        if current and length + n > 20000:
            batches.append(current)
            current, length = [], sum(len(x) + 3 for x in base)
        current.append(wav)
        length += n
    if current:
        batches.append(current)
    texts = {}
    for batch in batches:
        cmd = base[:]
        for wav in batch:
            cmd += ["-f", str(wav)]
        r = run(cmd)
        if r.returncode != 0:
            raise RuntimeError(f"haas-gguf failed ({r.returncode}): {r.stderr.strip()[-500:]}")
        for line in r.stdout.splitlines():
            name, text = line.split("\t", 1) if "\t" in line else (line, "")
            m = re.search(r"(chunk\d+\.wav)\s*$", name.strip())
            if m:
                texts[m.group(1)] = text.strip()
    return texts


def do_stt(args):
    src = Path(args.video)
    if has_ok_track(src, "stt") and not args.force:
        print(f"skip (stt exists): {src.name}")
        return 0
    track = {"kind": "stt", "source": src.name,
             "engine": {"model": Path(args.model).name, "mode": args.mode,
                        "noise_db": args.noise_db, "max_chunk": args.max_chunk, "threads": args.threads},
             "created_at": now_iso(), "status": "failed", "reason": None, "segments": []}
    total = None
    try:
        total = duration_seconds(args.ffprobe, src)
        with tempfile.TemporaryDirectory(prefix="haas-batch-") as td:
            wav = Path(td) / "audio.wav"
            r = run([args.ffmpeg, "-y", "-v", "error", "-i", str(src),
                     "-vn", "-ar", "16000", "-ac", "1", "-c:a", "pcm_s16le", str(wav)])
            if r.returncode != 0:
                raise RuntimeError(f"ffmpeg audio extract failed: {r.stderr.strip()[-300:]}")
            chunks = speech_chunks(total, silence_intervals(args.ffmpeg, wav, args.noise_db, args.min_silence),
                                   args.max_chunk)
            chunk_wavs = []
            for i, (s, e) in enumerate(chunks):
                chunk_wav = Path(td) / f"chunk{i:05d}.wav"
                extract_chunk(args.ffmpeg, wav, s, e, chunk_wav)
                chunk_wavs.append(chunk_wav)
            print(f"  {src.name}: {len(chunks)} chunks, transcribing...", file=sys.stderr)
            texts = transcribe_chunks(args, chunk_wavs)
            segments = [{"start": round(s, 3), "end": round(e, 3), "text": texts[w.name]}
                        for (s, e), w in zip(chunks, chunk_wavs) if texts.get(w.name)]
        write_text_lf(stt_srt_path(src), render_srt(segments))
        track.update(status="ok", segments=segments)
        print(f"done: {src.name} -> {stt_srt_path(src).name} ({len(segments)} segments)")
        rc = 0
    except Exception as exc:
        track["reason"] = str(exc)
        print(f"error: stt {src}: {exc}", file=sys.stderr)
        rc = 1
    save_track(src, track, total)
    return rc


def main(argv=None):
    p = argparse.ArgumentParser(description="ARIB caption extraction / Haas-ja-v1.5 transcription")
    sub = p.add_subparsers(dest="command", required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--ffmpeg", default="ffmpeg")
    common.add_argument("--ffprobe", default="ffprobe")
    common.add_argument("--force", action="store_true", help="既存トラックがあっても作り直す")

    c = sub.add_parser("caption", parents=[common], help="TS から放送字幕を取り出す")
    c.add_argument("ts")
    c.add_argument("--video", help="字幕を紐付けるエンコード済み動画 (省略時は TS 自身)")

    s = sub.add_parser("stt", parents=[common], help="Haas で文字起こし")
    s.add_argument("video")
    s.add_argument("--haas", required=True)
    s.add_argument("--model", required=True)
    s.add_argument("--mode", choices=["verbatim", "intended"], default="intended")
    s.add_argument("--backend", default="cpu", choices=["auto", "cpu", "vulkan", "cuda", "metal"])
    s.add_argument("--threads", type=int, default=16,
                   help="9950X 実測で16が最速。32は逆に遅い。エンコードと同時なら8")
    s.add_argument("--max-chunk", type=float, default=25.0)
    s.add_argument("--noise-db", type=float, default=-35.0)
    s.add_argument("--min-silence", type=float, default=0.6)
    s.add_argument("--word", action="append", default=[], help='固有名詞 "表記=読み"')

    args = p.parse_args(argv)
    return do_caption(args) if args.command == "caption" else do_stt(args)


if __name__ == "__main__":
    sys.exit(main())
