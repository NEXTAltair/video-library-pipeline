"""Windows exe must start only through video_pipeline.platform.windows_exec."""
from __future__ import annotations

import ast
import re
import subprocess
from pathlib import Path

import pytest

from video_pipeline.platform import windows_exec

PY_ROOT = Path(__file__).resolve().parents[1]
ENTRYPOINT = PY_ROOT / "video_pipeline" / "platform" / "windows_exec.py"
SPAWNERS = {"run", "Popen", "call", "check_call", "check_output", "getoutput", "getstatusoutput"}
# Direct subprocess calls that start Linux programs (uv, sys.executable, /usr/bin/ffprobe).
# A new direct call must be classified here on purpose; Windows exes go through run_windows.
LINUX_ONLY = {
    "daily_cli.py": 1,
    "relocate_existing_files.py": 1,
    "transcripts_cli.py": 1,  # detached sys.executable run-plan worker
    "unwatched_pipeline_runner.py": 1,
    "video_pipeline/domain/recording_dedup.py": 1,  # Linux ffprobe
    "video_pipeline/workflows/apply_worker.py": 1,  # detached sys.executable apply worker
    "video_pipeline/workflows/source_root.py": 1,
}
WINDOWS_HINTS = re.compile(r"\.exe\b|pwsh|/mnt/c/|find_pwsh7_executable|_pwsh\(|\blocal\(")


def _direct_calls():
    for path in sorted(PY_ROOT.rglob("*.py")):
        rel = path.relative_to(PY_ROOT).as_posix()
        if rel.startswith("tests/") or path == ENTRYPOINT or ".venv" in path.parts:
            continue
        source = path.read_text(encoding="utf-8")
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.Call):
                continue
            f = node.func
            direct = (isinstance(f, ast.Attribute) and f.attr in SPAWNERS
                      and isinstance(f.value, ast.Name) and f.value.id == "subprocess")
            if direct:
                yield rel, node.lineno, ast.get_source_segment(source, node) or ""
            # `from subprocess import run` style
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.ImportFrom) and node.module == "subprocess":
                bad = [a.name for a in node.names if a.name in SPAWNERS]
                if bad:
                    yield rel, node.lineno, f"from subprocess import {', '.join(bad)}"


def test_no_windows_exe_bypasses_the_entrypoint():
    counts: dict[str, int] = {}
    offenders = []
    for rel, line, segment in _direct_calls():
        counts[rel] = counts.get(rel, 0) + 1
        if segment.startswith("from subprocess"):
            offenders.append(f"{rel}:{line}: {segment}")
        elif WINDOWS_HINTS.search(segment):
            offenders.append(f"{rel}:{line}: Windows exe via subprocess; use run_windows/popen_windows")
    unexpected = {k: v for k, v in counts.items() if v > LINUX_ONLY.get(k, 0)}
    assert not offenders, "\n".join(offenders)
    assert not unexpected, (
        f"unclassified direct subprocess calls {unexpected}: Windows exe -> run_windows/popen_windows, "
        "Linux program -> add to LINUX_ONLY")


def test_deep_caller_cwd_still_starts_windows_exe_from_short_cwd(tmp_path, monkeypatch):
    deep = tmp_path.joinpath(*["very-long-plugin-copy-segment-" + str(i) for i in range(12)])
    deep.mkdir(parents=True)
    monkeypatch.chdir(deep)
    seen = {}

    def fake(cmd, **kw):
        seen.update(kw, cmd=cmd)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(subprocess, "run", fake)
    windows_exec.run_windows(["/mnt/c/Windows/System32/cmd.exe", "/c", "ver"], capture_output=True, timeout=5)
    assert seen["cwd"] == windows_exec.WINDOWS_SAFE_CWD
    assert seen["timeout"] == 5

    monkeypatch.setattr(subprocess, "Popen", fake)
    seen.clear()
    windows_exec.popen_windows(["tasklist.exe"])
    assert seen["cwd"] == windows_exec.WINDOWS_SAFE_CWD


def test_migrated_caller_ignores_deep_process_cwd(tmp_path, monkeypatch):
    from video_pipeline.platform import windows_pwsh_bridge as bridge

    deep = tmp_path.joinpath(*["x" * 60] * 6)
    deep.mkdir(parents=True)
    monkeypatch.chdir(deep)
    cwds = []

    def fake(cmd, **kw):
        cwds.append(kw.get("cwd"))
        return subprocess.CompletedProcess(cmd, 0, "7.5.0", "")

    monkeypatch.setattr(subprocess, "run", fake)
    bridge.find_pwsh7_executable()
    bridge.run_pwsh_file("/mnt/c/x.ps1", [])
    assert cwds and all(c == windows_exec.WINDOWS_SAFE_CWD for c in cwds)


def test_caller_cwd_is_validated():
    assert windows_exec.safe_windows_cwd("/mnt/b/VideoLibrary") == "/mnt/b/VideoLibrary"
    assert windows_exec.windows_cwd_text("/mnt/c/") == "C:\\"
    with pytest.raises(ValueError, match="windows_cwd_too_long"):
        windows_exec.safe_windows_cwd("/mnt/c/" + "/".join(["d" * 50] * 6))
    with pytest.raises(ValueError, match="windows_cwd_not_drive_mount"):
        windows_exec.safe_windows_cwd("/home/altair/plugin")
