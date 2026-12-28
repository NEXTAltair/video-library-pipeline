#!/usr/bin/env python3
"""video_pipeline_deploy_encoder: dry-run / apply / rollback of assets/encoder into the EDCB bat folder."""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from video_pipeline.application import encoder_deploy as D  # noqa: E402
from video_pipeline.platform.windows_exec import run_windows  # noqa: E402


def find_windows_python() -> str:
    """`where python` via WSL interop, skipping the Microsoft Store alias."""
    try:
        r = run_windows(["/mnt/c/Windows/System32/cmd.exe", "/c", "where python"], capture_output=True,
                           timeout=30)
        for line in r.stdout.decode("cp932", errors="replace").splitlines():
            line = line.strip()
            if line.lower().endswith("python.exe") and "windowsapps" not in line.lower():
                return line
    except (OSError, subprocess.SubprocessError):
        pass
    return "python"


def summarize(result: dict, verbose: bool) -> dict:
    if verbose:
        return result
    out = dict(result)
    out["files"] = [{k: v for k, v in f.items() if k != "diff"} | {"diff_lines": len(f.get("diff", []))}
                    for f in result.get("files", [])]
    return out


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--action", choices=["dry-run", "apply", "rollback"], default="dry-run")
    p.add_argument("--edcb-root", default=D.DEFAULT_EDCB_ROOT)
    p.add_argument("--haas-source", default=D.DEFAULT_HAAS_SOURCE)
    p.add_argument("--python", default="")
    p.add_argument("--ffmpeg", default=D.DEFAULT_FFMPEG)
    p.add_argument("--ffprobe", default="")
    p.add_argument("--haas-threads", type=int, default=16)
    p.add_argument("--disable-transcribe", action="store_true")
    p.add_argument("--force", action="store_true", help="rollback: ignore hand edits")
    p.add_argument("--with-diff", action="store_true")
    a = p.parse_args(argv)
    opts = D.DeployOptions(edcb_root=a.edcb_root, haas_source=a.haas_source,
                           python=a.python or find_windows_python(), ffmpeg=a.ffmpeg, ffprobe=a.ffprobe,
                           haas_threads=a.haas_threads, transcribe_enabled=not a.disable_transcribe)
    try:
        if a.action == "dry-run":
            result = D.plan(opts)
        elif a.action == "apply":
            result = D.apply(opts)
        else:
            result = D.rollback(opts, force=a.force)
    except Exception as exc:
        result = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    print(json.dumps(summarize(result, a.with_diff or a.action == "dry-run"), ensure_ascii=False))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
