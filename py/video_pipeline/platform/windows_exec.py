"""Single entry point for starting Windows executables from WSL.

WSL interop hands the Linux cwd to the Windows process. When that cwd is not a
drive mount, or its Windows form is close to MAX_PATH (260), CreateProcess
fails and every exe dies with ``Invalid argument``. A plugin loaded from a
deep temporary copy inherits exactly such a cwd, so every Windows exe
(pwsh, python.exe, ffmpeg, cmd.exe, tasklist.exe, ...) must start through
``run_windows`` / ``popen_windows``, which pin the cwd to a short Windows path.

Encoding, timeout and error handling stay with the caller (passed through as
keyword arguments), matching windows_pwsh_bridge / windows_probe_batch.
"""
from __future__ import annotations

import subprocess
from typing import Any, Sequence

# Short, always-present Windows directory reachable from WSL.
WINDOWS_SAFE_CWD = "/mnt/c/"
# SetCurrentDirectory allows MAX_PATH - 2 including the trailing backslash.
# Keep a margin so a valid caller cwd never brushes against the limit.
WINDOWS_MAX_CWD_CHARS = 240


def windows_cwd_text(cwd: str) -> str:
    """Windows form of a WSL drive-mount directory (``/mnt/c/x`` -> ``C:\\x\\``)."""
    s = str(cwd)
    if not (s.startswith("/mnt/") and len(s) >= 6 and s[5].isalpha() and (len(s) == 6 or s[6] == "/")):
        raise ValueError(f"windows_cwd_not_drive_mount: {s}")
    rest = s[7:].strip("/").replace("/", "\\")
    return f"{s[5].upper()}:\\" + (rest + "\\" if rest else "")


def safe_windows_cwd(cwd: str | None = None) -> str:
    """Return the cwd to use for a Windows exe; reject paths Windows cannot use."""
    if cwd is None:
        return WINDOWS_SAFE_CWD
    text = windows_cwd_text(str(cwd))
    if len(text) > WINDOWS_MAX_CWD_CHARS:
        raise ValueError(f"windows_cwd_too_long: {len(text)} chars > {WINDOWS_MAX_CWD_CHARS}: {cwd}")
    return str(cwd)


def run_windows(cmd: Sequence[Any], *, cwd: str | None = None, **kwargs: Any) -> subprocess.CompletedProcess:
    """subprocess.run for a Windows exe with a short, validated cwd."""
    return subprocess.run(list(cmd), cwd=safe_windows_cwd(cwd), **kwargs)


def popen_windows(cmd: Sequence[Any], *, cwd: str | None = None, **kwargs: Any) -> subprocess.Popen:
    """subprocess.Popen for a Windows exe with a short, validated cwd."""
    return subprocess.Popen(list(cmd), cwd=safe_windows_cwd(cwd), **kwargs)
