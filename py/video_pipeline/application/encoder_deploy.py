"""Deploy the bundled EDCB post-recording encoder (assets/encoder) next to BatFilePath.

The EDCB ini files are only read. Files are written into the BatFilePath directory with a
backup, read-back hash verification, a PowerShell syntax check and a manifest so a later
run can detect hand edits and roll back.
"""
from __future__ import annotations

import difflib
import hashlib
import json
import re
import shutil
import subprocess
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path, PureWindowsPath
from typing import Callable

from video_pipeline.platform.pathscan_common import windows_to_wsl_path
from video_pipeline.platform.windows_exec import run_windows

ASSET_DIR = Path(__file__).resolve().parents[3] / "assets" / "encoder"
BUNDLED_FILES = ("autoencode.bat", "autoencode.ps1", "transcribe_batch.py",
                 "EncodePreset01.json", "EncodePreset02.json")
CONFIG_NAME = "encoder.config.json"
MANIFEST_NAME = "manifest.json"
HAAS_DIR = "haas"
HAAS_EXE = "haas-gguf.exe"
HAAS_MODEL = "haas-ja-v1.5-q8_0.gguf"
DEFAULT_EDCB_ROOT = r"C:\TVRec\EDCB"
DEFAULT_HAAS_SOURCE = r"C:\Users\altai\goma\haas"
DEFAULT_FFMPEG = r"C:\Users\altai\AppData\Local\Microsoft\WinGet\Links\ffmpeg.exe"
TEXT_SUFFIXES = {".bat", ".ps1", ".py", ".json"}


# ---------------------------------------------------------------- ini

def decode_ini(data: bytes) -> str:
    if data.startswith(b"\xff\xfe") or data.startswith(b"\xfe\xff"):
        return data.decode("utf-16")
    if data.startswith(b"\xef\xbb\xbf"):
        return data[3:].decode("utf-8")
    if len(data) >= 2 and data[1:2] == b"\x00":
        return data.decode("utf-16-le")
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return data.decode("cp932", errors="replace")


def parse_ini(text: str) -> dict[str, dict[str, str]]:
    sections: dict[str, dict[str, str]] = {}
    current = sections.setdefault("", {})
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith((";", "#")):
            continue
        if line.startswith("[") and line.endswith("]"):
            current = sections.setdefault(line[1:-1], {})
        elif "=" in line:
            key, value = line.split("=", 1)
            current[key.strip()] = value.strip()
    return sections


def read_ini(path: Path) -> dict[str, dict[str, str]]:
    return parse_ini(decode_ini(path.read_bytes()))


def strip_bat_tag(value: str) -> str:
    """`C:\\x\\autoencode.bat*TEST録画タグ` -> `C:\\x\\autoencode.bat` (EDCB の録画タグ)."""
    return value.split("*", 1)[0].strip()


def bat_file_paths(ini: dict[str, dict[str, str]]) -> list[dict[str, str]]:
    found = []
    for section, values in ini.items():
        for key, value in values.items():
            if key.lower() == "batfilepath" and strip_bat_tag(value):
                found.append({"section": section, "raw": value, "path": strip_bat_tag(value)})
    return found


def individual_bat_refs(text: str) -> list[str]:
    out = []
    for line in text.splitlines():
        for field in re.split(r"\t", line):
            value = strip_bat_tag(field)
            if re.search(r"\.(bat|cmd|ps1)$", value, re.I):
                out.append(value)
    return out


def rec_folders(common: dict[str, dict[str, str]]) -> list[str]:
    values = common.get("SET", {})
    keyed = sorted(((int(m.group(1)), v) for k, v in values.items()
                    if (m := re.fullmatch(r"RecFolderPath(\d+)", k))), key=lambda x: x[0])
    return [v for _, v in keyed]


# ---------------------------------------------------------------- helpers

def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def local(path: str) -> Path:
    if "%LOCALAPPDATA%" in path:
        path = path.replace("%LOCALAPPDATA%", str(Path.home()) if not Path("/mnt/c/Users").is_dir()
                            else _windows_localappdata())
    return Path(windows_to_wsl_path(path))


def _windows_localappdata() -> str:
    try:
        r = run_windows(["/mnt/c/Windows/System32/cmd.exe", "/c", "echo %LOCALAPPDATA%"],
                           capture_output=True, timeout=30)
        value = r.stdout.decode("cp932", errors="replace").strip()
        if re.match(r"^[A-Za-z]:\\", value):
            return value
    except (OSError, subprocess.SubprocessError):
        pass
    return "%LOCALAPPDATA%"


def win_join(base: str, *parts: str) -> str:
    if re.match(r"^[A-Za-z]:", base):
        return str(PureWindowsPath(base, *parts))
    return str(Path(base, *parts))


def parse_ps1_settings(text: str) -> dict[str, str]:
    names = {"handbrakeCliPath": "handbrake_cli", "outputDir": "output_dir", "logDir": "log_dir",
             "errorDir": "error_dir", "highQualityPresetName": "high_quality_preset",
             "defaultPresetName": "default_preset"}
    out = {}
    for var, key in names.items():
        m = re.search(r'^\$' + var + r'\s*=\s*"([^"]*)"', text, re.M)
        if m:
            out[key] = m.group(1)
    return out


def text_diff(old: bytes | None, new: bytes, name: str, limit: int = 120) -> list[str]:
    def lines(data):
        return data.decode("utf-8-sig", errors="replace").splitlines()
    diff = list(difflib.unified_diff(lines(old) if old is not None else [], lines(new),
                                     f"current/{name}", f"bundled/{name}", lineterm="", n=1))
    return diff if len(diff) <= limit else diff[:limit] + [f"... ({len(diff) - limit} more lines)"]


# ---------------------------------------------------------------- probes

def default_probe(dep: str, value: str) -> dict:
    """Check one dependency. Runs Windows executables through WSL interop."""
    result: dict = {"name": dep, "path": value, "ok": False}
    try:
        if dep in {"handbrake", "haas_exe_source", "haas_model_source"}:
            result["ok"] = local(value).is_file()
        elif dep == "ffmpeg":
            r = run_windows([str(local(value)), "-hide_banner", "-buildconf"],
                               capture_output=True, text=True, errors="replace", timeout=60)
            result["libaribcaption"] = "libaribcaption" in (r.stdout + r.stderr)
            result["ok"] = r.returncode == 0 and result["libaribcaption"]
        elif dep in {"python", "pwsh"}:
            flag = "--version" if dep == "python" else "-Version"
            r = run_windows([str(local(value)), flag], capture_output=True, text=True,
                               errors="replace", timeout=60)
            result["version"] = (r.stdout or r.stderr).strip()
            result["ok"] = r.returncode == 0
    except (OSError, subprocess.SubprocessError) as exc:
        result["error"] = str(exc)
    return result


def default_syntax_check(ps1: Path) -> dict:
    """Parse the deployed script with pwsh7 without running it.

    The source goes over stdin so the check never depends on how Windows
    resolves the file path (Linux paths are not reachable from C:\\).
    """
    import base64
    from video_pipeline.platform.windows_pwsh_bridge import find_pwsh7_executable
    pwsh = find_pwsh7_executable()
    source = Path(ps1).read_text(encoding="utf-8-sig")
    script = ("[Console]::InputEncoding=[Text.UTF8Encoding]::new($false);"
              "$s=[Console]::In.ReadToEnd();$e=$null;$t=$null;"
              "[void][System.Management.Automation.Language.Parser]::ParseInput($s,[ref]$t,[ref]$e);"
              "if($e){$e|%{$_.Message};exit 1}else{'ok'}")
    encoded = base64.b64encode(script.encode("utf-16le")).decode("ascii")
    r = run_windows([pwsh, "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
                    input=source, capture_output=True, text=True, encoding="utf-8",
                    errors="replace", timeout=120)
    return {"ok": r.returncode == 0 and "ok" in r.stdout, "output": (r.stdout + r.stderr).strip()[-2000:]}


# ---------------------------------------------------------------- plan

@dataclass
class DeployOptions:
    edcb_root: str = DEFAULT_EDCB_ROOT
    haas_source: str = DEFAULT_HAAS_SOURCE
    python: str = ""
    ffmpeg: str = DEFAULT_FFMPEG
    ffprobe: str = ""
    # autoencode.bat: %ProgramFiles%\PowerShell\7\pwsh.exe, else the WindowsApps alias
    pwsh: tuple[str, ...] = (r"C:\Program Files\PowerShell\7\pwsh.exe",
                             r"%LOCALAPPDATA%\Microsoft\WindowsApps\pwsh.exe")
    haas_threads: int = 16
    transcribe_enabled: bool = True
    asset_dir: Path = ASSET_DIR
    probe: Callable[[str, str], dict] = default_probe
    syntax_check: Callable[[Path], dict] = default_syntax_check
    now: Callable[[], datetime] = field(default=lambda: datetime.now(timezone.utc))


def detect_target(opts: DeployOptions) -> dict:
    root = opts.edcb_root
    srv_path, common_path = local(win_join(root, "EpgTimerSrv.ini")), local(win_join(root, "Common.ini"))
    detected: dict = {"edcb_root": root, "epgtimersrv_ini": str(srv_path), "blockers": []}
    if not srv_path.is_file():
        detected["blockers"].append({"code": "epgtimersrv_ini_missing", "path": str(srv_path)})
        return detected
    bats = bat_file_paths(read_ini(srv_path))
    detected["bat_file_paths"] = bats
    if common_path.is_file():
        detected["rec_folders"] = rec_folders(read_ini(common_path))
    # Reservations and auto-add rules carry their own BatFilePath copy (tab separated).
    refs = []
    for name in ("Reserve.txt", "EpgAutoAdd.txt"):
        p = local(win_join(root, "Setting", name))
        if p.is_file():
            counts: dict[str, int] = {}
            for value in individual_bat_refs(decode_ini(p.read_bytes())):
                counts[value] = counts.get(value, 0) + 1
            detected.setdefault("individual_bat_refs", {})[name] = counts
            refs.extend(counts)
    unique = sorted({b.casefold(): b for b in [x["path"] for x in bats] + refs}.values())
    if not unique:
        detected["blockers"].append({"code": "bat_file_path_missing"})
    elif len(unique) > 1:
        detected["blockers"].append({"code": "bat_file_path_ambiguous", "candidates": unique})
    else:
        bat = unique[0]
        name = PureWindowsPath(bat).name if re.match(r"^[A-Za-z]:", bat) else Path(bat).name
        detected["bat_file_path"] = bat
        detected["target_dir"] = str(PureWindowsPath(bat).parent) if re.match(r"^[A-Za-z]:", bat) else str(Path(bat).parent)
        if name.casefold() != "autoencode.bat":
            detected["blockers"].append({"code": "bat_name_mismatch", "bat": bat})
    return detected


def build_config(opts: DeployOptions, target_dir: str, current: dict) -> dict:
    python = opts.python or "python"
    ffprobe = opts.ffprobe or re.sub(r"ffmpeg(\.exe)?$", lambda m: "ffprobe" + (m.group(1) or ""), opts.ffmpeg, flags=re.I)
    return {
        "schema_version": 1,
        "handbrake_cli": current.get("handbrake_cli", win_join(opts.edcb_root, "HandBrakeCLI.exe")),
        "output_dir": current.get("output_dir", r"B:\未視聴"),
        "log_dir": current.get("log_dir", win_join(target_dir, "Log")),
        "error_dir": current.get("error_dir", r"J:\TVFile\EncodeError"),
        "high_quality_preset": current.get("high_quality_preset", "MovieDramaAnime"),
        "default_preset": current.get("default_preset", "News720"),
        "transcribe_enabled": bool(opts.transcribe_enabled),
        "python": python,
        "ffmpeg": opts.ffmpeg,
        "ffprobe": ffprobe,
        "haas_exe": win_join(target_dir, HAAS_DIR, HAAS_EXE),
        "haas_model": win_join(target_dir, HAAS_DIR, HAAS_MODEL),
        "haas_threads": int(opts.haas_threads),
    }


def _read_manifest(target: Path) -> dict | None:
    p = target / MANIFEST_NAME
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else None


def plan(opts: DeployOptions) -> dict:
    detected = detect_target(opts)
    out: dict = {"ok": True, "mode": "dry_run", "detected": detected, "blockers": list(detected["blockers"])}
    target_dir = detected.get("target_dir")
    if not target_dir:
        out["ok"] = False
        return out
    target = local(target_dir)
    out["target_dir"] = target_dir
    manifest = _read_manifest(target)
    current_ps1 = target / "autoencode.ps1"
    current = parse_ps1_settings(current_ps1.read_text(encoding="utf-8-sig", errors="replace")) if current_ps1.is_file() else {}
    existing_config = target / CONFIG_NAME
    if existing_config.is_file():
        try:
            current.update({k: v for k, v in json.loads(existing_config.read_text(encoding="utf-8")).items()
                            if k in {"handbrake_cli", "output_dir", "log_dir", "error_dir",
                                     "high_quality_preset", "default_preset"}})
        except ValueError:
            pass
    config = build_config(opts, target_dir, current)
    out["config"] = config
    payloads = {name: (opts.asset_dir / name).read_bytes() for name in BUNDLED_FILES}
    payloads[CONFIG_NAME] = (json.dumps(config, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    files = []
    for name, data in payloads.items():
        dst = target / name
        old = dst.read_bytes() if dst.is_file() else None
        entry = {"name": name, "sha256": sha256_bytes(data), "size": len(data),
                 "action": "create" if old is None else ("unchanged" if old == data else "update")}
        if old is not None:
            entry["current_sha256"] = sha256_bytes(old)
        if entry["action"] != "unchanged" and Path(name).suffix in TEXT_SUFFIXES:
            entry["diff"] = text_diff(old, data, name)
        files.append(entry)
    out["files"] = files
    # Hand edits after the last deploy stop everything: never overwrite unknown changes.
    if manifest:
        out["manifest"] = {"deployed_at": manifest.get("deployed_at"), "backup_dir": manifest.get("backup_dir")}
        for name, sha in manifest.get("files", {}).items():
            p = target / name
            if p.is_file() and sha256_file(p) != sha:
                out["blockers"].append({"code": "manual_edit_detected", "file": name})
            elif not p.is_file():
                out["blockers"].append({"code": "deployed_file_missing", "file": name})
    haas = []
    for name in (HAAS_EXE, HAAS_MODEL):
        src = local(win_join(opts.haas_source, name))
        dst = target / HAAS_DIR / name
        rec = (manifest or {}).get("haas", {}).get(name)
        entry = {"name": name, "source": win_join(opts.haas_source, name),
                 "dest": win_join(target_dir, HAAS_DIR, name),
                 "source_size": src.stat().st_size if src.is_file() else None}
        if dst.is_file() and rec and dst.stat().st_size == rec.get("size"):
            entry["action"] = "present"
        elif dst.is_file():
            entry["action"] = "verify"  # present without manifest record: hash it on apply
        elif src.is_file():
            entry["action"] = "copy"
        else:
            entry["action"] = "missing"
            out["blockers"].append({"code": "haas_source_missing", "path": entry["source"]})
        haas.append(entry)
    out["haas"] = haas
    pwsh_results = [opts.probe("pwsh", candidate) for candidate in opts.pwsh]
    deps = [next((r for r in pwsh_results if r.get("ok")), pwsh_results[-1]), opts.probe("python", config["python"]),
            opts.probe("ffmpeg", config["ffmpeg"]), opts.probe("handbrake", config["handbrake_cli"]),
            opts.probe("haas_exe_source", win_join(opts.haas_source, HAAS_EXE)),
            opts.probe("haas_model_source", win_join(opts.haas_source, HAAS_MODEL))]
    out["dependencies"] = deps
    out["warnings"] = [f"dependency_not_ready:{d['name']}" for d in deps if not d.get("ok")]
    out["ok"] = not out["blockers"]
    return out


# ---------------------------------------------------------------- apply / rollback

def apply(opts: DeployOptions) -> dict:
    result = plan(opts)
    result["mode"] = "apply"
    if result["blockers"]:
        result["ok"] = False
        result["applied"] = False
        return result
    target = local(result["target_dir"])
    stamp = opts.now().strftime("%Y%m%dT%H%M%S%fZ")
    backup = target / "backup" / stamp
    backup.mkdir(parents=True, exist_ok=False)
    previous_manifest = target / MANIFEST_NAME
    backed_up, created = [], []
    if previous_manifest.is_file():
        shutil.copy2(previous_manifest, backup / MANIFEST_NAME)
    for entry in result["files"]:
        dst = target / entry["name"]
        if dst.is_file():
            shutil.copy2(dst, backup / entry["name"])
            backed_up.append(entry["name"])
        else:
            created.append(entry["name"])
    payloads = {name: (opts.asset_dir / name).read_bytes() for name in BUNDLED_FILES}
    payloads[CONFIG_NAME] = (json.dumps(result["config"], ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    try:
        for name, data in payloads.items():
            dst = target / name
            tmp = target / (name + ".deploy-tmp")
            tmp.write_bytes(data)
            tmp.replace(dst)
            if sha256_file(dst) != sha256_bytes(data):
                raise RuntimeError(f"readback_hash_mismatch:{name}")
        haas_records = {}
        prior = (_read_manifest_from(backup) or {}).get("haas", {})
        for entry in result["haas"]:
            dst = target / HAAS_DIR / entry["name"]
            if entry["action"] == "copy":
                dst.parent.mkdir(parents=True, exist_ok=True)
                src = local(entry["source"])
                source_sha = sha256_file(src)
                tmp = dst.with_name(dst.name + ".deploy-tmp")
                shutil.copyfile(src, tmp)
                tmp.replace(dst)
                created.append(f"{HAAS_DIR}/{entry['name']}")
                if sha256_file(dst) != source_sha:
                    raise RuntimeError(f"readback_hash_mismatch:{entry['name']}")
                haas_records[entry["name"]] = {"sha256": source_sha, "size": dst.stat().st_size, "source": entry["source"]}
            elif entry["action"] == "present" and entry["name"] in prior:
                haas_records[entry["name"]] = prior[entry["name"]]
            else:
                haas_records[entry["name"]] = {"sha256": sha256_file(dst), "size": dst.stat().st_size, "source": entry["source"]}
        check = opts.syntax_check(target / "autoencode.ps1")
        result["syntax_check"] = check
        if not check.get("ok"):
            raise RuntimeError("pwsh_syntax_check_failed")
        manifest = {"schema_version": 1, "deployed_at": opts.now().isoformat(timespec="seconds"),
                    "target_dir": result["target_dir"], "backup_dir": str(Path("backup") / stamp),
                    "files": {name: sha256_bytes(data) for name, data in payloads.items()},
                    "backed_up": backed_up, "created": created, "haas": haas_records}
        (target / MANIFEST_NAME).write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        (backup / "deploy.json").write_text(json.dumps({"backed_up": backed_up, "created": created},
                                                       ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    except Exception as exc:
        _restore(target, backup, backed_up, created)
        result.update(ok=False, applied=False, error=str(exc), restored_from=str(backup))
        return result
    result.update(ok=True, applied=True, backup_dir=str(backup), manifest=manifest)
    return result


def _read_manifest_from(directory: Path) -> dict | None:
    p = directory / MANIFEST_NAME
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else None


def _restore(target: Path, backup: Path, backed_up: list[str], created: list[str]) -> None:
    for name in created:
        p = target / name
        if p.is_file():
            p.unlink()
    for name in backed_up:
        shutil.copy2(backup / name, target / name)
    if (backup / MANIFEST_NAME).is_file():
        shutil.copy2(backup / MANIFEST_NAME, target / MANIFEST_NAME)
    elif (target / MANIFEST_NAME).is_file():
        (target / MANIFEST_NAME).unlink()


def rollback(opts: DeployOptions, *, force: bool = False) -> dict:
    detected = detect_target(opts)
    out: dict = {"ok": False, "mode": "rollback", "detected": detected, "blockers": list(detected["blockers"])}
    if not detected.get("target_dir"):
        return out
    target = local(detected["target_dir"])
    manifest = _read_manifest(target)
    if not manifest:
        out["blockers"].append({"code": "manifest_missing"})
        return out
    for name, sha in manifest.get("files", {}).items():
        p = target / name
        if p.is_file() and sha256_file(p) != sha and not force:
            out["blockers"].append({"code": "manual_edit_detected", "file": name})
    if out["blockers"]:
        return out
    backup = target / manifest["backup_dir"]
    if not backup.is_dir():
        out["blockers"].append({"code": "backup_missing", "path": str(backup)})
        return out
    # Keep the copied haas binaries unless they were created by this deploy.
    _restore(target, backup, manifest.get("backed_up", []), manifest.get("created", []))
    out.update(ok=True, restored_from=str(backup), restored=manifest.get("backed_up", []),
               removed=manifest.get("created", []))
    return out
