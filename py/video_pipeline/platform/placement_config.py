"""Private history for the live placement rules (drive_routes + movie_grouping).

The live YAML files hold personal settings and stay outside git, so every change
is recorded in a local history directory instead: content, reason, diff and the
state it replaced. Entries are never edited or deleted by this module.
"""
import difflib
import hashlib
import json
import os
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path, PureWindowsPath

import yaml

from video_pipeline.domain.path_placement_rules import KNOWN_LAYOUTS, build_drive_routes, normalize_layout_name
from video_pipeline.platform.pathscan_common import windows_to_wsl_path
from video_pipeline.platform.writer_lock import writer_lock

TOP_LEVEL_KEYS = {"default_dest", "default_layout", "routes", "movie_grouping_path", "work_routes", "genre_overrides"}
ROUTE_KEYS = {"genre", "dest_root", "layout", "epg_genre_match", "title_patterns", "layout_rules"}
GROUPING_KEYS = {"version", "default_dest_root", "frames", "series"}
SERIES_KEYS = {"folder", "dest_root", "works", "work_layout"}
WORK_KEYS = {"title", "aliases", "folder"}
WORK_ROUTE_KEYS = {"works", "dest_root", "layout"}
LAYOUT_RULE_KEYS = {"layout", "programs", "epg_genre_match"}
ROUTES_NAME = "drive_routes.yaml"
GROUPING_NAME = "movie_grouping.yaml"


class ConfigError(ValueError):
    """The request was refused; the live files were not changed."""


class _StrictLoader(yaml.SafeLoader):
    pass


def _unique_mapping(loader, node, deep=False):
    seen = set()
    for key_node, _ in node.value:
        key = loader.construct_object(key_node, deep=True)
        if key in seen:
            raise ConfigError(f"duplicate key {key!r} at line {key_node.start_mark.line + 1}")
        seen.add(key)
    return yaml.SafeLoader.construct_mapping(loader, node, deep)


def _construct_mapping(loader, node):
    data = {}
    yield data
    data.update(_unique_mapping(loader, node))


_StrictLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping)


def _parse(raw, label):
    try:
        data = yaml.load(raw.decode("utf-8"), Loader=_StrictLoader)
    except (yaml.YAMLError, UnicodeDecodeError, ConfigError, TypeError) as exc:
        raise ConfigError(f"{label}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"{label}: top level must be a mapping")
    return data


def _absolute_root(value, where):
    if not isinstance(value, str) or not PureWindowsPath(value).is_absolute() or ".." in PureWindowsPath(value).parts:
        raise ConfigError(f"{where} must be an absolute Windows path: {value!r}")


def _known_keys(item, allowed, where):
    unknown = sorted(str(key) for key in set(item) - allowed)
    if unknown:
        raise ConfigError(f"{where}: unknown keys {unknown}")


def _layout(value, where):
    if not isinstance(value, str) or normalize_layout_name(value) not in KNOWN_LAYOUTS:
        raise ConfigError(f"{where}: unknown layout {value!r}")


def validate(routes_raw, grouping_raw):
    """Reject what the tolerant runtime loader would silently ignore."""
    data = _parse(routes_raw, ROUTES_NAME)
    _known_keys(data, TOP_LEVEL_KEYS, ROUTES_NAME)
    _absolute_root(data.get("default_dest"), "default_dest")
    if "default_layout" in data:
        _layout(data["default_layout"], "default_layout")
    routes = data.get("routes")
    if not isinstance(routes, list) or not routes:
        raise ConfigError("routes must be a nonempty list")
    genres = set()
    for index, route in enumerate(routes):
        where = f"routes[{index}]"
        if not isinstance(route, dict):
            raise ConfigError(f"{where} must be a mapping")
        genre = route.get("genre")
        if not isinstance(genre, str) or not genre.strip():
            raise ConfigError(f"{where} needs a genre")
        if genre in genres:
            raise ConfigError(f"{where}: duplicate genre {genre}")
        genres.add(genre)
        _known_keys(route, ROUTE_KEYS, f"{where} ({genre})")
        _absolute_root(route.get("dest_root"), f"{where} ({genre}) dest_root")
        if "layout" in route:
            _layout(route["layout"], f"{where} ({genre})")
        for field in ("epg_genre_match", "title_patterns"):
            value = route.get(field)
            if value is not None and (not isinstance(value, list) or any(not isinstance(v, str) or not v for v in value)):
                raise ConfigError(f"{where} ({genre}): {field} must be a list of strings")
    grouping = None
    if data.get("movie_grouping_path"):
        if grouping_raw is None:
            raise ConfigError("movie_grouping_path is set but the file is missing")
        grouping = _parse(grouping_raw, GROUPING_NAME)
    try:
        build_drive_routes(data, grouping)
    except Exception as exc:
        raise ConfigError(f"placement rules rejected: {exc}") from exc
    for route in routes:
        for rule in route.get("layout_rules") or []:
            _known_keys(rule, LAYOUT_RULE_KEYS, f"layout_rules of {route['genre']}")
    for route in data.get("work_routes") or []:
        _known_keys(route, WORK_ROUTE_KEYS, f"work route {route['dest_root']}")
    if grouping is not None:
        if grouping.get("default_dest_root") is not None:
            _absolute_root(grouping["default_dest_root"], "movie_grouping default_dest_root")
        _known_keys(grouping, GROUPING_KEYS, GROUPING_NAME)
        for item in grouping.get("series") or []:
            _known_keys(item, SERIES_KEYS, f"movie_grouping series {item.get('folder')}")
            for work in item.get("works") or []:
                if isinstance(work, dict):
                    _known_keys(work, WORK_KEYS, f"movie_grouping work {work.get('title')}")
                    aliases = work.get("aliases", [])
                    if not isinstance(aliases, list) or any(not isinstance(a, str) or not a.strip() for a in aliases):
                        raise ConfigError(f"movie_grouping work {work.get('title')}: aliases must be a list of nonempty strings")
            _absolute_root(item.get("dest_root"), f"movie_grouping series {item.get('folder')} dest_root")
    return {"routes": len(routes), "workRoutes": len(data.get("work_routes") or []),
            "movieGrouping": grouping is not None}


def _grouping_path(live, routes_raw):
    """Same resolution as load_drive_routes; None when unset or unreadable YAML."""
    try:
        data = yaml.safe_load(routes_raw.decode("utf-8"))
    except (yaml.YAMLError, UnicodeDecodeError):
        return None
    value = data.get("movie_grouping_path") if isinstance(data, dict) else None
    if not value:
        return None
    path = Path(windows_to_wsl_path(str(value)).replace("\\", "/"))
    return (path if path.is_absolute() else live.parent / path).resolve()


def _read_state(live):
    routes = live.read_bytes()
    grouping_path = _grouping_path(live, routes)
    grouping = grouping_path.read_bytes() if grouping_path and grouping_path.is_file() else None
    return {"routes": routes, "groupingPath": str(grouping_path) if grouping_path else None, "grouping": grouping}


def _digest(raw):
    return hashlib.sha256(raw).hexdigest() if raw is not None else None


def _identity(state):
    return {"routesSha256": _digest(state["routes"]), "groupingPath": state["groupingPath"],
            "groupingSha256": _digest(state["grouping"])}


def _write_atomic(path, raw):
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(handle, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        if path.exists():
            shutil.copymode(path, name)
        os.replace(name, path)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


def _restore(path, raw):
    """Put one file back without letting its failure stop the other file."""
    try:
        if (path.read_bytes() if path.is_file() else None) != raw:
            if raw is None:
                path.unlink()
            else:
                _write_atomic(path, raw)
        return True
    except OSError:
        return False


def _diff(old, new):
    chunks = []
    for name, key in ((ROUTES_NAME, "routes"), (GROUPING_NAME, "grouping")):
        before, after = ((state or {}).get(key) or b"" for state in (old, new))
        lines = difflib.unified_diff(before.decode("utf-8", "replace").splitlines(),
                                     after.decode("utf-8", "replace").splitlines(),
                                     f"before/{name}", f"after/{name}", lineterm="")
        chunks.extend(lines)
    return "\n".join(chunks) + ("\n" if chunks else "")


class PlacementConfig:
    def __init__(self, live, history_root):
        self.live = Path(live).resolve()
        if not self.live.is_file():
            raise ConfigError(f"live drive routes not found: {self.live}")
        key = hashlib.sha256(str(self.live).encode("utf-8")).hexdigest()[:12]
        self.dir = Path(history_root).expanduser().resolve() / f"{self.live.stem}-{key}"

    def _lock(self):
        return writer_lock(self.dir / "write.lock", timeout=10.0)

    def entries(self):
        if not self.dir.is_dir():
            return []
        # A directory without entry.json is an interrupted write, never a restore point.
        return [json.loads(path.read_text(encoding="utf-8")) for path in sorted(self.dir.glob("[0-9]*/entry.json"))]

    def _load(self, entry_id):
        folder = self.dir / entry_id
        entry = json.loads((folder / "entry.json").read_text(encoding="utf-8"))
        grouping = folder / GROUPING_NAME
        state = {"routes": (folder / ROUTES_NAME).read_bytes(), "groupingPath": entry["groupingPath"],
                 "grouping": grouping.read_bytes() if grouping.is_file() else None}
        if any(entry[key] != value for key, value in _identity(state).items()):
            raise ConfigError(f"history entry {entry_id} does not match its recorded hash")
        return entry, state

    def _record(self, state, *, kind, reason, parent, previous, restores=None):
        existing = self.entries()
        number = 1 + (int(existing[-1]["id"]) if existing else 0)
        entry_id = f"{number:06d}"
        folder = self.dir / entry_id
        if folder.exists():
            shutil.rmtree(folder)  # interrupted write: no entry.json, so it was never a restore point
        folder.mkdir(parents=True, mode=0o700)
        try:
            validate(state["routes"], state["grouping"])
            error = None
        except ConfigError as exc:
            error = str(exc)
        entry = {"id": entry_id, "at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "kind": kind,
                 "reason": reason, "parent": parent, "restores": restores, "livePath": str(self.live),
                 "validationError": error, **_identity(state)}
        _write_atomic(folder / ROUTES_NAME, state["routes"])
        if state["grouping"] is not None:
            _write_atomic(folder / GROUPING_NAME, state["grouping"])
        _write_atomic(folder / "change.diff", _diff(previous, state).encode("utf-8"))
        _write_atomic(folder / "entry.json", json.dumps(entry, ensure_ascii=False, indent=2).encode("utf-8"))
        return entry

    def _capture_live(self, reason, kind="snapshot"):
        """Record the live state if the newest entry does not already describe it."""
        live = _read_state(self.live)
        entries = self.entries()
        if entries and all(entries[-1][key] == value for key, value in _identity(live).items()):
            return entries[-1], live, False
        previous = self._load(entries[-1]["id"])[1] if entries else None
        entry = self._record(live, kind=kind, reason=reason, parent=entries[-1]["id"] if entries else None,
                             previous=previous)
        return entry, live, True

    def _install(self, target, before, **record):
        """Write, read back and record; any failure puts the old bytes of both files back."""
        grouping_path = Path(target["groupingPath"]) if target["groupingPath"] else None
        old_grouping = grouping_path.read_bytes() if grouping_path and grouping_path.is_file() else None
        try:
            if grouping_path and target["grouping"] != old_grouping:
                _write_atomic(grouping_path, target["grouping"])
            if target["routes"] != before["routes"]:
                _write_atomic(self.live, target["routes"])
            readback = _read_state(self.live)
            if _identity(readback) != _identity(target):
                raise ConfigError("readback does not match the requested content")
            validate(readback["routes"], readback["grouping"])
            return self._record(target, previous=before, **record)
        except BaseException as exc:
            failed = [str(path) for path, raw in ((self.live, before["routes"]), (grouping_path, old_grouping))
                      if path and not _restore(path, raw)]
            if failed:
                raise RuntimeError(f"{exc}; could not restore {failed}, use the newest history entry") from exc
            raise

    def check(self, routes=None, grouping=None):
        return validate(*(self._candidate(routes, grouping)[key] for key in ("routes", "grouping")))

    def _candidate(self, routes, grouping):
        raw = Path(routes).read_bytes() if routes else self.live.read_bytes()
        path = _grouping_path(self.live, raw)
        if grouping:
            if path is None:
                raise ConfigError("a movie grouping file was given but movie_grouping_path is not set")
            content = Path(grouping).read_bytes()
        else:
            content = path.read_bytes() if path and path.is_file() else None
        return {"routes": raw, "groupingPath": str(path) if path else None, "grouping": content}

    def snapshot(self, reason):
        with self._lock():
            entry, _, created = self._capture_live(_reason(reason))
            return {"entry": entry, "created": created}

    def apply(self, reason, routes=None, grouping=None):
        reason = _reason(reason)
        if not routes and not grouping:
            raise ConfigError("nothing to apply: pass the edited routes and/or movie grouping file")
        with self._lock():
            target = self._candidate(routes, grouping)
            summary = validate(target["routes"], target["grouping"])
            _refuse_unrecorded_overwrite(target, _read_state(self.live))
            head, live, _ = self._capture_live("変更前の状態 (履歴の外で編集された分を含む)", kind="unrecorded")
            if _identity(target) == _identity(live):
                return {"changed": False, "entry": head, "validation": summary}
            entry = self._install(target, live, kind="apply", reason=reason, parent=head["id"])
            return {"changed": True, "entry": entry, "validation": summary, "diff": _diff(live, target)}

    def rollback(self, reason):
        """Return to the state before the live one; repeated calls keep going back."""
        reason = _reason(reason)
        with self._lock():
            head, live, _ = self._capture_live("戻す前の状態 (履歴の外で編集された分)", kind="unrecorded")
            if not head["parent"]:
                raise ConfigError("no earlier state is recorded")
            goal, target = self._load(head["parent"])
            summary = validate(target["routes"], target["grouping"])
            _refuse_unrecorded_overwrite(target, live)
            entry = self._install(target, live, kind="rollback", reason=reason, parent=goal["parent"],
                                  restores=goal["id"])
            return {"changed": True, "entry": entry, "validation": summary, "diff": _diff(live, target)}

    def history(self):
        entries = self.entries()
        live = _identity(_read_state(self.live))
        recorded = bool(entries) and all(entries[-1][key] == value for key, value in live.items())
        return {"historyDir": str(self.dir), "liveIsRecorded": recorded, "entries": entries}


def _refuse_unrecorded_overwrite(target, live):
    """The live state only covers the grouping file its routes point at."""
    if not target["groupingPath"] or target["groupingPath"] == live["groupingPath"]:
        return
    path = Path(target["groupingPath"])
    if path.is_file() and path.read_bytes() != target["grouping"]:
        raise ConfigError(f"refusing to overwrite an unrecorded file, move it aside first: {path}")


def _reason(value):
    text = str(value or "").strip()
    if not text:
        raise ConfigError("a reason is required")
    return text
