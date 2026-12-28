"""SQLite DB のバックアップ・リストア・ローテーション。

バックアップ方式: SQLite online backup + integrity_check。
命名規則: mediaops.sqlite.bak_{YYYYMMDD}_{HHMMSS}[_{descriptor}]_{unique_id}
保存先: DB と同じディレクトリ (e.g. /mnt/b/_AI_WORK/db/)
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import stat
import uuid
from contextlib import closing
from datetime import datetime
from pathlib import Path
from video_pipeline.platform.pathscan_common import windows_to_wsl_path
from video_pipeline.platform.sqlite_snapshot import online_snapshot, check_integrity, readonly_connection


def _ts_now() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def _bak_pattern(db_path: str) -> re.Pattern:
    base = os.path.basename(db_path)
    return re.compile(r"^" + re.escape(base) + r"\.bak_(\d{8}_\d{6})(?:_(.+))?$")


LIVE_BACKUP_TIMEOUT_SECONDS = 120


def backup_db(db_path: str, descriptor: str = "") -> tuple[bool, str, str]:
    """WALを含む整合したSQLite snapshotを、一意の新規パスへ作成する。

    実運用のNTFS上のDB退避はコピーに最大120秒を許す。preview等の共通既定は変更しない。

    Args:
        db_path: 現在の DB パス
        descriptor: 省略可。バックアップ名のサフィックス (e.g. "pre_apply", "pre_relocate")

    Returns:
        (success, backup_path, error_message)
    """
    if not os.path.isfile(db_path):
        return False, "", f"db_path does not exist or is not a file: {db_path}"

    ts = _ts_now()
    desc = descriptor.strip()
    if desc and not re.fullmatch(r"[A-Za-z0-9_.-]+", desc):
        return False, "", "invalid backup descriptor"
    if desc:
        backup_path = f"{db_path}.bak_{ts}_{desc}"
    else:
        backup_path = f"{db_path}.bak_{ts}"

    backup_path += "_" + uuid.uuid4().hex
    try:
        online_snapshot(db_path, backup_path, timeout=LIVE_BACKUP_TIMEOUT_SECONDS)
    except (OSError, sqlite3.Error, ValueError, TimeoutError) as e:
        return False, "", f"snapshot failed: {e}"

    return True, backup_path, ""


def list_backups(db_path: str) -> list[dict]:
    """既存バックアップの一覧を返す。

    Returns: [{"path": str, "size_bytes": int, "created_at": str, "descriptor": str}, ...]
    新しい順にソート。
    """
    db_dir = os.path.dirname(os.path.abspath(db_path))
    pattern = _bak_pattern(db_path)
    results = []

    try:
        entries = os.listdir(db_dir)
    except OSError:
        return []

    for name in entries:
        if ".failed_" in name or name.endswith(("-wal", "-shm", "-journal")):
            continue
        m = pattern.match(name)
        if not m:
            continue
        full_path = os.path.join(db_dir, name)
        try:
            stat = os.stat(full_path)
            size = stat.st_size
            mtime = stat.st_mtime
        except OSError:
            continue

        ts_str = m.group(1)  # YYYYMMDD_HHMMSS
        descriptor = m.group(2) or ""
        try:
            created_at = datetime.strptime(ts_str, "%Y%m%d_%H%M%S").isoformat()
        except ValueError:
            created_at = ts_str

        results.append({
            "path": full_path,
            "size_bytes": size,
            "created_at": created_at,
            "descriptor": descriptor,
            "_mtime": mtime,
        })

    results.sort(key=lambda x: x["_mtime"], reverse=True)
    for r in results:
        del r["_mtime"]
    return results


def restore_db(db_path: str, backup_path: str) -> tuple[bool, str]:
    """バックアップから DB をリストアする。

    リストア前に現在の DB を .bak_{ts}_pre_restore として退避。

    Returns:
        (success, error_message)
    """
    if not os.path.isfile(backup_path):
        return False, f"backup_path does not exist or is not a file: {backup_path}"

    try:
        check_integrity(backup_path)
    except (OSError, sqlite3.Error, ValueError) as e:
        return False, f"invalid restore snapshot: {e}"
    if Path(db_path).resolve() == Path(backup_path).resolve():
        return False, "cannot restore a database onto itself"

    if os.path.isfile(db_path):
        ok, pre_restore_path, err = backup_db(db_path, descriptor="pre_restore")
        if not ok:
            return False, f"failed to back up current DB before restore: {err}"

    try:
        with closing(readonly_connection(backup_path)) as source, closing(sqlite3.connect(db_path)) as target:
            source.backup(target)
        check_integrity(db_path)
    except (OSError, sqlite3.Error, ValueError) as e:
        return False, f"restore failed: {e}"

    return True, ""


# backup_db() がこのプラグインの自動処理のために作る名前だけを整理対象にする。
# 手動で付けた名前や形式の分からないものは、件数に関係なく残す。
_AUTO_BACKUP = re.compile(
    r"^\d{8}_\d{6}_(?:pre_relocate_apply|pre_apply_reviewed_metadata)_[0-9a-f]{32}$"
)


class RetentionError(ValueError):
    """参照を確認できない。何も削除していない。"""


def _strings(value):
    """JSONの値とキーに含まれる文字列。"""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)


def _run_references(ops_root: str, names: list[str]) -> dict[str, list[str]]:
    """完了していないrunが名指しするバックアップ名 -> run_id。

    completeのrunは処理を終えているので保護しない。それ以外 (failed、blocked、
    未知の状態を含む) は調査や再開に使うので保護する。1件でも読めなければ中止する。
    """
    runs = Path(windows_to_wsl_path(str(ops_root))) / "runs"
    refs: dict[str, list[str]] = {}
    try:
        run_dirs = sorted(p for p in runs.iterdir() if p.is_dir())
    except OSError as e:
        raise RetentionError(f"runs directory is not readable: {e}") from e
    for run_dir in run_dirs:
        manifest = run_dir / "run.json"
        try:
            text = manifest.read_text(encoding="utf-8")
            data = json.loads(text)
            phase = data["phase"]
        except FileNotFoundError as e:
            # 正規の計画を直接適用した記録にはrun.jsonが無い。DB反映か中断整理の
            # 完了記録があれば終わった作業とみなし、無ければ従来どおり中止する。
            apply_dir = run_dir / "apply"
            if (apply_dir / "db_committed.json").is_file() or (apply_dir / "interruption_settled.json").is_file():
                continue
            raise RetentionError(f"run manifest is missing and no completion record: {run_dir}: {e}") from e
        except (OSError, ValueError, KeyError, TypeError) as e:
            raise RetentionError(f"run manifest is not readable: {manifest}: {e}") from e
        if phase == "complete":
            continue
        # 名前を正規表現で切り出すと空白や非ASCIIを含むDB名を取りこぼすので、実在する名前で照合する。
        mentions = "\n".join(t for t in _strings(data) if ".bak_" in t)
        for name in names:
            if name in mentions:
                refs.setdefault(name, []).append(run_dir.name)
    return refs


def classify_backups(db_path: str, ops_root: str, keep: int = 10) -> list[dict]:
    """全バックアップを保持理由つきで分類する。読み取り専用。

    class: unclassified (手動・形式不明) / referenced (未完了runが参照) /
           recent (新しい方からkeep件) / removable
    """
    if keep < 0:
        raise ValueError("keep must be nonnegative")
    if not str(ops_root or "").strip():
        raise RetentionError("ops root is required to check run references")
    backups = list_backups(db_path)
    refs = _run_references(ops_root, [os.path.basename(item["path"]) for item in backups])
    prefix = os.path.basename(db_path) + ".bak_"
    auto_seen = 0
    for item in backups:
        name = os.path.basename(item["path"])
        runs = refs.get(name, [])
        is_auto = bool(_AUTO_BACKUP.fullmatch(name[len(prefix):])) and stat.S_ISREG(os.lstat(item["path"]).st_mode)
        if is_auto:
            auto_seen += 1
        if not is_auto:
            item["class"] = "unclassified"
        elif runs:
            item["class"] = "referenced"
        elif auto_seen <= keep:
            item["class"] = "recent"
        else:
            item["class"] = "removable"
        item["referenced_by"] = runs
    return backups


def summarize_backups(items: list[dict]) -> dict:
    out = {k: {"count": 0, "size_bytes": 0} for k in ("unclassified", "referenced", "recent", "removable")}
    for item in items:
        out[item["class"]]["count"] += 1
        out[item["class"]]["size_bytes"] += item["size_bytes"]
    return out


def rotate_backups(db_path: str, keep: int = 10, *, ops_root: str) -> tuple[int, list[str]]:
    """removableだけを削除する。参照を確認できなければRetentionErrorで何も消さない。

    呼び出し元のrelocateがwriter lockを持ったままこの処理を子プロセスで呼ぶため、
    ここではlockを取らない。直近のkeep件は常に残る。

    Returns:
        (deleted_count, deleted_paths)
    """
    deleted: list[str] = []
    for item in classify_backups(db_path, ops_root, keep):
        if item["class"] != "removable":
            continue
        try:
            os.unlink(item["path"])
        except OSError as e:
            raise OSError(f"deleted {len(deleted)} backup(s), then failed on {item['path']}: {e}") from e
        deleted.append(item["path"])
    return len(deleted), deleted


def _main():
    parser = argparse.ArgumentParser(description="SQLite DB backup/restore/rotate utility")
    parser.add_argument("--db", required=True, help="Path to the SQLite DB file")
    parser.add_argument(
        "--action",
        required=True,
        choices=["backup", "list", "preview", "restore", "rotate"],
        help="Action to perform",
    )
    parser.add_argument("--descriptor", default="", help="Backup name suffix (for --action backup)")
    parser.add_argument("--backup-path", help="Path to the backup file (for --action restore)")
    parser.add_argument("--keep", type=int, default=10, help="Number of backups to keep (for --action preview/rotate)")
    parser.add_argument("--ops-root", default="", help="Ops root whose runs/ is checked for references (for --action preview/rotate)")
    args = parser.parse_args()

    if args.action == "backup":
        ok, backup_path, err = backup_db(args.db, descriptor=args.descriptor)
        result = {"ok": ok, "action": "backup", "backup_path": backup_path, "error": err}
        print(json.dumps(result, ensure_ascii=False))
        if not ok:
            raise SystemExit(1)

    elif args.action == "list":
        backups = list_backups(args.db)
        result = {"ok": True, "action": "list", "backups": backups, "count": len(backups)}
        print(json.dumps(result, ensure_ascii=False, indent=2))

    elif args.action == "restore":
        if not args.backup_path:
            parser.error("--backup-path is required for --action restore")
        ok, err = restore_db(args.db, args.backup_path)
        result = {"ok": ok, "action": "restore", "backup_path": args.backup_path, "error": err}
        print(json.dumps(result, ensure_ascii=False))
        if not ok:
            raise SystemExit(1)

    elif args.action == "preview":
        try:
            items = classify_backups(args.db, args.ops_root, args.keep)
        except (OSError, ValueError) as e:
            print(json.dumps({"ok": False, "action": "preview", "keep": args.keep, "error": str(e)}, ensure_ascii=False))
            raise SystemExit(1)
        result = {"ok": True, "action": "preview", "keep": args.keep, "count": len(items),
                  "summary": summarize_backups(items), "backups": items}
        print(json.dumps(result, ensure_ascii=False))

    elif args.action == "rotate":
        try:
            deleted_count, deleted_paths = rotate_backups(args.db, keep=args.keep, ops_root=args.ops_root)
            result = {"ok": True, "action": "rotate", "keep": args.keep, "deleted_count": deleted_count,
                      "deleted_paths": deleted_paths, "remaining": summarize_backups(
                          classify_backups(args.db, args.ops_root, args.keep))}
        except (OSError, ValueError) as e:
            result = {"ok": False, "action": "rotate", "keep": args.keep, "error": str(e)}
        print(json.dumps(result, ensure_ascii=False))
        if not result["ok"]:
            raise SystemExit(1)


if __name__ == "__main__":
    _main()
