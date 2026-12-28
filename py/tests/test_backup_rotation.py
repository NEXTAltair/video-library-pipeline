"""DBバックアップの保持方針 (#223)。"""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from backup_mediaops_db import RetentionError, classify_backups, rotate_backups

SCRIPT = Path(__file__).resolve().parents[1] / "backup_mediaops_db.py"


@pytest.fixture
def ops(tmp_path):
    (tmp_path / "db").mkdir()
    (tmp_path / "runs").mkdir()
    (tmp_path / "db" / "mediaops.sqlite").write_bytes(b"db")
    return tmp_path


def backup(ops, n, descriptor="pre_relocate_apply", suffix=None):
    """nが大きいほど新しい。"""
    tail = f"_{n:032x}" if suffix is None else suffix
    path = ops / "db" / f"mediaops.sqlite.bak_20261201_{n:06d}_{descriptor}{tail}"
    path.write_bytes(b"x" * 10)
    os.utime(path, (1_000_000 + n, 1_000_000 + n))
    return path


def run(ops, run_id, phase, *paths):
    d = ops / "runs" / run_id
    d.mkdir()
    artifacts = {f"a{i}": {"path": str(p)} for i, p in enumerate(paths)}
    (d / "run.json").write_text(json.dumps({"phase": phase, "artifacts": artifacts}), encoding="utf-8")


def db(ops):
    return str(ops / "db" / "mediaops.sqlite")


def test_rotation_keeps_recent_and_live_references_only(ops):
    files = [backup(ops, n) for n in range(6)]
    run(ops, "run_done", "complete", *files)
    run(ops, "run_failed", "failed", files[0])
    run(ops, "run_open", "review_required", files[1])
    count, deleted = rotate_backups(db(ops), keep=2, ops_root=str(ops))
    assert count == 2
    assert set(deleted) == {str(files[2]), str(files[3])}
    assert [f.exists() for f in files] == [True, True, False, False, True, True]
    assert rotate_backups(db(ops), keep=2, ops_root=str(ops)) == (0, [])


def test_windows_style_reference_protects(ops):
    old = backup(ops, 1, "pre_apply_reviewed_metadata")
    run(ops, "run_open", "plan_ready", "B:\\_AI_WORK\\db\\" + old.name)
    assert rotate_backups(db(ops), keep=0, ops_root=str(ops)) == (0, [])


def test_manual_and_unknown_names_are_never_removed(ops):
    manual = backup(ops, 1, "pre_manual_fix")
    no_id = backup(ops, 2, "pre_relocate_apply", suffix="")
    failed = backup(ops, 3, suffix=f"_{3:032x}.failed_abc")
    auto = backup(ops, 4)
    assert rotate_backups(db(ops), keep=0, ops_root=str(ops)) == (1, [str(auto)])
    assert manual.exists() and no_id.exists() and failed.exists()
    assert (ops / "db" / "mediaops.sqlite").exists()


@pytest.mark.parametrize("body", [None, "{broken", "[]", "{}"])
def test_unreadable_run_stops_all_deletion(ops, body):
    old = backup(ops, 1)
    d = ops / "runs" / "run_bad"
    d.mkdir()
    if body is not None:
        (d / "run.json").write_text(body, encoding="utf-8")
    with pytest.raises(RetentionError):
        rotate_backups(db(ops), keep=0, ops_root=str(ops))
    assert old.exists()


def test_missing_ops_root_or_runs_stops(ops, tmp_path):
    old = backup(ops, 1)
    for root in ("", str(tmp_path / "nowhere")):
        with pytest.raises(RetentionError):
            rotate_backups(db(ops), keep=0, ops_root=root)
    with pytest.raises(ValueError):
        rotate_backups(db(ops), keep=-1, ops_root=str(ops))
    assert old.exists()


def test_cli_preview_is_read_only_and_rotate_reports_failure(ops):
    files = [backup(ops, n) for n in range(3)]

    def cli(*args):
        r = subprocess.run([sys.executable, str(SCRIPT), "--db", db(ops), "--keep", "1", *args],
                           capture_output=True, text=True, cwd=SCRIPT.parent)
        return r.returncode, json.loads(r.stdout)

    code, out = cli("--action", "preview", "--ops-root", str(ops))
    assert code == 0 and out["summary"]["removable"] == {"count": 2, "size_bytes": 20}
    assert all(f.exists() for f in files)
    code, out = cli("--action", "rotate")
    assert code == 1 and out["ok"] is False and out["error"]
    assert all(f.exists() for f in files)
    code, out = cli("--action", "rotate", "--ops-root", str(ops))
    assert code == 0 and out["deleted_count"] == 2 and out["remaining"]["recent"]["count"] == 1
    assert classify_backups(db(ops), str(ops), 1)[0]["class"] == "recent"


@pytest.mark.parametrize("marker", ["db_committed.json", "interruption_settled.json"])
def test_direct_apply_without_manifest_needs_a_completion_record(ops, marker):
    old = backup(ops, 1)
    apply_dir = ops / "runs" / "direct_apply" / "apply"
    apply_dir.mkdir(parents=True)
    (apply_dir / "apply_intent.json").write_text("{}", encoding="utf-8")
    with pytest.raises(RetentionError):
        rotate_backups(db(ops), keep=0, ops_root=str(ops))
    assert old.exists()
    (apply_dir / marker).write_text("{}", encoding="utf-8")
    assert rotate_backups(db(ops), keep=0, ops_root=str(ops)) == (1, [str(old)])


@pytest.mark.parametrize("db_name", ["media ops.sqlite", "録画 台帳.sqlite"])
def test_reference_protects_backup_when_db_name_has_spaces_or_non_ascii(ops, db_name):
    live = ops / "db" / db_name
    live.write_bytes(b"db")
    name = f"{db_name}.bak_20261201_000001_pre_relocate_apply_{1:032x}"
    held = ops / "db" / name
    held.write_bytes(b"x")
    d = ops / "runs" / "run_failed"
    d.mkdir()
    # json.dumpsの既定は非ASCIIを\\uXXXXにする。
    (d / "run.json").write_text(json.dumps({"phase": "failed", "artifacts": {"b": {"path": "B:\\db\\" + name}}}), encoding="utf-8")
    assert rotate_backups(str(live), keep=0, ops_root=str(ops)) == (0, [])
    assert held.exists()
