"""Files moved outside the plugin keep their identity and accepted metadata (#216)."""
import json
import os
import shutil
from datetime import datetime, timezone

import pytest

import relocate_existing_files as relocate
from mediaops_schema import connect_db, create_schema_if_needed
from tests.test_routing_inventory import Preview
from video_pipeline.db import external_moves
from video_pipeline.db.file_identity import ensure_identity_schema, ensure_location, observe_file
from video_pipeline.platform.pathscan_common import ScannedFile

OLD = r"B:\Library\Show one.mp4"
NEW = r"N:\Show\Show one.mp4"


class Library(Preview):
    """Real files under a directory per drive, so moves and absence are physical."""

    def __init__(self, tmp_path, monkeypatch):
        super().__init__(tmp_path, monkeypatch)
        self.con.execute("DROP TABLE recording_holds")
        ensure_identity_schema(self.con)
        self.con.execute("INSERT INTO runs(run_id,kind,started_at) VALUES('seed','inventory','now')")
        for drive in "BN":
            (tmp_path / drive).mkdir()
            (tmp_path / drive / "keep.txt").write_text("mounted")
        monkeypatch.setattr(relocate, "location_state",
                            lambda path: external_moves.location_state(path, self.localize))

    def localize(self, path):
        return str(self.root / path[0] / path[3:].replace("\\", "/"))

    def write(self, win, data=b"recording", mtime=1_700_000_000.25):
        file = self.root / win[0] / win[3:].replace("\\", "/")
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(data)
        os.utime(file, (mtime, mtime))
        return file

    def signature(self, win):
        stat = os.stat(self.localize(win))
        return stat.st_size, datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()

    def register(self, win, *, state=True, title="Show"):
        size, mtime = self.signature(win)
        pid = ensure_location(self.con, win)
        fid = observe_file(self.con, pid, size, mtime, "seed") if state else None
        self.con.execute("INSERT INTO observations VALUES('seed',?,?,?,'file',NULL)", (pid, size, mtime))
        self.con.execute("INSERT INTO path_metadata(path_id,source,data_json,updated_at,program_title,air_date,"
                         "needs_review,human_reviewed) VALUES(?,'human_reviewed',?,'now',?,'2026-01-01',0,1)",
                         (pid, json.dumps({"program_title": title, "human_reviewed": True}), title))
        return pid, fid

    def move(self, src, dst):
        target = self.root / dst[0] / dst[3:].replace("\\", "/")
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(self.localize(src), target)

    def scan(self):
        self.files[:] = []
        for file in sorted(self.root.glob("[BN]/**/*.mp4")):
            rel = file.relative_to(self.root)
            win = rel.parts[0] + ":\\" + "\\".join(rel.parts[1:])
            size, mtime = self.signature(win)
            self.files.append(ScannedFile(str(file), win, win[0], None, file.name, ".mp4", size, mtime, False, None))

    def go(self, monkeypatch, capsys, *extra, readonly=False):
        self.scan()
        result = self.run(monkeypatch, capsys, *extra, readonly=readonly)
        self.con = connect_db(str(self.db))
        return result

    def sync(self, monkeypatch, capsys):
        return self.go(monkeypatch, capsys, "--register-unregistered-only")[0]

    def one(self, sql, *args):
        return self.con.execute(sql, args).fetchone()


@pytest.fixture
def lib(tmp_path, monkeypatch):
    library = Library(tmp_path, monkeypatch)
    library.write(OLD)
    return library


def path_id(lib, win):
    return lib.one("SELECT path_id FROM paths WHERE path=?", win)[0]


def test_external_move_keeps_file_id_and_acceptance(lib, monkeypatch, capsys):
    old, fid = lib.register(OLD)
    lib.move(OLD, NEW)
    summary = lib.sync(monkeypatch, capsys)
    new = path_id(lib, NEW)
    assert summary["externalMovesLinked"] == 1 and summary["autoRegisteredPaths"] == 0
    assert summary["externalMoveReviewCount"] == summary["metadataQueuePlannedCount"] == 0
    assert lib.one("SELECT file_id FROM path_file_state WHERE path_id=?", new)[0] == fid
    assert lib.one("SELECT 1 FROM path_file_state WHERE path_id=?", old) is None
    assert [tuple(r) for r in lib.con.execute(
        "SELECT path_id,is_current FROM file_paths WHERE file_id=? ORDER BY is_current", (fid,))] == [(old, 0), (new, 1)]
    row = lib.one("SELECT program_title,human_reviewed,needs_review,data_json FROM path_metadata WHERE path_id=?", new)
    assert tuple(row)[:3] == ("Show", 1, 0) and json.loads(row[3])["path"] == NEW
    assert tuple(lib.one("SELECT src_path_id,dst_path_id,file_id FROM move_receipts")) == (old, new, fid)
    assert json.loads(lib.one("SELECT detail_json FROM events WHERE kind='move'")[0])["external"] is True
    # The real planner now sees an accepted recording in its right place, and a second pass is a no-op.
    again, rows, _ = lib.go(monkeypatch, capsys, readonly=True)
    assert (again["unregisteredSkipped"], again["metadataMissingSkipped"], again["alreadyCorrect"]) == (0, 0, 1)
    assert rows[0]["path_id"] == new


def test_moved_file_is_plannable_from_its_new_location(lib, monkeypatch, capsys):
    _, fid = lib.register(OLD)
    lib.move(OLD, r"B:\Library\sub\Show one.mp4")
    lib.sync(monkeypatch, capsys)
    summary, rows, _ = lib.go(monkeypatch, capsys, readonly=True)
    assert summary["plannedMoves"] == 1
    assert (rows[0]["file_id"], rows[0]["dst"]) == (fid, NEW)


def test_legacy_file_paths_row_keeps_its_file_id_and_acceptance(lib, monkeypatch, capsys):
    old, _ = lib.register(OLD, state=False)
    lib.con.execute("INSERT INTO files(file_id,size_bytes,created_at,updated_at) VALUES('legacy',9,'now','now')")
    lib.con.execute("INSERT INTO file_paths VALUES('legacy',?,1,'seed','seed')", (old,))
    lib.move(OLD, NEW)
    assert lib.sync(monkeypatch, capsys)["externalMovesLinked"] == 1
    assert lib.one("SELECT file_id FROM path_file_state WHERE path_id=?", path_id(lib, NEW))[0] == "legacy"
    assert lib.one("SELECT needs_review FROM path_metadata WHERE path_id=?", path_id(lib, NEW))[0] == 0


def test_next_observation_keeps_the_linked_identity(lib, monkeypatch, capsys):
    _, fid = lib.register(OLD)
    lib.move(OLD, NEW)
    os.utime(lib.localize(NEW), (1_700_000_000.252, 1_700_000_000.252))  # Rounded by the other volume.
    assert lib.sync(monkeypatch, capsys)["externalMovesLinked"] == 1
    new = path_id(lib, NEW)
    assert observe_file(lib.con, new, *lib.signature(NEW), "seed") == fid
    assert lib.one("SELECT needs_review FROM path_metadata WHERE path_id=?", new)[0] == 0


def test_hold_follows_the_recording(lib, monkeypatch, capsys):
    old, _ = lib.register(OLD)
    lib.con.execute("INSERT INTO recording_holds VALUES(?,'manual_hold','{}','now',NULL)", (old,))
    lib.move(OLD, NEW)
    lib.sync(monkeypatch, capsys)
    assert lib.one("SELECT reason FROM recording_holds WHERE path_id=? AND resolved_at IS NULL", path_id(lib, NEW))[0] == "manual_hold"


def assert_not_merged(lib, summary, old, fid, reason, count=1):
    assert summary["externalMovesLinked"] == 0
    assert [r["reason"] for r in summary["externalMoveReviews"]] == [reason] * count
    assert lib.one("SELECT file_id FROM path_file_state WHERE path_id=?", old)[0] == fid
    assert lib.one("SELECT COUNT(*) FROM move_receipts")[0] == 0
    # An unmerged file enters the ordinary metadata review queue.
    assert summary["metadataQueuePlannedCount"] >= count


def test_two_vanished_recordings_with_the_same_signature_go_to_review(lib, monkeypatch, capsys):
    old, fid = lib.register(OLD)
    other = r"B:\Other\Show one.mp4"
    lib.write(other)
    lib.register(other)
    lib.move(OLD, NEW)
    os.unlink(lib.localize(other))
    assert_not_merged(lib, lib.sync(monkeypatch, capsys), old, fid, "multiple_registered_matches")


def test_two_files_claiming_one_recording_go_to_review(lib, monkeypatch, capsys):
    old, fid = lib.register(OLD)
    lib.move(OLD, NEW)
    lib.write(r"N:\Copy\Show one.mp4")
    assert_not_merged(lib, lib.sync(monkeypatch, capsys), old, fid, "multiple_files_match", 2)


@pytest.mark.parametrize("change", ["mtime", "name"])
def test_same_size_with_one_difference_goes_to_review(lib, monkeypatch, capsys, change):
    old, fid = lib.register(OLD)
    target = NEW if change == "mtime" else r"N:\Show\Show renamed.mp4"
    lib.move(OLD, target)
    if change == "mtime":
        os.utime(lib.localize(target), (1_700_000_900, 1_700_000_900))
    assert_not_merged(lib, lib.sync(monkeypatch, capsys), old, fid, "name_or_mtime_differs")


def test_unreachable_drive_is_not_a_move(lib, monkeypatch, capsys):
    old, fid = lib.register(OLD)
    lib.move(OLD, NEW)
    shutil.rmtree(lib.root / "B")
    (lib.root / "B").mkdir()  # An unmounted drive leaves an empty mount point.
    assert_not_merged(lib, lib.sync(monkeypatch, capsys), old, fid, "previous_location_unverified")


def test_copy_is_registered_as_a_new_file(lib, monkeypatch, capsys):
    old, fid = lib.register(OLD)
    lib.write(NEW)
    summary = lib.sync(monkeypatch, capsys)
    assert summary["externalMovesLinked"] == summary["externalMoveReviewCount"] == 0
    assert summary["autoRegisteredPaths"] == 1
    assert lib.one("SELECT file_id FROM path_file_state WHERE path_id=?", old)[0] == fid


def test_location_vacated_by_a_plugin_move_is_not_a_candidate(lib, monkeypatch, capsys):
    from video_pipeline.db.file_identity import record_move
    old, fid = lib.register(OLD)
    elsewhere = r"B:\Library\kept\Show one.mp4"
    lib.move(OLD, elsewhere)
    record_move(lib.con, {"src": OLD, "dst": elsewhere, "ok": True}, "plugin", "seed")
    lib.move(elsewhere, NEW)
    summary = lib.sync(monkeypatch, capsys)
    assert summary["externalMovesLinked"] == 1
    assert summary["externalMoves"][0]["previousPath"] == elsewhere
    assert lib.one("SELECT file_id FROM path_file_state WHERE path_id=?", path_id(lib, NEW))[0] == fid


def test_location_vacated_before_receipts_existed_is_not_a_candidate(lib, monkeypatch, capsys):
    _, fid = lib.register(OLD)
    ancient = r"B:\Ancient\Show one.mp4"
    lib.write(ancient)
    pid, _ = lib.register(ancient, state=False)
    os.unlink(lib.localize(ancient))
    lib.con.execute("INSERT INTO events(run_id,ts,kind,src_path_id,ok) VALUES('seed','now','move',?,1)", (pid,))
    lib.move(OLD, NEW)
    assert lib.sync(monkeypatch, capsys)["externalMovesLinked"] == 1
    assert lib.one("SELECT file_id FROM path_file_state WHERE path_id=?", path_id(lib, NEW))[0] == fid


def test_unverifiable_names_and_errors_are_unknown(tmp_path):
    (tmp_path / "x").write_text("mounted")
    root = lambda path: str(tmp_path / path[3:])
    assert external_moves.location_state("B:\\gone.mp4", root) == "missing"
    assert external_moves.location_state("B:\\x", root) == "present"
    assert external_moves.location_state("B:\\dir.\\gone.mp4", root) == "unknown"
    assert external_moves.location_state("B:\\" + "n" * 300, root) == "unknown"
