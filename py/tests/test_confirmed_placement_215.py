"""#215: "this recording belongs here" can be accepted, and the real planner honours it."""
import hashlib
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
import yaml

from tests.test_reviewed_metadata_application import fixture
from tests.test_routing_inventory import Preview
from video_pipeline.application.reviewed_metadata import apply_reviewed_metadata, review_rows

HERE = r"B:\Library\Show\Show talk.mp4"
NOTE = "Related programme kept beside its series."
ROUTES = ('default_dest: "N:\\\\"\ndefault_layout: by_title\nroutes:\n'
          '  - genre: anime\n    dest_root: "D:\\\\Anime"\n    layout: by_title\n')


def accept(tmp_path, override, *, flow="relocate", path=HERE, air_date="2026-01-01", stored=None, extracted=None):
    """Run the real acceptance and return the stored (source, metadata, air_date)."""
    tmp_path.mkdir(exist_ok=True)
    store, db, cfg = fixture(tmp_path, flow=flow, count=1)
    source = store.run_dir(cfg.run_id) / "metadata/0.jsonl"
    row = {"path_id": "p0", "path": path, "program_title": "Show", "air_date": air_date, "needs_review": False, **(extracted or {})}
    source.write_text(json.dumps(row) + "\n")
    run = store.read_run(cfg.run_id)
    run.artifacts["extract_0"].sha256 = hashlib.sha256(source.read_bytes()).hexdigest()
    store.write_run(run)
    draft = Path(cfg.review_yaml_paths[0])
    body = yaml.safe_load(draft.read_text())
    body.update(hints=[], row_overrides={"p0": override})
    draft.write_text(yaml.safe_dump(body))
    with closing(sqlite3.connect(db)) as con:
        con.execute("UPDATE paths SET path=? WHERE path_id='p0'", (path,))
        if stored:
            con.execute("INSERT INTO path_metadata(path_id,source,data_json,updated_at,program_title,air_date,needs_review)"
                        " VALUES('p0','agent_accepted',?,'before','Show',?,0)", (json.dumps(stored), air_date))
        con.commit()
    apply_reviewed_metadata(store, cfg)
    with closing(sqlite3.connect(db)) as con:
        src, raw, air = con.execute("SELECT source,data_json,air_date FROM path_metadata").fetchone()
    return src, json.loads(raw), air


def plan(tmp_path, monkeypatch, capsys, accepted, *, at=HERE, needs_review=0):
    """Plan one file carrying the accepted metadata, with the real planner."""
    tmp_path.mkdir(exist_ok=True)
    source, data, air = accepted
    preview = Preview(tmp_path, monkeypatch)
    preview.routes_yaml = ROUTES
    preview.add(at)
    preview.con.execute("UPDATE path_metadata SET source=?,data_json=?,air_date=?,human_reviewed=0,needs_review=?",
                        (source, json.dumps(data), air, needs_review))
    summary, rows, _ = preview.run(monkeypatch, capsys)
    queued = summary["metadataQueuePlannedCount"]
    return rows[0], queued


@pytest.mark.parametrize("fields,air_date", [
    ({"genre": None}, "2026-01-01"),        # was missing_genre on every preview
    ({"genre": "アニメ"}, "2026-01-01"),     # was planned away to the anime route
    ({"genre": None}, None),                # needs no date, because it needs no destination
])
def test_confirmed_placement_is_already_correct_and_never_queued(tmp_path, monkeypatch, capsys, fields, air_date):
    accepted = accept(tmp_path / "a", {**fields, "placement_confirmed": True, "review_note": NOTE}, air_date=air_date)
    row, queued = plan(tmp_path / "p", monkeypatch, capsys, accepted)
    assert (row["status"], row["reason"], row["src"], row["dst"]) == ("skipped", "already_correct", HERE, HERE)
    assert (row["placement"], row["placement_note"], queued) == ("confirmed", NOTE, 0)


def test_without_confirmation_the_same_rows_are_held_or_moved(tmp_path, monkeypatch, capsys):
    held, queued = plan(tmp_path / "p1", monkeypatch, capsys,
                        accept(tmp_path / "a1", {"genre": None, "review_note": NOTE}))
    assert (held["reason"], queued) == ("missing_genre", 1)
    moved, _ = plan(tmp_path / "p2", monkeypatch, capsys,
                    accept(tmp_path / "a2", {"genre": "アニメ", "review_note": NOTE}))
    assert (moved["status"], moved["dst"]) == ("planned", r"D:\Anime\Show\Show talk.mp4")


def test_confirmation_covers_only_the_confirmed_path(tmp_path, monkeypatch, capsys):
    accepted = accept(tmp_path / "a", {"genre": None, "placement_confirmed": True, "review_note": NOTE})
    row, _ = plan(tmp_path / "p1", monkeypatch, capsys, accepted, at=r"B:\Library\Other\Show talk.mp4")
    assert row["reason"] == "missing_genre"
    row, _ = plan(tmp_path / "p2", monkeypatch, capsys, accepted, at=HERE.replace("Library", "LIBRARY"))
    assert row["reason"] == "already_correct"


def test_a_later_review_flag_reopens_a_confirmed_row(tmp_path, monkeypatch, capsys):
    accepted = accept(tmp_path / "a", {"genre": None, "placement_confirmed": True, "review_note": NOTE})
    row, queued = plan(tmp_path / "p", monkeypatch, capsys, accepted, needs_review=1)
    assert (row["reason"], queued) == ("needs_review", 1)


def test_confirmation_survives_unrelated_review_and_can_be_withdrawn(tmp_path):
    _, first, _ = accept(tmp_path / "a", {"genre": None, "placement_confirmed": True, "review_note": NOTE})
    assert "placement_confirmed" not in first
    _, kept, _ = accept(tmp_path / "b", {"subtitle": "Talk", "review_note": "Subtitle only."}, stored=first)
    assert kept["placement_confirmation"] == first["placement_confirmation"]
    _, gone, _ = accept(tmp_path / "c", {"placement_confirmed": False, "review_note": "Move it."}, stored=first)
    assert gone["placement_confirmation"] is None
    # An extraction taken before the withdrawal must not bring the decision back.
    snapshot = {"placement_confirmation": first["placement_confirmation"]}
    _, still_gone, _ = accept(tmp_path / "d", {"subtitle": "Talk", "review_note": "Subtitle only."},
                              stored=gone, extracted=snapshot)
    assert still_gone["placement_confirmation"] is None


def test_undated_confirmed_row_accepts_later_edits_until_withdrawn():
    needs_date = dict(acceptance="agent_accepted", needs_air_date=lambda _row: True)
    row = {"path_id": "p0", "path": HERE, "program_title": "Show", "air_date": None, "needs_review": False}
    first, = review_rows([row], [], {"p0": {"placement_confirmed": True, "review_note": NOTE}}, **needs_date)
    later, = review_rows([first], [], {"p0": {"subtitle": "Talk", "review_note": "Subtitle only."}}, **needs_date)
    assert later["subtitle"] == "Talk"
    with pytest.raises(ValueError, match="requires air_date"):
        review_rows([first], [], {"p0": {"placement_confirmed": False, "review_note": "Move it."}}, **needs_date)


def test_date_requirement_follows_the_database_decision(tmp_path):
    """destRoot routing needs a date; only the current decision may waive it."""
    _, first, _ = accept(tmp_path / "a", {"placement_confirmed": True, "review_note": NOTE}, air_date=None)
    edit = {"subtitle": "Talk", "review_note": "Subtitle only."}
    _, kept, _ = accept(tmp_path / "b", edit, air_date=None, stored=first)
    assert kept["placement_confirmation"] == first["placement_confirmation"]
    with pytest.raises(ValueError, match="air_date"):
        accept(tmp_path / "c", edit, air_date=None, stored={**first, "placement_confirmation": None},
               extracted={"placement_confirmation": first["placement_confirmation"]})


@pytest.mark.parametrize("override,flow,message", [
    ({"placement_confirmed": True}, "relocate", "review_note"),
    ({"placement_confirmed": "yes", "review_note": NOTE}, "relocate", "boolean"),
    ({"placement_confirmed": True, "review_note": NOTE}, "source_root", "relocate review"),
])
def test_invalid_confirmation_is_rejected(tmp_path, override, flow, message):
    with pytest.raises(ValueError, match=message):
        accept(tmp_path / "a", override, flow=flow)


def test_malformed_overrides_keep_their_own_error(tmp_path):
    store, _, cfg = fixture(tmp_path, count=1)
    draft = Path(cfg.review_yaml_paths[0])
    draft.write_text(yaml.safe_dump({**yaml.safe_load(draft.read_text()), "row_overrides": ["p0"]}))
    with pytest.raises(ValueError, match="path_id mapping"):
        apply_reviewed_metadata(store, cfg)
