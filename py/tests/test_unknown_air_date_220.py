"""#220: an unknown broadcast date must not stop other rows or force a guess."""
from contextlib import closing
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest
import yaml

from tests.test_reviewed_metadata_application import _digests, _partition_fixture, db_state, fixture
from export_program_yaml import build_placement_previews, build_review_diagnostics
from video_pipeline.application.reviewed_metadata import apply_reviewed_metadata, record_held_rows
from video_pipeline.workflows import SourceRootWorkflowService

ROUTES = r"""
default_dest: 'B:\VideoLibrary\by_program'
default_layout: by_program_year_month
movie_grouping_path: grouping.yaml
routes:
  - genre: drama
    dest_root: 'D:\Drama'
    layout: by_title
  - genre: anime
    dest_root: 'D:\Anime'
    layout: by_syllabary
  - genre: movie
    dest_root: 'D:\Movie'
    layout: by_syllabary
  - genre: variety
    dest_root: 'E:\Variety'
    layout: by_program_year_month
"""
GROUPING = {"broadcast_frames": [], "series_groups": [
    {"folder": "007", "title_prefix": ["007"], "root": "D:\\Movie", "work_layout": "by_work",
     "works": [{"title": "007 ドクター・ノオ", "match": ["ドクター・ノオ"]}]}]}


def undated(tmp_path, rows, *, flow="source_root", base=None):
    """Two single-row batches whose extraction has no date, with real routes."""
    store, db, cfg = base or fixture(tmp_path, flow=flow)
    routes = tmp_path / "drive_routes.yaml"
    routes.write_text(ROUTES, encoding="utf-8")
    (tmp_path / "grouping.yaml").write_text(yaml.safe_dump(GROUPING, allow_unicode=True), encoding="utf-8")
    run = store.read_run(cfg.run_id)
    run.config_snapshot["driveRoutes"] = str(routes)
    for i, fields in enumerate(rows):
        source = store.run_dir(cfg.run_id) / f"metadata/{i}.jsonl"
        row = json.loads(source.read_text())
        row.update(needs_review=False, needs_review_reason="", **fields)
        source.write_text(json.dumps(row) + "\n")
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        run.artifacts[f"extract_{i}"].sha256 = digest
        draft = Path(cfg.review_yaml_paths[i])
        body = yaml.safe_load(draft.read_text())
        body["hints"] = []
        if body.get("cohort"):
            body["cohort"]["source_jsonl_sha256"] = digest
        draft.write_text(yaml.safe_dump(body))
    store.write_run(run)
    return store, db, cfg


def accepted(db):
    with closing(sqlite3.connect(db)) as con:
        return con.execute("SELECT path_id,program_title,air_date FROM path_metadata ORDER BY path_id").fetchall()


@pytest.mark.parametrize("title,genre", [("ドラマA", "ドラマ"), ("アニメA", "アニメ"), ("007 ドクター・ノオ", "映画")],
                         ids=["by_title", "by_syllabary", "by_work"])
def test_dateless_layouts_accept_an_unknown_date(tmp_path, title, genre):
    store, db, cfg = undated(tmp_path, [{"program_title": title, "genre": genre, "air_date": None}] * 2)
    summary = apply_reviewed_metadata(store, cfg)
    assert summary["rows"] == 2 and "heldRows" not in summary
    assert accepted(db) == [("p0", title, None), ("p1", title, None)]


@pytest.mark.parametrize("flow", ["source_root", "relocate"])
def test_year_month_layout_holds_only_the_undated_row(tmp_path, flow):
    store, db, cfg = undated(tmp_path, [{"program_title": "番組A", "genre": "バラエティ"},
                                        {"program_title": "番組B", "genre": "バラエティ", "air_date": None}], flow=flow)
    summary = apply_reviewed_metadata(store, cfg)
    assert summary["rows"] == 1
    assert [(r["pathId"], r["reason"]) for r in summary["heldRows"]] == [("p1", "missing_air_date")]
    assert accepted(db) == [("p0", "番組A", "2026-10-10")]
    before = db_state(db)
    assert apply_reviewed_metadata(store, cfg) == summary
    assert db_state(db) == before
    for _ in range(2):
        record_held_rows(store, cfg.run_id, summary)
    codes = [d.code for d in store.read_run(cfg.run_id).diagnostics]
    assert codes == ["metadata_rows_held_without_air_date"]


def test_reviewer_can_replace_a_guessed_date_with_unknown(tmp_path):
    store, db, cfg = undated(tmp_path, [{"program_title": "ドラマA", "genre": "ドラマ"}] * 2)
    draft = Path(cfg.review_yaml_paths[0])
    body = yaml.safe_load(draft.read_text())
    body["row_overrides"] = {"p0": {"air_date": None, "review_note": "Only the file time suggested a date."}}
    draft.write_text(yaml.safe_dump(body))
    assert apply_reviewed_metadata(store, cfg)["rows"] == 2
    assert accepted(db) == [("p0", "ドラマA", None), ("p1", "ドラマA", "2026-10-10")]


def test_all_undated_rows_leave_the_gate_open_and_name_the_rows(tmp_path):
    store, db, cfg = undated(tmp_path, [{"program_title": "番組A", "genre": "バラエティ", "air_date": None}] * 2)
    before = db_state(db)
    with pytest.raises(ValueError, match="path_id=p0,p1"):
        apply_reviewed_metadata(store, cfg)
    assert db_state(db) == before
    assert store.read_run(cfg.run_id).review_gates[cfg.gate_id].status == "open"


def test_explicitly_selected_undated_row_is_rejected_not_dropped(tmp_path):
    store, db, cfg = undated(tmp_path, [{"program_title": "番組A", "genre": "バラエティ", "air_date": None},
                                        {"program_title": "番組B", "genre": "バラエティ"}],
                             base=_partition_fixture(tmp_path))
    cfg = replace(cfg, run_revision=store.read_run(cfg.run_id).revision, review_digests=_digests(cfg))
    with pytest.raises(ValueError, match="requires air_date for this destination: path_id=p0"):
        apply_reviewed_metadata(store, cfg)
    assert accepted(db) == []


def test_source_root_resume_plans_the_accepted_rows_and_reports_the_held_one(tmp_path, monkeypatch):
    store, db, cfg = undated(tmp_path, [{"program_title": "番組A", "genre": "バラエティ"},
                                        {"program_title": "番組B", "genre": "バラエティ", "air_date": None}])
    service = SourceRootWorkflowService()
    planned = []
    monkeypatch.setattr(service, "_plan_after_metadata_accepted", lambda store, run_id: planned.append(run_id))
    service.resume(cfg, action="apply_reviewed_metadata")
    run = store.read_run(cfg.run_id)
    assert planned == [cfg.run_id] and run.phase == "metadata_accepted"
    assert run.diagnostics[-1].details["heldRows"][0]["pathId"] == "p1"


def test_review_screen_requires_a_date_only_where_the_destination_uses_it(tmp_path):
    routes = tmp_path / "drive_routes.yaml"
    routes.write_text(ROUTES.replace("movie_grouping_path: grouping.yaml\n", ""), encoding="utf-8")
    rows = [{"path_id": pid, "path": rf"B:\Unwatched\{pid}.ts", "program_title": pid, "genre": genre,
             "air_date": None, "needs_review": False} for pid, genre in [("free", "ドラマ"), ("dated", "バラエティ")]]
    result = build_review_diagnostics(rows, build_placement_previews(rows, drive_routes=str(routes)))
    assert [c["severity"] for c in result["candidates"]] == ["review", "required"]
    assert result["summary"]["requiredFieldMissingRows"] == 1
    assert result["summary"]["reasonCounts"] == {"missing_air_date": 2}
