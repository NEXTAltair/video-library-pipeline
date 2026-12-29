import json

import pytest
import yaml

from export_program_yaml import default_output_path_for_source, generate_review_yaml


def write_jsonl(path, rows):
    path.write_text("\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n", encoding="utf-8")


def test_default_output_path_uses_program_aliases_prefix_for_extract_outputs(tmp_path) -> None:
    source = tmp_path / "llm_filename_extract_output_0001_0013.jsonl"
    assert default_output_path_for_source(str(source)) == str(tmp_path / "program_aliases_review_0001_0013.yaml")


def test_generate_review_yaml_creates_yaml_and_review_summary(tmp_path) -> None:
    source = tmp_path / "llm_filename_extract_output_0001_0013.jsonl"
    write_jsonl(source, [
        {
            "path_id": "p1",
            "path": r"B:\VideoLibrary\番組A\2026\04\ep1.ts",
            "program_title": "番組A",
            "air_date": "2026-04-07",
            "subtitle": "第1話",
            "needs_review": True,
            "needs_review_reason": "suspicious_program_title",
            "evidence": {"raw": "番組A 2026_04_07.ts"},
        },
        {
            "path_id": "p2",
            "path": r"B:\VideoLibrary\番組B\2026\04\ep2.ts",
            "program_title": "UNKNOWN",
            "air_date": "2026-04-08",
            "subtitle": None,
            "needs_review": True,
            "needs_review_reason": "unknown_program_title",
            "evidence": {"raw": "UNKNOWN.ts"},
        },
    ])

    result = generate_review_yaml(str(source), only_if_reviewable=True)

    assert result["ok"] is True
    assert result["outputPath"] == str(tmp_path / "program_aliases_review_0001_0013.yaml")
    assert result["reviewSummary"]["rowsNeedingReview"] == 2
    assert result["reviewSummary"]["needsReviewFlagRows"] == 2
    yaml_text = (tmp_path / "program_aliases_review_0001_0013.yaml").read_text(encoding="utf-8")
    assert "source_jsonl:" in yaml_text
    assert '"番組A"' in yaml_text
    assert [hint["canonical_title"] for hint in yaml.safe_load(yaml_text)["hints"]] == ["番組A"]


def test_generate_review_yaml_skips_output_when_no_reviewable_rows(tmp_path) -> None:
    source = tmp_path / "llm_filename_extract_output_0002_0001.jsonl"
    write_jsonl(source, [
        {
            "path_id": "p1",
            "path": r"B:\VideoLibrary\番組A\2026\04\ep1.ts",
            "program_title": "番組A",
            "air_date": "2026-04-07",
            "subtitle": "第1話",
            "genre": "ドラマ",
            "needs_review": False,
            "needs_review_reason": "",
            "evidence": {"raw": "番組A 2026_04_07.ts"},
        },
    ])

    result = generate_review_yaml(str(source), only_if_reviewable=True)

    assert result["ok"] is True
    assert result["outputPath"] is None
    assert result["skippedReason"] == "no_reviewable_rows"



ROUTES = r"""
default_dest: 'B:\VideoLibrary\by_program'
default_layout: by_program_year_month
routes:
  - genre: drama
    dest_root: 'D:\Drama'
    layout: by_title
    epg_genre_match: ['ドラマ - *']
  - genre: documentary
    dest_root: 'E:\Documentary'
    layout: by_title
"""


def genre_row(path_id, title, genre, **extra):
    return {"path_id": path_id, "path": rf"B:\Unwatched\{title}.ts", "program_title": title, "air_date": "2026-11-20",
            "needs_review": False, "needs_review_reason": "", "genre": genre, **extra}


@pytest.fixture
def genre_export(tmp_path):
    routes = tmp_path / "drive_routes.yaml"
    routes.write_text(ROUTES, encoding="utf-8")
    source = tmp_path / "extract.jsonl"
    rows = [
        genre_row("p-null", "番組A", None),
        genre_row("p-epg", "番組B", None, epg_genres=[{"category": "ドラマ", "subcategory": "国内ドラマ"}]),
        genre_row("p-ok", "番組C", "ドキュメンタリー・情報"),
    ]
    write_jsonl(source, rows)
    result = generate_review_yaml(str(source), only_if_reviewable=True, drive_routes=str(routes))
    return rows, result, (tmp_path / "extract_review.yaml").read_text(encoding="utf-8")


def test_missing_genre_is_reviewable_without_counting_as_a_required_field(genre_export) -> None:
    _, result, _ = genre_export
    assert result["reviewSummary"]["rowsNeedingReview"] == 2
    assert result["reviewSummary"]["reasonCounts"] == {"missing_genre": 2}
    assert result["reviewSummary"]["requiredFieldMissingRows"] == 0
    first, second = result["reviewCandidates"]
    assert first["current"]["genre"] is None and first["columns"] == ["genre"] and first["severity"] == "review"
    assert first["placement"]["destination"] == r"B:\VideoLibrary\by_program\番組A\2026\11\番組A.ts"
    assert first["placement"]["basis"] == "no_match:default_dest"
    assert second["evidence"]["epg_genre"] == "ドラマ - 国内ドラマ"
    assert second["placement"]["destination"] == r"D:\Drama\番組B\番組B.ts"
    assert second["placement"]["basis"] == "epg_genre:ドラマ - *"


def test_yaml_previews_every_row_and_stays_undecided_until_filled_in(genre_export) -> None:
    from video_pipeline.application.reviewed_metadata import review_rows

    rows, _, text = genre_export
    body = yaml.safe_load(text)
    assert "row_overrides" not in body
    previews = {row["path_id"]: row for row in body["row_previews"]}
    assert set(previews) == {"p-null", "p-epg", "p-ok"}
    assert previews["p-ok"]["genre"] == "ドキュメンタリー・情報"
    assert previews["p-ok"]["genre_route"] == "documentary"
    assert previews["p-ok"]["destination"] == r"E:\Documentary\番組C\番組C.ts"

    head, block = text.split("# row_overrides:\n")
    filled = head + "row_overrides:\n" + "".join(line[1:] for line in block.splitlines(keepends=True))
    with pytest.raises(ValueError, match="review_note"):
        review_rows(rows, body["hints"], yaml.safe_load(filled)["row_overrides"])
    filled = filled.replace('genre: ""', "genre: ドラマ").replace('review_note: ""', "review_note: 公式サイトで確認")
    edited = review_rows(rows, body["hints"], yaml.safe_load(filled)["row_overrides"])
    assert [row["genre"] for row in edited] == ["ドラマ", "ドラマ", "ドキュメンタリー・情報"]


def test_unreadable_routes_are_reported_without_blocking_the_export(tmp_path) -> None:
    source = tmp_path / "extract.jsonl"
    write_jsonl(source, [genre_row("p1", "番組A", None)])
    result = generate_review_yaml(str(source), drive_routes=str(tmp_path / "missing.yaml"))
    assert result["ok"] is True
    assert result["reviewCandidates"][0]["placement"]["error"].startswith("drive_routes_unreadable")


def test_basis_names_movie_grouping_only_when_it_chose_the_destination(tmp_path) -> None:
    from export_program_yaml import build_placement_previews

    (tmp_path / "grouping.yaml").write_text(
        'default_dest_root: "L:\\\\Movies"\nframes: [金曜ロードショー]\nseries: []\n', encoding="utf-8")
    routes = tmp_path / "drive_routes.yaml"
    routes.write_text(ROUTES + "movie_grouping_path: grouping.yaml\n", encoding="utf-8")
    grouped, plain = build_placement_previews(
        [genre_row("p1", "It Follows", None, path=r"B:\Unwatched\金曜ロードショー「It Follows」_2026_08_28.mp4"),
         genre_row("p2", "番組A", None)], drive_routes=str(routes))
    assert grouped["destination"].startswith("L:\\Movies\\金曜ロードショー\\")
    assert grouped["basis"] == "movie_grouping"
    assert plain["basis"] == "no_match:default_dest"
