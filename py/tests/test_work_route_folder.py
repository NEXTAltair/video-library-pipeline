"""work_routes の作品に、題名と違う既存フォルダを指定できる。"""
import copy

import pytest

from video_pipeline.domain.path_placement_rules import build_drive_routes, build_routed_dest_path

ROOT = r"N:\シリーズ_仮面ライダー"
CONFIG = {
    "default_dest": r"B:\VideoLibrary",
    "routes": [{"genre": "tokusatsu", "dest_root": "N:\\", "layout": "by_title"}],
    "work_routes": [{"dest_root": ROOT, "works": ["仮面ライダーガヴ", {"title": "仮面ライダーBLACK", "folder": "#09_Black"}]}],
}


def metadata(title):
    return {"program_title": title, "genre": "特撮", "air_date": "2026-01-01", "needs_review": False}


@pytest.mark.parametrize("src", [r"B:\未視聴\a.mp4", ROOT + r"\a.mp4", ROOT + r"\#09_Black\a.mp4"])
def test_declared_folder_is_used_without_changing_title(src):
    md = metadata("仮面ライダーＢＬＡＣＫ")
    before = copy.deepcopy(md)
    assert build_routed_dest_path(build_drive_routes(CONFIG, None), src, md) == (ROOT + r"\#09_Black\a.mp4", "tokusatsu", None)
    assert md == before


def test_plain_title_still_names_its_folder():
    dst, _, error = build_routed_dest_path(build_drive_routes(CONFIG, None), r"B:\未視聴\a.mp4", metadata("仮面ライダーガヴ"))
    assert (dst, error) == (ROOT + r"\仮面ライダーガヴ\a.mp4", None)


@pytest.mark.parametrize("work", [
    {"title": "作品", "folder": r"a\b"}, {"title": "作品", "folder": ".."}, {"title": "作品", "folder": ""},
    {"title": "作品", "folder": "末尾. "}, {"title": "作品", "folder": 9}, {"folder": "a"}, {"title": "作品", "foldr": "a"},
])
def test_unsafe_or_unknown_entries_are_rejected(work):
    config = {**CONFIG, "work_routes": [{"dest_root": ROOT, "works": [work]}]}
    with pytest.raises(ValueError):
        build_drive_routes(config, None)


def test_duplicate_title_is_rejected_across_forms():
    config = {**CONFIG, "work_routes": [{"dest_root": ROOT, "works": ["作品", {"title": "作品", "folder": "別"}]}]}
    with pytest.raises(ValueError, match="duplicate"):
        build_drive_routes(config, None)
