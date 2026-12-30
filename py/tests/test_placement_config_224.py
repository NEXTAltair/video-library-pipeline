"""#224: live placement rules get a private history, validation and one-step rollback."""
import json
from pathlib import Path

import pytest

import placement_config_cli as cli
from path_placement_rules import load_drive_routes
from video_pipeline.platform import placement_config
from video_pipeline.platform.placement_config import ConfigError, PlacementConfig

ROUTES = """default_dest: 'B:\\VideoLibrary'
routes:
- genre: anime
  dest_root: 'D:\\Anime'
  layout: by_title
movie_grouping_path: movie_grouping.yaml
"""
GROUPING = """version: 1
default_dest_root: 'L:\\'
frames: [金曜ロードショー]
series:
- folder: シリーズ_A
  dest_root: 'N:\\'
  works: [作品A]
"""


@pytest.fixture
def env(tmp_path):
    rules = tmp_path / "rules"
    rules.mkdir()
    live = rules / "drive_routes.yaml"
    live.write_text(ROUTES, encoding="utf-8")
    (rules / "movie_grouping.yaml").write_text(GROUPING, encoding="utf-8")
    return PlacementConfig(live, tmp_path / "history"), tmp_path


def edited(tmp_path, text, name="edited.yaml"):
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_apply_records_reason_diff_and_both_states(env):
    config, tmp = env
    result = config.apply("アニメを移す", edited(tmp, ROUTES.replace("D:\\Anime", "E:\\Anime")))
    assert load_drive_routes(config.live).routes[0].dest_root == "E:\\Anime"
    assert "-  dest_root: 'D:\\Anime'" in result["diff"] and "+  dest_root: 'E:\\Anime'" in result["diff"]
    before, after = config.history()["entries"]
    assert (before["kind"], after["kind"], after["reason"], after["parent"]) == ("unrecorded", "apply", "アニメを移す", before["id"])
    assert (config.dir / before["id"] / "drive_routes.yaml").read_text(encoding="utf-8") == ROUTES
    assert (config.dir / after["id"] / "change.diff").read_text(encoding="utf-8") == result["diff"]


def test_movie_grouping_and_routes_change_together_and_roll_back_together(env):
    config, tmp = env
    config.apply("両方", edited(tmp, ROUTES.replace("D:\\Anime", "E:\\Anime")),
                 edited(tmp, GROUPING.replace("作品A", "作品B"), "g.yaml"))
    config.rollback("戻す")
    assert config.live.read_text(encoding="utf-8") == ROUTES
    assert (config.live.parent / "movie_grouping.yaml").read_text(encoding="utf-8") == GROUPING


def test_repeated_rollback_keeps_going_back(env):
    config, tmp = env
    for drive in "EF":
        config.apply(drive, edited(tmp, ROUTES.replace("D:\\Anime", f"{drive}:\\Anime")))
    seen = []
    for _ in range(2):
        config.rollback("戻す")
        seen.append(load_drive_routes(config.live).routes[0].dest_root)
    assert seen == ["E:\\Anime", "D:\\Anime"]
    with pytest.raises(ConfigError, match="no earlier state"):
        config.rollback("戻す")
    config.apply("再度", edited(tmp, ROUTES.replace("D:\\Anime", "G:\\Anime")))
    config.rollback("戻す")
    assert config.live.read_text(encoding="utf-8") == ROUTES


def test_direct_edit_is_kept_even_when_broken_and_can_be_undone(env):
    config, _ = env
    config.snapshot("基準")
    config.live.write_text("routes: [", encoding="utf-8")
    assert config.history()["liveIsRecorded"] is False
    config.rollback("壊れた編集を戻す")
    assert config.live.read_text(encoding="utf-8") == ROUTES
    broken = config.history()["entries"][1]
    assert broken["validationError"]
    assert (config.dir / broken["id"] / "drive_routes.yaml").read_text(encoding="utf-8") == "routes: ["


@pytest.mark.parametrize("old,new,message", [
    ("layout: by_title", "layout: by_titel", "unknown layout"),
    ("  layout: by_title", "  layuot: by_title", "unknown keys"),
    ("'D:\\Anime'", "'Anime'", "absolute Windows path"),
    ("- genre: anime", "- gerne: anime", "needs a genre"),
    ("  layout: by_title", "  layout: by_title\n  layout: flat", "duplicate key"),
    ("routes:", "routes: [", "drive_routes.yaml"),
    ("movie_grouping.yaml", "missing.yaml", "missing"),
])
def test_broken_routes_are_refused_before_anything_is_written(env, old, new, message):
    config, tmp = env
    with pytest.raises(ConfigError, match=message):
        config.apply("壊れた変更", edited(tmp, ROUTES.replace(old, new)))
    assert config.live.read_text(encoding="utf-8") == ROUTES
    assert config.entries() == []


def test_broken_grouping_is_refused(env):
    config, tmp = env
    with pytest.raises(ConfigError, match="work"):
        config.apply("壊れた変更", grouping=edited(tmp, GROUPING.replace("works: [作品A]", "works: []")))
    assert (config.live.parent / "movie_grouping.yaml").read_text(encoding="utf-8") == GROUPING


def test_failed_readback_restores_both_files(env, monkeypatch):
    config, tmp = env
    real = placement_config._write_atomic

    def corrupt(path, raw):
        real(path, raw + b"# damaged\n" if path == config.live and b"E:\\Anime" in raw else raw)

    monkeypatch.setattr(placement_config, "_write_atomic", corrupt)
    with pytest.raises(ConfigError, match="readback"):
        config.apply("変更", edited(tmp, ROUTES.replace("D:\\Anime", "E:\\Anime")),
                     edited(tmp, GROUPING.replace("作品A", "作品B"), "g.yaml"))
    assert config.live.read_text(encoding="utf-8") == ROUTES
    assert (config.live.parent / "movie_grouping.yaml").read_text(encoding="utf-8") == GROUPING
    assert [e["kind"] for e in config.entries()] == ["unrecorded"]


@pytest.mark.parametrize("old,new", [
    ("  works: [作品A]", "  works: [作品A]\n  work_layuot: by_work"),
    ("works: [作品A]", "works: [{title: 作品A, alias: [別名]}]"),
    ("frames:", "frame: []\nframes:"),
])
def test_misspelled_grouping_keys_are_refused(env, old, new):
    config, tmp = env
    with pytest.raises(ConfigError, match="unknown keys"):
        config.apply("誤字", grouping=edited(tmp, GROUPING.replace(old, new)))


@pytest.mark.parametrize("aliases", ["", "別名", "[1]", "['']"])
def test_malformed_work_aliases_are_refused(env, aliases):
    config, tmp = env
    text = GROUPING.replace("works: [作品A]", f"works:\n  - title: 作品A\n    aliases: {aliases}")
    with pytest.raises(ConfigError, match="aliases"):
        config.apply("別名", grouping=edited(tmp, text))


@pytest.mark.parametrize("extra", [
    "work_routes:\n- works: [作品X]\n  dest_root: 'N:\\X'\n  layuot: by_title\n",
    "- genre: drama\n  dest_root: 'D:\\Drama'\n  layout_rules:\n  - layout: flat\n    programs: [番組]\n    program: [番組]\n",
])
def test_misspelled_nested_route_keys_are_refused(env, extra):
    config, tmp = env
    text = ROUTES.replace("movie_grouping_path", extra + "movie_grouping_path")
    with pytest.raises(ConfigError, match="unknown keys"):
        config.apply("誤字", edited(tmp, text))


@pytest.mark.parametrize("action", ["apply", "rollback"])
def test_failed_history_write_restores_live_files(env, monkeypatch, action):
    config, tmp = env
    config.apply("変更", edited(tmp, ROUTES.replace("D:\\Anime", "E:\\Anime")),
                 edited(tmp, GROUPING.replace("作品A", "作品B"), "g.yaml"))
    before = placement_config._read_state(config.live)
    count = len(config.entries())
    real = placement_config._write_atomic

    def full(path, raw):
        if path.name == "entry.json":
            raise OSError("no space left")
        real(path, raw)

    monkeypatch.setattr(placement_config, "_write_atomic", full)
    with pytest.raises(OSError, match="no space"):
        if action == "apply":
            config.apply("次", edited(tmp, ROUTES.replace("D:\\Anime", "F:\\Anime")), edited(tmp, GROUPING, "g.yaml"))
        else:
            config.rollback("戻す")
    assert placement_config._read_state(config.live) == before
    monkeypatch.undo()
    assert len(config.entries()) == count
    config.rollback("戻す")
    assert config.live.read_text(encoding="utf-8") == ROUTES


@pytest.mark.parametrize("stuck", ["drive_routes.yaml", "movie_grouping.yaml"])
def test_one_unwritable_file_does_not_block_restoring_the_other(env, monkeypatch, stuck):
    config, tmp = env
    config.snapshot("基準")
    real = placement_config._write_atomic

    def deny(path, raw):
        if path.parent == config.live.parent and path.name == stuck:
            raise PermissionError("read-only")
        real(path, raw)

    monkeypatch.setattr(placement_config, "_write_atomic", deny)
    with pytest.raises(PermissionError, match="read-only"):
        config.apply("両方", edited(tmp, ROUTES.replace("D:\\Anime", "E:\\Anime")),
                     edited(tmp, GROUPING.replace("作品A", "作品B"), "g.yaml"))
    assert config.live.read_text(encoding="utf-8") == ROUTES
    assert (config.live.parent / "movie_grouping.yaml").read_text(encoding="utf-8") == GROUPING


def test_restore_failure_names_the_file(env, monkeypatch):
    config, tmp = env
    config.snapshot("基準")
    real = placement_config._write_atomic

    def once(path, raw):
        if path == config.live and raw == ROUTES.encode("utf-8"):
            raise PermissionError("read-only")
        real(path, raw + b"# damaged\n" if path == config.live else raw)

    monkeypatch.setattr(placement_config, "_write_atomic", once)
    with pytest.raises(RuntimeError, match="could not restore .*drive_routes.yaml"):
        config.apply("両方", edited(tmp, ROUTES.replace("D:\\Anime", "E:\\Anime")),
                     edited(tmp, GROUPING.replace("作品A", "作品B"), "g.yaml"))
    assert (config.live.parent / "movie_grouping.yaml").read_text(encoding="utf-8") == GROUPING


def test_tampered_history_is_not_restored(env):
    config, tmp = env
    config.apply("変更", edited(tmp, ROUTES.replace("D:\\Anime", "E:\\Anime")))
    first = config.dir / config.entries()[0]["id"] / "drive_routes.yaml"
    first.write_text(ROUTES.replace("D:", "Z:"), encoding="utf-8")
    with pytest.raises(ConfigError, match="recorded hash"):
        config.rollback("戻す")
    assert load_drive_routes(config.live).routes[0].dest_root == "E:\\Anime"


def test_new_grouping_path_never_overwrites_an_unrecorded_file(env):
    config, tmp = env
    other = config.live.parent / "other.yaml"
    other.write_text("keep me", encoding="utf-8")
    with pytest.raises(ConfigError, match="unrecorded"):
        config.apply("切替", edited(tmp, ROUTES.replace("movie_grouping.yaml", "other.yaml")),
                     edited(tmp, GROUPING, "g.yaml"))
    assert other.read_text(encoding="utf-8") == "keep me"


def test_rollback_from_broken_routes_never_drops_an_edited_grouping(env):
    config, _ = env
    config.snapshot("基準")
    grouping = config.live.parent / "movie_grouping.yaml"
    config.live.write_text("routes: [", encoding="utf-8")
    grouping.write_text(GROUPING + "# 未記録の編集\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="unrecorded"):
        config.rollback("戻す")
    assert grouping.read_text(encoding="utf-8").endswith("# 未記録の編集\n")
    grouping.rename(grouping.with_suffix(".aside"))
    config.rollback("戻す")
    assert load_drive_routes(config.live).movie_grouping is not None


def test_same_content_and_missing_reason(env):
    config, tmp = env
    assert config.apply("同じ", edited(tmp, ROUTES))["changed"] is False
    with pytest.raises(ConfigError, match="reason"):
        config.apply(" ", edited(tmp, ROUTES))


def test_cli_one_command_apply_and_rollback(env, capsys):
    config, tmp = env
    base = ["--live", str(config.live), "--history-root", str(tmp / "history")]
    path = edited(tmp, ROUTES.replace("D:\\Anime", "E:\\Anime"))
    assert cli.main(["apply", *base, "--routes", str(path), "--reason", "移す"]) == 0
    assert json.loads(capsys.readouterr().out)["changed"] is True
    assert cli.main(["rollback", *base, "--reason", "戻す"]) == 0
    capsys.readouterr()
    assert config.live.read_text(encoding="utf-8") == ROUTES
    assert cli.main(["apply", *base, "--routes", str(edited(tmp, "routes: []")), "--reason", "x"]) == 1
    assert json.loads(capsys.readouterr().out)["ok"] is False


def test_shipped_examples_pass_validation():
    rules = Path(__file__).resolve().parents[2] / "rules"
    placement_config.validate((rules / "drive_routes.example.yaml").read_bytes(), None)
    text = (rules / "drive_routes.example.yaml").read_text(encoding="utf-8").replace("# movie_grouping_path", "movie_grouping_path")
    placement_config.validate(text.encode("utf-8"), (rules / "movie_grouping.example.yaml").read_bytes())
