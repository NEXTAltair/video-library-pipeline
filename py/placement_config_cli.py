#!/usr/bin/env python3
"""Validate, apply, roll back and list changes to the live placement rules.

Never moves recordings and never writes personal settings into the repository.
"""
import argparse
import json
from pathlib import Path

from video_pipeline.platform.pathscan_common import windows_to_wsl_path
from video_pipeline.platform.placement_config import PlacementConfig

DEFAULT_HISTORY = "~/.local/state/video-library-pipeline/placement-config-history"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "apply", "rollback", "snapshot", "history"))
    parser.add_argument("--live", required=True, help="Live drive_routes.yaml (the configured driveRoutesPath)")
    parser.add_argument("--routes", help="Edited copy of drive_routes.yaml (check, apply)")
    parser.add_argument("--movie-grouping", help="Edited copy of movie_grouping.yaml (check, apply)")
    parser.add_argument("--reason", default="", help="Why the rules change (apply, rollback, snapshot)")
    parser.add_argument("--history-root", default=DEFAULT_HISTORY, help="Local directory outside any repository")
    args = parser.parse_args(argv)

    def local(value):
        return Path(windows_to_wsl_path(value)).expanduser() if value else None

    try:
        if args.action not in ("check", "apply") and (args.routes or args.movie_grouping):
            raise ValueError(f"{args.action} does not take edited files")
        config = PlacementConfig(local(args.live), local(args.history_root))
        edited = {"routes": local(args.routes), "grouping": local(args.movie_grouping)}
        if args.action == "check":
            result = {"validation": config.check(**edited)}
        elif args.action == "apply":
            result = config.apply(args.reason, **edited)
        elif args.action == "history":
            result = config.history()
        else:
            result = getattr(config, args.action)(args.reason)
        result = {"ok": True, "action": args.action, **result}
    except Exception as error:
        result = {"ok": False, "action": args.action, "error": str(error)}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
