---
type: runbook
title: 配置設定の変更と復元
description: drive_routes.yaml と movie_grouping.yaml を、検証・控え・反映・読戻しの1操作で変え、1つ前へ戻す。
tags: [routing, configuration, rollback]
timestamp: 2026-12-31T08:30:00+09:00
status: active
---

# 配置設定の変更と復元

`drive_routes.yaml` と `movie_grouping.yaml` は個人設定なのでgitに載せない。
変更は `py/placement_config_cli.py` で行い、内容・理由・差分をリポジトリ外の
`~/.local/state/video-library-pipeline/placement-config-history/` に残す。
録画の移動やDBの更新はしない。

`--live` にはプラグイン設定の `driveRoutesPath` を渡す。映画の設定は、その中の
`movie_grouping_path` から見つける。以下は `py/` で実行する。

## 変更する

1. 使用中のファイルを別の場所へ写し、写しを編集する。
2. 写しを渡して反映する。片方だけなら、もう片方の引数は省く。

```bash
python placement_config_cli.py apply --live <driveRoutesPath> \
  --routes /tmp/drive_routes.edited.yaml \
  --movie-grouping /tmp/movie_grouping.edited.yaml \
  --reason "変更の理由"
```

検証、変更前の控え、反映、読戻しの順に進む。検証で落ちた時は何も書かない。
読戻しが一致しない時は両方のファイルを元へ戻す。`check` は検証だけを行う。

通常の読み込みでは黙って無視される、知らない項目名、重複した項目、genreのない経路、
知らないlayout、絶対パスでない移動先も、ここではエラーにする。

## 戻す

```bash
python placement_config_cli.py rollback --live <driveRoutesPath> --reason "戻す理由"
```

1回で1つ前の状態へ戻り、続けて実行するとさらに前へ戻る。戻した操作も履歴に残る。

## 履歴を見る

```bash
python placement_config_cli.py history --live <driveRoutesPath>
```

各履歴のフォルダーに、両方の設定ファイル、`change.diff`、`entry.json` がある。
`liveIsRecorded: false` は、使用中のファイルが直接編集されたことを示す。
`snapshot --reason ...` で記録できる。記録しなくても、次の `apply` や `rollback` の前に自動で控える。

履歴は自動では消さない。同じディスクにあるので、ディスク故障への備えにはならない。
