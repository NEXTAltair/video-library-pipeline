# ADR-0014: 録画後バッチの配置ツールと文字起こし

- Status: Accepted
- Date: 2026-12-19
- Issue: #248
- Builds on: ADR-0003, ADR-0006, ADR-0010, ADR-0011

## 背景

ADR-0011 は「録画エンコード」を対象外にし、公開 tool を V2 の4つに保つとした。
当時の録画後処理は EDCB の `autoencode.bat → autoencode.ps1 → HandBrakeCLI` で、パイプラインとは
`<mp4>.program.txt` / `<mp4>.recording.json` を受け取るだけの関係だった。

#248 で次の2つが要るようになった。

1. **放送字幕は TS にしか無い。** HandBrake 出力の mp4 には ARIB 字幕が残らない。字幕を残すなら、
   エンコード成功から TS 削除までの間に取り出すしかなく、その場所は autoencode.ps1 の中だけ。
2. **文字起こしはライブラリの資産になる。** Haas-ja-v1.5 (haas-gguf.exe, 9950X で約27倍速) の STT と
   放送字幕は、移動・隔離・復元で mp4 に同伴し、番組や放送日から検索できて初めて意味がある。
   これはパイプライン (companion bundle、DB、tool) の責務。

autoencode.ps1 は本番フォルダ (`C:\TVRec\EDCB\autoencode`) で手作業で管理されていた。
字幕抽出とハードコードされた設定を足していく以上、手でコピーする運用は差分も戻し方も残らない。

## 決定

### 1. エンコードの判定はパイプラインに持ち込まない

ADR-0011 の「録画エンコードは対象外」は維持する。パイプラインが持つのは **配布物と配置** だけ。

- 配布物は `assets/encoder/` (autoencode.bat / autoencode.ps1 / transcribe_batch.py / EncodePreset01,02.json)。
  autoencode.ps1 は本番版を元にし、HandBrake の成否判定、エラーフォルダへの移動、TS 削除、
  `Save-RecordingEvidence` は変えない。
- 足すのは「成功後の TS から字幕抽出 (TS 削除前)」と「TS 削除後の Haas STT」の2箇所だけで、
  どちらも例外を握りつぶし、終了コードに混ぜない。子プロセスの出力は `[caption]` `[haas]` でログに入れる。
- ハードコードの設定は生成する `encoder.config.json` に移す。読めなければ従来の値で動く。

### 2. 配置は決定的なスクリプトが行う (`video_pipeline_deploy_encoder`)

- EDCB の `EpgTimerSrv.ini` (UTF-16LE) の `BatFilePath` (`*` 以降は録画タグとして除く) と、
  `Setting/Reserve.txt` `EpgAutoAdd.txt` が個別に持つ bat パスを読む。**ini は書き換えない。**
- 候補が1つに定まらない、bat 名が autoencode.bat でない、前回 manifest 以降の手編集がある場合は停止して報告する。
- `dry-run`: 検出結果、配置先、ファイルごとの差分、依存 (pwsh / python / ffmpeg の libaribcaption / HandBrake / haas)。
- `apply`: `backup/<ts>/` 退避 → 配置 → 読み戻し hash 照合 → pwsh の構文解析 → `manifest.json`。
  途中で失敗したら退避から戻す。haas-gguf.exe と gguf は同梱せず、指定元からコピーして sha256 を manifest に記録する。
- `rollback`: manifest の退避から戻し、今回新規に置いたファイルを消す。

LLM に ini を読ませて配置させないのは、誤検出したときに録画が全部止まるため。

### 3. ファイルが正、DB は索引

- `<mp4>.transcript.json` が大元 (schema_version, source, tracks[kind=broadcast_caption|stt, engine, segments, status/reason])。
  プレイヤー用に `<stem>.ja.srt` (放送字幕) と `<stem>.stt.srt` (Haas)。`.txt` は作らない。
  作り直すときは旧 json を `.transcript.prev.json` に1世代残す。
- companion bundle に `transcript_json` / `caption_srt` / `stt_srt` を足し、移動・隔離・復元で同伴させる。
- DB の `transcripts` と FTS5 `transcript_fts` (trigram) は再構築できる索引。daily の source_root 処理と
  後追いツールの完了時に取り込む。

### 4. 公開 tool を3つ足す

ADR-0011 の「4つの V2 tool 名を維持」は workflow kernel の run/gate/artifact を通る操作の話として保つ。
今回の3つは run を持たない独立した操作なので、kernel に入れず別枠で足す。

- `video_pipeline_deploy_encoder` — 上記2。
- `video_pipeline_transcribe` — `apply=false` で条件 (title の表記ゆれ吸収、aired_from/to、episode、broadcaster、path_ids)
  から plan を作り、`apply=true, plan_id` でバックグラウンド実行する。上限 (合計10時間か50本) を超えたら絞り込みを求める。
  進捗は `video_pipeline_status` の `transcribeJobId`。どのモデルでも2手で使えるよう、説明に呼び出し例を書く。
- `video_pipeline_transcript_search` — 本文検索。出どころ (字幕/STT)、番組、放送日、時刻を返す。

## ARIB 字幕の実測と補正

Windows ffmpeg 9.0.1 (gyan full) の libaribcaption で
`-analyzeduration 30M -probesize 200M -c:s libaribcaption -sub_type ass -i <ts> -map 0:s:0 -c:s srt` とする
(`-sub_type text` → srt は失敗する)。出てきた SRT は次を補正する。

- 終了時刻が壊れる (全 cue が +1193h) ので、次の cue の開始で閉じる。画面消去の空 cue も「次の cue」に使う。最後の cue は +5秒。
- 空 cue を捨て、`<font>` と `{\an7}` などのタグを除く。
- 抽出失敗 (EncodeError 配下の壊れ録画、字幕なし番組) は正常系として status=failed と理由を残す。

## 対象外

既存約2.3万本の一括処理、SRT 区切りの改善、ARIB との誤り率測定、他 CPU 向け haas-gguf の再ビルド。

## 結果

- 録画後処理の変更が PR とテストを通るようになり、本番への反映は dry-run の差分を見てから行える。
- 本番配置と実録画1本での通し確認は、このツールの apply で別途行う (#248 の完了条件)。
- EDCB の録画後バッチは STT の分 (1時間番組で約2分) だけ長く走る。エンコードと重なる後追い処理は8スレッドに落とす。
