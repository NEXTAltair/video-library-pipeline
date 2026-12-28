# ADR-0015: relocate apply を切り離した worker で実行する

- Status: Accepted (relocate のみ実装)
- Date: 2026-12-28
- Issue: #213
- Builds on: ADR-0012, ADR-0013

## 背景

ADR-0013 の分割は件数だけを見ていたため、大きい録画では1チャンクが公開 tool の期限(30分)を超えた。
呼び出しは `command deadline exceeded` で返るのに Windows 側の移動は続き、その間の reconcile は
receipt のロックで失敗した。チャンクを容量で区切っても、期限より大きい1ファイルは分割できず、
呼び出し側が何十回も `continue` を繰り返す必要も残る。

## 決定

ADR-0013 で見送った「バックグラウンド実行」のうち、relocate apply に必要な分だけを入れる。

1. **開始と実行の分離**。公開の `resume` は検証・DBバックアップ・状態の作成までを行い、移動、
   reconcile、settle は `workflow_cli.py apply-worker` を別セッションの子プロセスとして起動して任せる。
   呼び出しは最大15秒だけ完了を待つ。終わればその結果、終わらなければ `relocate_apply_running` を返す。
   worker は呼び出しなしで全チャンクを完走する。
2. **run ごとに worker は1つ**。起動側が `apply/relocate_apply_worker.lock` の排他ロックを取り、その
   ファイル記述子を子へ渡す。判断から worker の終了までロックに隙間がなく、異常終了でも OS が解放する。
3. **実行中の判定**。次のどちらかなら `applyProgress.state == "running"`。
   - worker のロックが保持されている (`runningOwner: "worker"`)。
   - worker は死んだが移動側が生きている (`"native_mover"`)。`apply_move_plan.ps1` は receipt を
     書込み共有なしで開き続けるので、処理中チャンクの receipt を書込みで開けないことを生存の印とする。
     receipt がまだ無い場合は、開始から60秒だけ起動中とみなす。
4. **実行中の apply 系 action は拒否も待機もしない**。writer lock を取る前に判定し、`ok: true`、
   `outcome: "relocate_apply_running"`、次の手として `video_pipeline_status` を返す。
5. **writer lock はチャンク単位**。worker はチャンクごとに取得・解放し、間に1秒空ける。待っている日次処理は
   長くても1チャンク分で入れる。取り直すたびに manifest と状態ファイルを読み直す。
6. **容量の上限**。1チャンクは最大10件かつ5GiB(1ファイルが超える場合はその1件)。期限のためではなく、
   writer lock の占有と、中断時に DB 未反映となる範囲を抑えるために残す。
7. **回収は従来どおり**。worker が死ねば `inFlight` が残り、移動側も終わった時点で `interrupted` になって
   `reconcile_relocate_apply` を提示する。チャンクの間で死んだ場合は `continue_relocate_apply` で再開できる。
   worker の結果は `apply/relocate_apply_worker.json`、出力は `apply/relocate_apply_worker.log` に残す。

## 見送ったもの

- **Gateway のサービス再起動をまたぐ生存**。別セッションなので呼び出しの打ち切りや plugin の再読込では
  死なないが、systemd がサービスの cgroup ごと止めれば worker も止まる。7 の回収で再開する。
- **停止用の action と完了の push**。進捗は `video_pipeline_status` で確認する。
- **sourceRoot の apply**。従来どおり同期のまま。
- **native Windows の Python**。記述子を渡せないため、従来の同期実行を使う。

## 帰結

- 呼び出し時間は計画の容量によらない。長い移動に外付けの監視ジョブは要らない。
- `applying` の run で `nextActions` が status を指す間は、再開の操作をしない。
- 実行中に plugin の配置元が消えると、次のチャンクか DB 反映が失敗して止まる。移動済みの receipt は残り、
  `reconcile_relocate_apply` で反映できる。
