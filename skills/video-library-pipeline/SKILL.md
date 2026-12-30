---
name: "video-library-pipeline"
description: "Run and inspect V2 video-library workflows; recover EDCB recordings left as unencoded TS and hand playable output to library intake."
metadata: {"openclaw":{"emoji":"🎬","requires":{"plugins":["video-library-pipeline"]},"localReads":["~/.openclaw/openclaw.json"]}}
---

# video-library-pipeline

This skill is the V2 orchestrator for `video-library-pipeline`.

## V2 Rules

- Change workflow state only through the plugin tools: a run's manifest, receipts and approvals must stay consistent, and hand-edited manifests or hidden tools skip the checks (checksums, gates, writer lock). Read-only inspection of files, user-authorized repository repair, focused tests, and explicit maintenance/admin paths are not restricted.
- The active public tool surface is limited to:
  - `video_pipeline_start`
  - `video_pipeline_resume`
  - `video_pipeline_status`
  - `video_pipeline_inspect_artifact`
- Treat `WorkflowResult.nextActions` and `followUpToolCalls` as the source of truth for the next operation.
- Do not infer "latest" JSONL/YAML/plan files. Use `runId`, `artifactId`, `ReviewGate.artifactIds`, and artifact paths returned by the run.
- Human review blocks acceptance/application, not inspection or candidate repair. Complete available non-applying preparation before asking the user to approve a concrete result. An open `ReviewGate` does not block `reextract_relocate_metadata` returned with `requiresHumanInput:false`; this writes replacement candidates using a read-only DB connection and leaves a new review gate open.
- For review-required actions, establish approval using the Continuation and Authorization Contract below. A matching earlier approval remains valid; the review flag does not require another confirmation on every turn or regenerated plan.
- If `nextActions` returns `complete_empty_plan` with `requiresHumanInput: false`, call the exact `video_pipeline_resume` params directly. It only completes a checksum-verified sourceRoot plan whose recorded count is zero and whose JSONL contains no operations.
- If `nextActions` returns `register_unregistered` with `requiresHumanInput: false`, call the exact resume params directly. This action only registers missing paths/observations/events; it uses the non-moving registration mode and then reruns dry-run so the new files enter metadata preparation.
- Registration also takes in files moved by hand. When name, size and mtime match exactly one registered recording whose old location is verifiably empty, the file keeps its file_id, accepted metadata, holds and history (`external_moves_linked`). Anything less certain is not merged: it is registered as a new file, enters metadata review, and `external_move_ambiguous` lists the candidates to compare.

## Continuation and Authorization Contract

All branch skills use this contract; load this skill if it is not already available
in the current turn. Branch handoff means continuing work in the same main agent,
not ending the turn or delegating ownership.

1. Inspect the current structured result and referenced artifacts. `ok:false` can
   mean review/preparation is required, not that the task failed. `nextStep` is
   advisory prose; `nextActions` / `followUpToolCalls`, gates, and artifact contents
   determine the action and its exact params. Finish applicable non-applying
   inspection/repair before asking for approval; do not execute all listed actions
   blindly or reuse the old applying params after a repair changes artifacts.
2. For `requiresHumanInput:true` / `requiresHumanReview:true`, check the user's
   existing explicit approval before asking again. Compare operation type,
   reviewed metadata values or planned recordings, titles/roots, destinations,
   collision policy, and protected exclusions against the current artifacts.
   A fresh `runId` or artifact ID alone does not invalidate scope-based approval;
   approval explicitly limited to one exact artifact does not cover its replacement.
   A generic "continue" is not new approval for an unapproved applying action.
3. If the inspected current action is fully within the approved scope and all
   workflow guards pass, execute its returned params without another question.
   Metadata acceptance and physical relocation are separate scopes: approval of
   one does not automatically approve the other. Preserve holds, quarantines,
   title mismatches, and other exclusions; never broaden scope, permanently delete,
   overwrite destinations, weaken checks, or mark gates approved by hand.
4. If approval is genuinely absent or scope has changed, first finish the concrete
   review and repair. Ask once for the specific unresolved decision/application,
   with counts, exceptions, destinations and effect in chat. Artifact links are
   optional verification aids; do not require opening files or a separate ritual
   "review complete" response when the user's concrete approval covers the result.
5. `blocked` / `failed` is a workflow-run state, not automatically the end of the
   user's task. Inspect diagnostics, artifacts and current status; reconcile any
   partial effects before retrying. Continue bounded, authorized reversible repair
   and focused verification, then use a supported returned action. If the old run
   is terminal, preserve it as evidence and start a fresh public same-flow preview
   with the same semantic scope only after the cause is resolved. Recalculate a
   plan after successful metadata acceptance; do not reapply metadata to recover
   a later planning error. Never guess resume params or loop on unchanged failure.
6. A failed/truncated tool response does not prove no mutation occurred. Check
   authoritative status plus relevant apply receipts/DB/native state before retry;
   never repeat an application already verified complete. If execution state is
   still uncertain, inspect rather than apply again.
7. Before releasing a turn for a genuine external wait, persist a small checkpoint
   through available internal continuity storage: exact run/artifact/gate IDs,
   completed effects, approval scope/evidence, next supported action, blocker,
   owner and resume trigger. Verify that the continuation was accepted by a
   supported mechanism; an intention, process launch, or `nothing_pending` receipt
   is not a registered continuation. Process completion is not completion of its
   dependent workflow step. See [Reload continuation](references/reload-continuation.md)
   only when runtime maintenance is needed.
8. End with a final result only when the requested outcome is verified or no
   authorized step can proceed. In the latter case state the actual blocker,
   remaining work, owner and resume condition. Do not call an idle/failed process
   "waiting", promise unverified automatic resumption, or ask the user to prompt
   again when an authorized next step can run now.

**Done when:** the task's requested effects and protected exclusions are verified,
or a concrete external dependency/unapproved scope is documented with all available
non-applying preparation complete. A reload, one accepted gate, or one terminal
run alone does not establish task completion.

## Stale Run Supersession

- Never apply an old plan merely because its run is still active.
- When filesystem or metadata state may have changed, first run a fresh dry-run for the same flow and safe parent root.
- Compare the old artifact summary and preview with the fresh run: source existence, scanned count, planned count, metadata queue count, and destination layout.
- If the old snapshot is no longer valid, supersede it through the public resume tool:
  ```json
  video_pipeline_resume {
    "runId": "<old-run-id>",
    "resumeAction": "supersede_run",
    "supersededByRunId": "<newer-same-flow-run-id>",
    "reason": "<specific evidence that invalidated the old snapshot>"
  }
  ```
- `supersede_run` is state-only: it performs no file move. It requires an active old run, an existing newer run of the same flow, and a non-empty reason. It marks old artifacts and open gates superseded, completes the old run, and records the successor link in the manifest.
- Many abandoned active runs (their open gates crowd `status`): list them read-only with `video_pipeline_status {"idleDays": 30}`; `idleActiveRuns` shows each run's `protected` reason. Then supersede the safe ones at once, keeping one current same-flow run as the successor:
  ```json
  video_pipeline_resume {
    "runId": "<run-to-keep>",
    "resumeAction": "supersede_idle_runs",
    "idleDays": 30,
    "reason": "<why these runs are abandoned>"
  }
  ```
  It is state-only, affects only active runs of the successor's flow that are older than `idleDays` and older than the successor, and reports `superseded` and `skipped`. Runs with a started apply are skipped because they need `reconcile_relocate_apply` first. Check the `idleActiveRuns` list before calling; a run the user is still reviewing must not be on it.
- Keep the fresh run active when it represents current human-review work. Do not supersede the current review gate merely to make the active count zero.

## Intent Mapping

| User intent | V2 action |
|---|---|
| Finished EDCB recordings left as unencoded TS | Follow **Recover skipped recordings** below; the encoder runs upstream of V2 intake. |
| Process new recordings from `sourceRoot` | Read `skills/inventory-review/SKILL.md`; start `flow: "source_root"` |
| Reorganize/relocate existing library files | Read `skills/relocate-review/SKILL.md`; start `flow: "relocate"` |
| Continue an existing run | Call `video_pipeline_status` with `runId` and `includeArtifacts:true`; use returned `nextActions` to resume. |
| Inspect review YAML, plan, diagnostics, or apply log | Call `video_pipeline_inspect_artifact` with `runId` and `artifactId` |
| Metadata review handoff | Read `skills/extract-review/SKILL.md`; use the run's `ReviewGate` and artifacts |
| Apply/move after plan review | Read `skills/move-review/SKILL.md`; resume the run with the plan action returned by `nextActions` |
| DB maintenance, EPG ingest, dedup, title repair, folder cleanup | Not exposed through the V2 public surface in this issue. Report that the operation requires a future V2 workflow or an explicit maintenance/admin path. |

### Explicit recording-dedup maintenance CLI

When the user asks to configure duplicate-recording automation, the explicit
maintenance path is `openclaw video-pipeline-dedup`, documented in the repository
README. This is not a hidden V1 tool and does not resume or approve V2 gates.
The "plugin tools only" rule above governs V2 workflow operations, not development
or this explicitly requested maintenance CLI. Use preview first; `--apply` performs
recoverable quarantine, never permanent deletion. Preserve original and repeat
broadcasts separately, including byte-identical recordings; unknown flags are not
original broadcasts. Never invoke the old rebroadcast-deleting adapters for this
policy. Restoration uses `--restore-run <exact-dedup-run-id>`, preview by default.

If the request targets an already-existing directory tree under the library, treat it as the relocate workflow, not the sourceRoot workflow.

## Recover skipped recordings

Goal: get usable recordings into normal library intake, and give the user a short list of originals that are safe to remove or have no usable content. Do not turn delivery into a full broadcast audit.

1. **Find the last stage reached before repairing.** Match exact TS paths in EDCB recording history and batch/encoder logs; check log coverage. Report separately: batch skipped, started but failed or interrupted, output made but not ingested, and insufficient evidence. If dispatch is the main problem, fix that first rather than starting bulk recovery.
2. **Make dispatch source-safe, then enable it.** On builds that support `[SET] ErrEndBatRun=1` in `EpgTimerSrv.ini`, verify the installed behavior: this includes other abnormal endings as well as partial recordings and unconfirmed program metadata. Test and deploy the PowerShell branch that keeps sources on warning, unknown, or manual results before enabling broader dispatch. Treat EDCB's result as context, not an encode gate or the encoder's exit code. Use a supported settings reload without interrupting recordings. Distinguish fixture tests from a verified live warning callback. Keep incomplete outputs out of intake and reconcile recorded starts without completion after a restart.
3. **Feed finished TS files through that same source-safe encoder path.** Exclude active recordings. Reuse a verified matching output instead of encoding again; otherwise try HandBrake once and keep the source in place. Do not use broadcast schedules, expected runtime, or an inconclusive duration probe to filter inputs. A changed program or partial broadcast can still be worth keeping. Stage new outputs without overwriting any existing file.
4. **Verify the handoff, not just the encode.** Check that the output has playable video and audio, preserve available captions/sidecars when needed, then pass it to authorized normal intake and check the intake receipt or final catalog path. A playable MP4 in a review folder is not an ingested recording. Avoid full-track comparisons by default; investigate a concrete sign of loss or an explicit preservation requirement without holding unrelated successful files. Mark a source deletion-ready only after the replacement and required companions are verified and intake is confirmed.
5. **Diagnose only failures or concrete output defects.** Retry infrastructure failures (GPU, restart, disk, permissions) after fixing the cause. For suspect inputs, use ffprobe to identify streams and FFmpeg to decode video/audio to null instead of making another MP4 just to test readability. Decode further if needed to distinguish no usable content from a playable partial recording; a bad timestamp, missing duration, or HandBrake error alone is not proof of corruption. If the task is diagnosis only, start with this read-only route instead of encoding.

Report playable/ingested, playable but awaiting intake, retryable failure, partial/needs review, and no-usable-content disposal candidates separately, with paths. Keep deletion eligibility separate from disposal authorization: do not delete or move originals as part of diagnosis or recovery. Use the V2 continuation and authorization contract for any downstream workflow operations.

## Standard V2 Loop

1. Start a run or inspect current state:
   - New sourceRoot run: `video_pipeline_start {"flow":"source_root"}`
   - New relocate run: `video_pipeline_start {"flow":"relocate"}`; use `programTitles` for named works and omit roots to retain configured parent scans unless the user specifies a safe subtree.
   - Existing run status only: `video_pipeline_status {"runId":"<runId>", "includeArtifacts":true}`
2. Read the result fields:
   - `runId`
   - `flow`
   - `phase`
   - `outcome`
   - `artifacts`
   - `gates`
   - `nextActions` / `followUpToolCalls`
   - `diagnostics`
   Start/resume list only the artifacts, gates, and diagnostics that the call added or changed
   (open gates are always listed), with counts instead of ID arrays. Get a full artifact record
   from `video_pipeline_inspect_artifact`; get every gate and recorded diagnostic from
   `video_pipeline_status` with `runId` and `includeArtifacts: true`.
3. If a human review gate is present, inspect the referenced artifact. If filename/date conflicts return `reextract_relocate_metadata` with `requiresHumanInput:false`, execute its exact params, inspect the replacement artifacts, and verify the conflicts are resolved. Do not approve the gate as part of repair. Summarize the finished review and genuine unresolved decisions in chat; do not require the user to open files.
4. If `complete_empty_plan` or `register_unregistered` is returned with `requiresHumanInput: false`, call its exact resume params and verify the run advances.
5. Resolve approval through the shared contract and call `video_pipeline_resume` only with exact params from the current `followUpToolCalls[].params` or `nextActions[].params`.
6. Verify the action's effects and continue to the next requested stage. For `blocked` / `failed`, follow the recovery branch above; for `complete`, verify the user's requested outcome, not just this run's phase. Stop only for verified completion, a genuine external dependency, or an unresolved approval/scope decision after preparation.

`video_pipeline_status` reconstructs actionable `nextActions` from the run manifest for non-terminal review and plan phases. If no action is returned, do not guess a latest JSONL/YAML/plan path.

## Reporting

- Always state `runId`, `flow`, `phase`, and `outcome`.
- For review gates, show `gate.id`, `gate.status`, the inspected artifact IDs, and the concrete decision that still needs approval, if any.
- For apply/move plans, summarize artifact IDs and paths; do not invent destination decisions outside the artifact content.
- Distinguish "review required", "plan ready", "applied", "complete", "blocked", "failed", and "superseded".

## Legacy Tool Guardrail

Legacy public tools from V1 are hidden after #108. Do not instruct the user to call hidden legacy tools such as `video_pipeline_analyze_and_move_videos`, `video_pipeline_reextract`, `video_pipeline_apply_reviewed_metadata`, `video_pipeline_relocate_existing_files`, or `video_pipeline_validate` as active V2 steps.
