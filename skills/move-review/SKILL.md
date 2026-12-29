---
name: "video-library-pipeline-move-review"
description: "Review, supersede, or apply a V2 run-scoped move plan through video_pipeline_resume."
metadata: {"openclaw":{"emoji":"📦","requires":{"plugins":["video-library-pipeline"]}}}
---

# V2 Move Plan Review

Read `video-library-pipeline` if not already loaded in this turn. Apply its
Continuation and Authorization Contract throughout this branch.

## Rule

- Use only V2 public tools.
- Apply/move must be run-scoped: `runId` + plan `artifactId`.
- Require explicit user approval covering the current inspected move scope. Reuse existing scope-based approval after comparing the current plan; a new turn/run/artifact does not itself require another question. Exact-artifact approval remains exact-artifact only.
- Never pass a filesystem `planPath` guessed from a previous run or latest file.
- Never apply a stale plan. If source or destination state may have changed, create a fresh same-flow dry-run and compare it first.

## Tool Sequence

1. Ensure the current run is `phase == "plan_ready"`.
   - If needed, call `video_pipeline_status {"runId":"<runId>", "includeArtifacts":true}`.
2. Inspect the plan artifact referenced by the plan-review action:
   ```json
   video_pipeline_inspect_artifact {
     "runId": "<runId>",
     "artifactId": "<artifactId>",
     "includeContentPreview": true
   }
   ```
3. Check freshness before proposing apply:
   - Compare plan age with the current date and subsequent runs.
   - If filesystem or metadata state may differ, start a fresh dry-run for the same flow and safe parent root.
   - Compare source existence, scanned count, planned count, metadata queue count, and destination examples.
4. If the old snapshot is invalid, do not apply it. Supersede it with the newer same-flow run:
   ```json
   video_pipeline_resume {
     "runId": "<old-run-id>",
     "resumeAction": "supersede_run",
     "supersededByRunId": "<new-run-id>",
     "reason": "<specific comparison evidence>"
   }
   ```
   This changes workflow state only and performs no physical move.
5. If the plan is still current, summarize it for the user:
   - `runId`
   - plan artifact ID and path
   - source/destination examples from preview when available
   - diagnostics or gates still attached to the run
6. Check existing approval against the whole current plan scope: operation, source recordings/titles/roots, destinations, collision policy and exclusions. Keep held, quarantined and title-mismatched recordings protected. If the plan is within the approved scope, continue without asking again. If approval is absent, narrower than the plan, or explicitly tied to an old artifact, finish the concrete review and ask once for the uncovered scope. Establish coverage using supported artifact inspection (`previewBytes` up to 65536) and run-scoped routing/diagnostic summaries; a few preview rows alone are not proof of whole-plan coverage. If the public surface cannot expose necessary evidence, diagnose and repair that inspection gap under the shared contract rather than asking the user to waive it.
7. Once covered by approval and all freshness/gate checks pass, call the exact current resume params returned by the workflow:
   ```json
   video_pipeline_resume {
     "runId": "<runId>",
     "artifactId": "<artifactId>",
     "resumeAction": "<resumeAction from nextActions>"
   }
   ```
   For a relocate apply the user approved, add `"acceptance": "human_confirmed"` and
   `"humanConfirmation": {"confirmed_by": "<who>", "evidence": "<message or instruction reference>"}`.
   Without them the move is recorded as `agent_accepted`. The run keeps the approval and the approved plan's
   digest in `run.json` under `artifacts.relocate_internal_move_plan.metadata.moveApproval`. An incomplete
   confirmation is rejected as `relocate_apply_invalid_confirmation` before any move; the plan stays usable.
   A relocate apply runs in a detached worker. The call waits briefly: a small plan returns its final result,
   a larger one returns `phase: "applying"`, `outcome: "relocate_apply_running"` and a next action that points
   to `video_pipeline_status`. The worker finishes the whole plan without further calls, and each finished
   chunk is already recorded in the DB.
   - While `applyProgress.state == "running"`, only check `video_pipeline_status` (`applyProgress`:
     total/done/failed/pending, last update) at a sensible interval. Any apply action answers
     `relocate_apply_running` again and starts nothing. `runningOwner: "native_mover"` means the worker died
     while Windows is still moving a file: wait until the state changes.
   - When the state is no longer `running` and the phase is still `applying`, follow `nextActions`. Approval
     of the plan covers `continue_relocate_apply`; it moves only rows of the same plan without a receipt.
     If `applyProgress.worker` has no `finishedAt`, or its `ok` is false, read its `log` before continuing.
   - Never use `apply_relocate_move_plan` to resume an `applying` run; it is rejected as
     `relocate_apply_already_started`.
   - A worker that died mid-file leaves an interrupted marker (`applyProgress.state == "interrupted"`):
     `reconcile_relocate_apply` records finished chunks, inspects the one file that may have been mid-move
     (read-only) and either resumes, or asks for `settle_interrupted_move`.
   - `settle_interrupted_move` deletes exactly one file after re-verifying it: the source when a byte-identical
     copy already sits at the destination (this completes the move), or a partial destination copy that differs
     from the source. It needs approval covering the plan; report the file pair and which one is deleted.
8. Verify apply receipts and current state. Inspect failed/truncated responses before any retry; never repeat verified moves. Continue any remaining authorized stage, then report the requested outcome and protected exclusions.

## Storage direction check

A normalized folder name is not proof that the destination is correct. Compare
**every row's root and work subfolder** with the intended grouping and the existing
series layout. A member already inside a series root must not be sent outside it
by an ordinary genre route; outside members should be reviewed toward the existing
series, keeping distinct works separate. This caught an unapplied plan that would
have moved existing series members out of their group. A one-character folder is
not automatically a truncated title: inspect its configured layout first (the
legacy `by_syllabary` layout deliberately uses category names such as `ア`/`カ`).

## Completion Criteria

- `phase == "complete"` with `outcome == "workflow_run_superseded"` means the stale snapshot was safely retired without moving files.
- `phase == "complete"` after apply means the V2 workflow is complete.
- `phase == "blocked"` or `phase == "failed"` invokes the shared recovery contract: reconcile partial moves/DB updates, resolve bounded authorized causes and refresh the plan through public V2. Preserve failed-run evidence; never blindly retry apply or weaken guards.
- Distinguish physical move completion from metadata review, supersession, or DB-only operations.

### Explicit physical subset (non-applying)

`prepare_relocate_subset` is returned for an unstarted, multi-row `plan_ready`
relocate plan. It does not move files, change metadata, or release a hold.
Inspect every original row and supply the returned runId/artifactId/runRevision
with `selectedPathIds` (the approved move cohort). Omit `heldPathIds`: every
unselected row, including every user physical hold, is then recorded as held, and
the returned action label gives both counts to check. If you do pass `heldPathIds`,
the two arrays must be disjoint, nonempty, duplicate-free, and partition all
candidate path IDs exactly. Selecting every row is rejected; review the original
plan instead. Never move a user hold into selected merely because its metadata
review is accepted. Unknown IDs and a companion shared across rows fail closed.

The action writes a new checksum-owned plan with original rows/bundles unchanged
and parent checksum/partition provenance; the original plan and full-title voting
sources remain immutable. Inspect the new plan and use only its returned
`apply_relocate_move_plan` action within the existing physical approval. All
ordinary physical apply gates still apply. Do not reuse the superseded parent
plan, repeat subset preparation, or call it after any apply state/receipts exist.
A stale revision or interrupted preparation is a failure, not an excuse to edit
state. Scanner roots currently must be directories; exact file roots are rejected
before Windows scanning, so do not probe them with a new workflow start.
