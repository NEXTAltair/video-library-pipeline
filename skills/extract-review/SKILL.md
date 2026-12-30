---
name: video-library-pipeline-extract-review
description: Handle V2 metadata ReviewGate artifacts and resume run-scoped metadata review actions.
metadata: {"openclaw":{"emoji":"🧠","requires":{"plugins":["video-library-pipeline"]}}}
---

# V2 Metadata Review Gate

Read `video-library-pipeline` if not already loaded in this turn. Apply its
Continuation and Authorization Contract throughout this branch.

## Rule

- Use only `video_pipeline_status`, `video_pipeline_inspect_artifact`, and supported `video_pipeline_resume` actions.
- Do not search for latest extraction JSONL/YAML files.
- The run manifest and `ReviewGate.artifactIds` define the review scope.
- Do not ask the user to decide destination folders in this stage.
- SourceRoot metadata review resumes through the returned `apply_reviewed_metadata` action when explicit approval covers the inspected current metadata. Check prior approval first; do not require a separate YAML-opening/review-complete ritual.

## Review Scope

Review only metadata fields represented by the run artifact:
- `program_title` should be the series/program title only.
- `air_date` should be correct when present.
- `needs_review` and review reasons should be addressed or intentionally left unresolved.
- YAML alias/canonical-title entries should map contaminated or variant titles to the correct canonical title.

Out of scope:
- destination folder taxonomy
- physical move approval
- dedup decisions
- genre routing decisions

## Tool Sequence

1. If the current result is not already available, call:
   ```json
   video_pipeline_status {
     "runId": "<runId>",
     "includeArtifacts": true
   }
   ```
2. Find open review gates in `gates` / `reviewGates`.
3. For each referenced artifact ID, inspect it:
   ```json
   video_pipeline_inspect_artifact {
     "runId": "<runId>",
     "artifactId": "<artifactId>",
     "includeContentPreview": true
   }
   ```
4. Present the artifact path and concrete review scope to the user.
   Before requesting approval, finish assistant-led inspection and available
   non-applying repair. For relocate filename/date conflicts, use the returned
   `reextract_relocate_metadata` action with `requiresHumanInput:false`.
   It verifies the run-scoped queue, writes new candidate artifacts using a
   read-only DB connection, supersedes the old review rather than approving it,
   and leaves the replacement gate open. Reinspect and report the corrected
   counts and genuine exceptions in chat; file opening is not required.
5. Compare the inspected metadata with the user's existing approval. If the current scope/values are covered, execute the current returned follow-up params without another question; otherwise ask once for concrete metadata acceptance after completing repair:
   ```json
   video_pipeline_resume {
     "runId": "<runId>",
     "resumeAction": "<resumeAction from nextActions>",
     "...": "other params from nextActions.params"
   }
   ```

## Already-placed files (placed_metadata_review)

An open `placed_metadata_review` gate comes from `prepare_placed_metadata`
(see `relocate-review`): metadata of `already_correct` files, with no moves. It
can be open on a `complete` relocate run. Inspect it like any review YAML, put
corrections such as `series_order` / `series_abbr` in `row_overrides` with a
nonempty `review_note`, and accept with the returned
`review_placed_metadata_yaml` params (`"resumeAction": "apply_placed_metadata"`).
The result keeps the run phase; read `outcome` instead
(`relocate_placed_metadata_accepted` = re-plan still moves 0 files).

## Required Behavior

- Use params exactly as returned by `followUpToolCalls` or `nextActions.params`.
- If a follow-up has `requiresHumanReview: true` or its next action has `requiresHumanInput:true`, do not call it without matching user approval. Earlier explicit approval satisfies this requirement when the inspected current values/scope are unchanged; no new confirmation is needed merely because a turn or run changed.
- This restriction concerns review acceptance/application, not the returned non-applying repair action or authorized local development needed to make repair possible.
- Do not synthesize resume params by scanning latest files; use status/result `nextActions`.
- After resume, read the returned `phase`:
  - `plan_ready`: hand off to `skills/move-review/SKILL.md`.
  - `review_required`: repeat this skill for the new/open gate.
  - `blocked` or `failed`: inspect partial effects and follow the shared recovery contract; do not reapply accepted metadata to fix a later planning error.

## Legacy Guardrail

The old standalone extraction/apply tools are hidden in the V2 public surface. Do not instruct the operator to call hidden legacy tools directly. If a required repair action is missing, diagnose it and continue authorized repository repair/tests under the shared contract; do not guess a latest JSONL/YAML path or approve unchanged erroneous candidates. If repair is outside the authorized scope, name that precise blocker after completing available inspection.

## Correct individual metadata rows

When aliases cannot express a verified date, genre, or channel correction, edit
only the returned review YAML, adding `row_overrides` beside `hints`:

```yaml
row_overrides:
  <path_id from this artifact's immutable source>:
    air_date: '2026-09-10'
    genre: drama
    needs_review: false
    needs_review_reason: ''
    review_note: 'Explain the recording-specific evidence and correction.'
```

The exported YAML lists every row under `row_previews` with its genre, EPG genre,
planned destination and the rule that chose it (`basis`). It is read-only: edits
there are ignored. Rows with an empty genre are flagged `missing_genre` and get a
commented `row_overrides` stub; uncomment only the rows you decide. A stub left
commented accepts that row with `genre: null`, so check its destination first.

The key must belong to this exact review cohort. Allowed values are content
metadata only: `program_title`, `air_date`, `episode_no`, `subtitle`, `genre`,
`franchise`, `broadcaster`, `channel`, `epg_genres`, `epg_genre`,
`epg_description`, `needs_review`, `needs_review_reason`, `review_note`, and, in
a relocate review, `placement_confirmed`.
Every override requires a nonempty `review_note`. Explicit row titles take
precedence over alias hints. Leave uncertain rows unresolved; clearing a flag is
not evidence. The existing contract and suspicious-title checks still apply.
Never edit the extraction JSONL, IDs, source paths, cohort, or destinations.
Acceptance freezes the reviewed rows and updates metadata through the same
backup/transaction/replay path as alias review. Genre metadata may be corrected;
changing the destination taxonomy remains outside this gate.

### Recordings that belong where they are

For a relocate review, set `placement_confirmed: true` with a `review_note` giving
the reason when a recording is deliberately kept at its current path: a related
programme inside a series folder, or a category with no genre route. Leave its
genre empty rather than inventing one. Later plans report it as `already_correct`
with `placement: confirmed` and the note, and neither move nor queue it. The
decision covers only that exact path; it lapses if the file is moved elsewhere.
To withdraw it, accept `placement_confirmed: false` through the placed metadata
review (`review_placed_metadata`).

### Unknown broadcast dates

Never invent an `air_date`. Set `air_date: null` with a `review_note` when the
extraction guessed one from the file time (`air_date_from_mtime`) and no evidence
supports it. A row whose destination has no year/month folder (`by_title`,
`by_syllabary`, `by_work`, `flat`) is accepted with the date unknown. A row whose
destination needs the date is held: it is not accepted, the other rows are, and
its earlier metadata, if any, is marked `needs_review`, and the result lists it in
`heldRows` and in the
`metadata_rows_held_without_air_date` diagnostic. When every row would be held,
or when a `metadata_partition` selects such a row, the acceptance is rejected.

## Program-level genre consistency

Before accepting a cohort with multiple genres for one normalized program,
review the **complete title cohort**, not only the minority or one extraction
batch. Use `py/prepare_program_genre_review.py` as a non-applying draft helper;
see `docs/operations/program-genre-policy.md`. Explicit evidence-backed rules
win; otherwise use the recorded 3/5 vote share and minimum lead of 2. Close or
small samples stay listed for review. Unknown votes remain in the denominator.
Canonical aliases need broadcaster evidence; do not fuzzy-merge similar shows.
An episode's EPG category is a vote, not a separate program identity.

For an already classified source, a genre-changing proposal additionally needs
a matching program majority and a checked, non-contradictory official category.
A per-path explicit owner approval may cover the named exception. Default-root
sources may use the title-level decision. Keep air_date/episode/subtitle/work
identity and existing series root/layout unchanged. Movie, Godzilla, L-syllabary
and zero-file holds are separate from genre consistency. A genre review cannot
approve their movement.

The helper's output is a draft, **not** a new run artifact or accepted review.
Merge only eligible path_ids into the exact current run-owned review YAML,
preserving its source_jsonl/cohort/hints and any independent corrections; then
use the returned V2 metadata-review action. Do not accept held rows or the old
relocate plan. Check the fresh plan after metadata acceptance.

Acceptance by an agent is `agent_accepted`, not evidence of human review.
Use actual human confirmation only with its original confirmer/reference.
Legacy `human_reviewed` labels alone do not establish who inspected the rows;
migrate only the explicit evidence-scoped rows using the supported dry-run
procedure, never all records sharing that source label.

### Hold part of a relocate metadata queue

On a runtime that supports `metadata_partition`, use the run's editable
`metadata_review_yaml` drafts, not the move-plan subset parameters. In **every**
draft, retain the source, cohort checksum values, and hints. Prefix the original
`cohort.path_id_set_hash` with `metadata_partition/v1:` (retain all 16 hex
digits after the colon). This version tag makes older runtimes reject the draft
instead of silently applying every row. List both sets explicitly:

```yaml
metadata_partition:
  selected_path_ids: [path-id-to-accept]
  held_path_ids: [path-id-to-leave-unchanged]
```

Either list may be empty in one draft. Across the gate, both groups must exist;
every original queue row must occur exactly once, with the same ID and source
path. Use row overrides only for selected rows; do not combine with a
program-wide genre override. Inspect every selected row under normal risk rules.
Submit the returned `apply_reviewed_metadata` action with the current
`runRevision` and `reviewDigests` (artifact ID to full SHA-256 of each edited
draft). Never send these drafts to an older runtime that ignores the partition.
A successful metadata receipt records the queue checksum and both groups. It
does not authorize a physical move. Inspect the new plan separately.
