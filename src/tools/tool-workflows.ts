import { parseJsonObject, resolvePythonScript, runCmdAsync, toToolResult } from "./runtime";
import type { AnyObj, GetCfgFn, PluginApi } from "./types";
import { translateWorkflowResult, type WorkflowResultPayload } from "../workflows/workflow-result-translator";
import { ensureWindowsScripts } from "../platform/windows-scripts-bootstrap";
import { registerTranscriptTools, runPyJson, transcribeJobStatusArgs } from "./tool-transcripts";

function stringArray(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value.filter((item): item is string => typeof item === "string" && item.length > 0);
}

function finiteInteger(value: unknown): number | null {
  if (typeof value !== "number" || !Number.isFinite(value)) return null;
  return Math.trunc(value);
}

function addFlag(args: string[], flag: string, enabled: unknown) {
  if (enabled === true) args.push(flag);
}

async function runWorkflowCli(command: string, args: string[], okPayload: (parsed: AnyObj) => AnyObj) {
  if (command === "start" || command === "resume") {
    const rootIndex = args.indexOf("--windows-ops-root");
    const scripts = ensureWindowsScripts({ windowsOpsRoot: args[rootIndex + 1] });
    if (!scripts.ok) {
      return toToolResult({ ok: false, tool: `video_pipeline_${command}`,
        error: "Windows scripts provisioning failed", scripts });
    }
  }
  const resolved = resolvePythonScript("workflow_cli.py");
  const result = await runCmdAsync("uv", ["run", "python", resolved.scriptPath, command, ...args], resolved.cwd);
  const parsed = parseJsonObject(result.stdout);
  const validShape = parsed && typeof parsed.ok === "boolean"
    && (parsed.ok === false || (command === "start" || command === "resume"
      ? isWorkflowResultPayload(parsed)
      : command === "status" ? Array.isArray(parsed.runs) || (parsed.run && typeof parsed.run === "object")
      : parsed.artifact && typeof parsed.artifact === "object"));
  if (validShape && (parsed!.ok === false || (result.ok && result.code === 0))) {
    return toToolResult(okPayload(parsed));
  }
    return toToolResult({
      ok: false,
      tool: command === "inspect-artifact" ? "video_pipeline_inspect_artifact" : `video_pipeline_${command}`,
      error: parsed?.ok === true && (!result.ok || result.code !== 0)
        ? "workflow process failed despite a success payload; execution may be incomplete"
        : "workflow_cli.py did not return a valid JSON result",
      exitCode: result.code,
      ...(command === "resume" ? recoveryHint(args) : {}),
    stdout: result.stdout.slice(-8192),
    stderr: result.stderr.slice(-8192),
  });
}

// A cut-off or malformed response does not prove that nothing changed. Point at the
// authoritative state instead of letting the caller repeat the action.
function recoveryHint(args: string[]): AnyObj {
  const runId = args[args.indexOf("--run-id") + 1];
  if (!runId) return {};
  return {
    runId,
    recovery: "Execution may have partly completed. Call video_pipeline_status with this runId and "
      + "follow its nextActions (an interrupted applying run offers reconcile_relocate_apply). Do not repeat the same action.",
  };
}

function isWorkflowResultPayload(value: AnyObj): value is WorkflowResultPayload {
  return typeof value.runId === "string"
    && typeof value.flow === "string"
    && typeof value.phase === "string"
    && typeof value.outcome === "string"
    && typeof value.ok === "boolean";
}

function workflowToolResult(parsed: AnyObj): AnyObj {
  if (isWorkflowResultPayload(parsed)) return translateWorkflowResult(parsed);
  return parsed;
}

function registerStart(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool({
    name: "video_pipeline_start",
    description: "Start a V2 run-based workflow and return a structured WorkflowResult.",
    parameters: {
      type: "object",
      additionalProperties: false,
      required: ["flow"],
      properties: {
        flow: { type: "string", enum: ["source_root", "relocate"] },
        runId: { type: "string" },
        allowNeedsReview: { type: "boolean", default: false },
        driveRoutesPath: { type: "string" },
        maxFilesPerRun: { type: "integer", minimum: 1, maximum: 5000 },
        roots: { type: "array", items: { type: "string" } },
        programTitles: { type: "array", minItems: 1, items: { type: "string", minLength: 1 }, description: "Relocate only these canonical works while scanning all parent roots." },
        rootsFilePath: { type: "string" },
        extensions: { type: "array", items: { type: "string" } },
        limit: { type: "integer", minimum: 0, maximum: 100000 },
        allowUnreviewedMetadata: { type: "boolean", default: false },
        queueMissingMetadata: { type: "boolean", default: true },
        writeMetadataQueueOnDryRun: { type: "boolean", default: true },
        scanErrorPolicy: { type: "string", enum: ["warn", "fail", "threshold"], default: "warn" },
        scanErrorThreshold: { type: "integer", minimum: 0, maximum: 100000 },
        scanRetryCount: { type: "integer", minimum: 0, maximum: 10, default: 1 },
        onDstExists: { type: "string", enum: ["error", "rename_suffix"], default: "error" },
        skipSuspiciousTitleCheck: { type: "boolean", default: false },
      },
    },
    async execute(_id: string, params: AnyObj) {
      const cfg = getCfg(api);
      const args = [
        "--flow", String(params.flow),
        "--windows-ops-root", cfg.windowsOpsRoot,
        "--source-root", cfg.sourceRoot,
        "--ts-root", cfg.tsRoot || "",
        "--dest-root", cfg.destRoot,
        "--db", cfg.db,
        "--drive-routes-path", String(params.driveRoutesPath || cfg.driveRoutesPath || ""),
        "--max-files-per-run", String(finiteInteger(params.maxFilesPerRun) ?? cfg.defaultMaxFilesPerRun),
      ];
      if (typeof params.runId === "string" && params.runId.trim()) args.push("--run-id", params.runId.trim());
      addFlag(args, "--allow-needs-review", params.allowNeedsReview);
      if (Array.isArray(params.roots)) args.push("--roots-json", JSON.stringify(stringArray(params.roots)));
      if (Array.isArray(params.programTitles)) args.push("--program-titles-json", JSON.stringify(stringArray(params.programTitles)));
      if (typeof params.rootsFilePath === "string") args.push("--roots-file-path", params.rootsFilePath);
      if (Array.isArray(params.extensions)) args.push("--extensions-json", JSON.stringify(stringArray(params.extensions)));
      const limit = finiteInteger(params.limit);
      if (limit !== null) args.push("--limit", String(limit));
      addFlag(args, "--allow-unreviewed-metadata", params.allowUnreviewedMetadata);
      addFlag(args, "--queue-missing-metadata", params.queueMissingMetadata !== false);
      addFlag(args, "--write-metadata-queue-on-dry-run", params.writeMetadataQueueOnDryRun !== false);
      if (typeof params.scanErrorPolicy === "string") args.push("--scan-error-policy", params.scanErrorPolicy);
      const threshold = finiteInteger(params.scanErrorThreshold);
      if (threshold !== null) args.push("--scan-error-threshold", String(threshold));
      const retry = finiteInteger(params.scanRetryCount);
      if (retry !== null) args.push("--scan-retry-count", String(retry));
      if (typeof params.onDstExists === "string") args.push("--on-dst-exists", params.onDstExists);
      addFlag(args, "--skip-suspicious-title-check", params.skipSuspiciousTitleCheck);
      return runWorkflowCli("start", args, workflowToolResult);
    },
  });
}

function registerResume(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool({
    name: "video_pipeline_resume",
    description: "Resume an existing V2 workflow run using an action from nextActions.",
    parameters: {
      type: "object",
      additionalProperties: false,
      required: ["runId"],
      properties: {
        runId: { type: "string" },
        action: { type: "string" },
        resumeAction: {
          type: "string",
          description: "Exact resumeAction from nextActions. Relocate metadata actions include prepare_planned_metadata " +
            "(planned rows) and prepare_placed_metadata / apply_placed_metadata (already_correct rows: read-only review " +
            "and row_overrides acceptance such as series_order/series_abbr with review_note; no file moves, also on complete runs).",
        },
        artifactId: { type: "string" },
        gateId: { type: "string" },
        selectedPathIds: {
          type: "array", items: { type: "string", minLength: 1 }, minItems: 1, uniqueItems: true,
          description: "prepare_relocate_subset: rows to keep. prepare_placed_metadata: optional already_correct path ids to review.",
        },
        heldPathIds: {
          type: "array", items: { type: "string", minLength: 1 }, minItems: 1, uniqueItems: true,
          description: "prepare_relocate_subset: omit to hold every unselected row. If given, it must list all of them exactly.",
        },
        artifactIds: { type: "array", items: { type: "string" } },
        reviewYamlPaths: { type: "array", items: { type: "string" } },
        runRevision: { type: "integer", minimum: 0 },
        reviewDigests: { type: "object", additionalProperties: { type: "string", pattern: "^[a-f0-9]{64}$" } },
        acceptance: { type: "string", enum: ["agent_accepted", "human_confirmed"] },
        humanConfirmation: {
          type: "object", additionalProperties: false, required: ["confirmed_by", "evidence"],
          properties: { confirmed_by: { type: "string", minLength: 1 }, evidence: { type: "string", minLength: 1 } },
        },
        onDstExists: { type: "string", enum: ["error", "rename_suffix"] },
        supersededByRunId: { type: "string" },
        reason: { type: "string" },
        idleDays: { type: "integer", minimum: 1, maximum: 3650 },
      },
    },
    async execute(_id: string, params: AnyObj) {
      const cfg = getCfg(api);
      const action = typeof params.action === "string" && params.action.trim()
        ? params.action.trim()
        : typeof params.resumeAction === "string" && params.resumeAction.trim()
          ? params.resumeAction.trim()
          : "";
      const args = [
        "--windows-ops-root", cfg.windowsOpsRoot,
        "--db", cfg.db,
        "--run-id", String(params.runId || ""),
      ];
      if (action) args.push("--action", action);
      if (typeof params.artifactId === "string" && params.artifactId.trim()) args.push("--artifact-id", params.artifactId.trim());
      if (typeof params.onDstExists === "string" && params.onDstExists.trim()) args.push("--on-dst-exists", params.onDstExists.trim());
      if (typeof params.supersededByRunId === "string" && params.supersededByRunId.trim()) {
        args.push("--superseded-by-run-id", params.supersededByRunId.trim());
      }
      if (typeof params.reason === "string" && params.reason.trim()) args.push("--reason", params.reason.trim());
      const resumeIdleDays = finiteInteger(params.idleDays);
      if (resumeIdleDays !== null) args.push("--idle-days", String(resumeIdleDays));
      // Returned params are passed verbatim, so every key is forwarded for every action.
      if (typeof params.gateId === "string") args.push("--gate-id", params.gateId);
      if (params.selectedPathIds !== undefined) args.push("--selected-path-ids-json", JSON.stringify(params.selectedPathIds));
      if (params.heldPathIds !== undefined) args.push("--held-path-ids-json", JSON.stringify(params.heldPathIds));
      if (Array.isArray(params.artifactIds)) args.push("--artifact-ids-json", JSON.stringify(stringArray(params.artifactIds)));
      if (Array.isArray(params.reviewYamlPaths)) args.push("--review-yaml-paths-json", JSON.stringify(stringArray(params.reviewYamlPaths)));
      const revision = finiteInteger(params.runRevision);
      if (revision !== null) args.push("--run-revision", String(revision));
      if (params.reviewDigests) args.push("--review-digests-json", JSON.stringify(params.reviewDigests));
      if (params.acceptance) args.push("--acceptance", String(params.acceptance));
      if (params.humanConfirmation) args.push("--human-confirmation-json", JSON.stringify(params.humanConfirmation));
      return runWorkflowCli("resume", args, workflowToolResult);
    },
  });
}

function registerStatus(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool({
    name: "video_pipeline_status",
    description: "Read V2 workflow run status, recent runs, open gates, and latest artifacts.",
    parameters: {
      type: "object",
      additionalProperties: false,
      properties: {
        runId: { type: "string" },
        limit: { type: "integer", minimum: 1, maximum: 100 },
        includeArtifacts: { type: "boolean", default: false },
        idleDays: { type: "integer", minimum: 1, maximum: 3650, description: "Also list active runs not updated for this many days (read-only)." },
        transcribeJobId: { type: "string", description: "Progress of a video_pipeline_transcribe job (plan_id)." },
      },
    },
    async execute(_id: string, params: AnyObj) {
      const cfg = getCfg(api);
      if (typeof params.transcribeJobId === "string" && params.transcribeJobId.trim()) {
        return toToolResult(await runPyJson("video_pipeline_status", "transcripts_cli.py",
          transcribeJobStatusArgs(cfg, params.transcribeJobId.trim())));
      }
      const args = ["--windows-ops-root", cfg.windowsOpsRoot];
      if (typeof params.runId === "string" && params.runId.trim()) args.push("--run-id", params.runId.trim());
      const limit = finiteInteger(params.limit);
      if (limit !== null) args.push("--limit", String(limit));
      addFlag(args, "--include-artifacts", params.includeArtifacts);
      const statusIdleDays = finiteInteger(params.idleDays);
      if (statusIdleDays !== null) args.push("--idle-days", String(statusIdleDays));
      return runWorkflowCli("status", args, (parsed) => parsed);
    },
  });
}

function registerInspectArtifact(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool({
    name: "video_pipeline_inspect_artifact",
    description: "Inspect a V2 workflow artifact by runId and artifactId.",
    parameters: {
      type: "object",
      additionalProperties: false,
      required: ["runId", "artifactId"],
      properties: {
        runId: { type: "string" },
        artifactId: { type: "string" },
        includeContentPreview: { type: "boolean", default: false },
        previewBytes: { type: "integer", minimum: 1, maximum: 65536 },
      },
    },
    async execute(_id: string, params: AnyObj) {
      const cfg = getCfg(api);
      const args = [
        "--windows-ops-root", cfg.windowsOpsRoot,
        "--run-id", String(params.runId || ""),
        "--artifact-id", String(params.artifactId || ""),
      ];
      addFlag(args, "--include-content-preview", params.includeContentPreview);
      const previewBytes = finiteInteger(params.previewBytes);
      if (previewBytes !== null) args.push("--preview-bytes", String(previewBytes));
      return runWorkflowCli("inspect-artifact", args, (parsed) => parsed);
    },
  });
}

export function registerWorkflowTools(api: PluginApi, getCfg: GetCfgFn) {
  registerStart(api, getCfg);
  registerResume(api, getCfg);
  registerStatus(api, getCfg);
  registerInspectArtifact(api, getCfg);
  registerTranscriptTools(api, getCfg);
}
