import { parseJsonObject, resolvePythonScript, runCmdAsync, toToolResult } from "./runtime";
import type { AnyObj, GetCfgFn, PluginApi } from "./types";

const DEFAULT_EDCB_ROOT = "C:\\TVRec\\EDCB";

function str(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

function edcbRoot(cfg: AnyObj, params: AnyObj): string {
  return str(params.edcbRoot) || str(cfg.edcbRoot) || DEFAULT_EDCB_ROOT;
}

export async function runPyJson(tool: string, script: string, args: string[]): Promise<AnyObj> {
  const resolved = resolvePythonScript(script);
  const result = await runCmdAsync("uv", ["run", "python", resolved.scriptPath, ...args], resolved.cwd);
  const parsed = parseJsonObject(result.stdout);
  if (parsed && typeof parsed.ok === "boolean") return { tool, ...parsed };
  return {
    ok: false,
    tool,
    error: `${script} did not return a JSON result`,
    exitCode: result.code,
    stdout: result.stdout.slice(-4096),
    stderr: result.stderr.slice(-4096),
  };
}

export function transcribeJobStatusArgs(cfg: AnyObj, jobId: string): string[] {
  return ["job-status", "--db", String(cfg.db || ""), "--windows-ops-root", String(cfg.windowsOpsRoot || ""),
    "--job-id", jobId];
}

function registerDeployEncoder(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool({
    name: "video_pipeline_deploy_encoder",
    description:
      "EDCB の録画後バッチ (autoencode.bat/ps1、字幕抽出・Haas 文字起こし) を BatFilePath のフォルダへ配置する。" +
      "EDCB の ini は読むだけで書き換えない。まず action=dry-run で検出結果・差分・依存を確認し、" +
      "問題なければ action=apply。戻すときは action=rollback。例: {\"action\":\"dry-run\"} → {\"action\":\"apply\"}",
    parameters: {
      type: "object",
      additionalProperties: false,
      properties: {
        action: { type: "string", enum: ["dry-run", "apply", "rollback"], default: "dry-run" },
        edcbRoot: { type: "string", description: "EDCB フォルダ (既定 C:\\TVRec\\EDCB)" },
        haasSource: { type: "string", description: "haas-gguf.exe と gguf のコピー元フォルダ" },
        haasThreads: { type: "integer", minimum: 1, maximum: 64, default: 16 },
        disableTranscribe: { type: "boolean", default: false },
        force: { type: "boolean", default: false, description: "rollback で手編集を無視する" },
        withDiff: { type: "boolean", default: false },
      },
    },
    async execute(_id: string, params: AnyObj) {
      const cfg = getCfg(api);
      const action = str(params.action) || "dry-run";
      const args = ["--action", action, "--edcb-root", edcbRoot(cfg, params)];
      if (str(params.haasSource)) args.push("--haas-source", str(params.haasSource));
      if (typeof params.haasThreads === "number") args.push("--haas-threads", String(Math.trunc(params.haasThreads)));
      if (params.disableTranscribe === true) args.push("--disable-transcribe");
      if (params.force === true) args.push("--force");
      if (params.withDiff === true) args.push("--with-diff");
      return toToolResult(await runPyJson("video_pipeline_deploy_encoder", "encoder_deploy_cli.py", args));
    },
  });
}

function registerTranscribe(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool({
    name: "video_pipeline_transcribe",
    description:
      "録画を後から文字起こしする (Haas STT、TS が残っていれば放送字幕も)。2手で使う。" +
      "1) apply=false で番組名や放送日で絞り込み → 一覧と plan_id。例: {\"title\":\"ドキュメント72時間\",\"aired_from\":\"2026-11\"}。" +
      "2) apply=true と plan_id で実行 (バックグラウンド)。例: {\"apply\":true,\"plan_id\":\"tp_...\"}。" +
      "進み具合は video_pipeline_status {\"transcribeJobId\":\"tp_...\"}。上限 (合計10時間か50本) を超えると絞り込みを求める。",
    parameters: {
      type: "object",
      additionalProperties: false,
      properties: {
        apply: { type: "boolean", default: false },
        plan_id: { type: "string" },
        title: { type: "string", description: "番組名 (部分一致、表記ゆれ吸収)" },
        aired_from: { type: "string", description: "YYYY-MM または YYYY-MM-DD" },
        aired_to: { type: "string", description: "YYYY-MM または YYYY-MM-DD" },
        episode: { type: "string" },
        broadcaster: { type: "string" },
        path_ids: { type: "array", items: { type: "string" }, minItems: 1 },
        force: { type: "boolean", default: false, description: "既存の文字起こしも作り直す" },
        edcbRoot: { type: "string" },
      },
    },
    async execute(_id: string, params: AnyObj) {
      const cfg = getCfg(api);
      const base = ["--db", String(cfg.db || ""), "--windows-ops-root", String(cfg.windowsOpsRoot || "")];
      if (params.apply === true) {
        if (!str(params.plan_id)) {
          return toToolResult({ ok: false, tool: "video_pipeline_transcribe", error: "plan_id is required with apply=true" });
        }
        const args = ["apply", ...base, "--plan-id", str(params.plan_id), "--edcb-root", edcbRoot(cfg, params)];
        if (params.force === true) args.push("--force");
        return toToolResult(await runPyJson("video_pipeline_transcribe", "transcripts_cli.py", args));
      }
      const args = ["plan", ...base];
      for (const [key, flag] of [["title", "--title"], ["aired_from", "--aired-from"], ["aired_to", "--aired-to"],
        ["episode", "--episode"], ["broadcaster", "--broadcaster"]] as const) {
        if (str(params[key])) args.push(flag, str(params[key]));
      }
      if (Array.isArray(params.path_ids)) args.push("--path-ids-json", JSON.stringify(params.path_ids));
      if (params.force === true) args.push("--force");
      return toToolResult(await runPyJson("video_pipeline_transcribe", "transcripts_cli.py", args));
    },
  });
}

function registerTranscriptSearch(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool({
    name: "video_pipeline_transcript_search",
    description:
      "放送字幕と文字起こしの本文を全文検索し、番組・放送日・時刻・出どころ (字幕/STT) を返す。例: {\"query\":\"ボクシングジム\"}",
    parameters: {
      type: "object",
      additionalProperties: false,
      required: ["query"],
      properties: {
        query: { type: "string", minLength: 1 },
        kind: { type: "string", enum: ["broadcast_caption", "stt"] },
        limit: { type: "integer", minimum: 1, maximum: 200, default: 20 },
      },
    },
    async execute(_id: string, params: AnyObj) {
      const cfg = getCfg(api);
      const args = ["search", "--db", String(cfg.db || ""), "--query", str(params.query)];
      if (str(params.kind)) args.push("--kind", str(params.kind));
      if (typeof params.limit === "number") args.push("--limit", String(Math.trunc(params.limit)));
      return toToolResult(await runPyJson("video_pipeline_transcript_search", "transcripts_cli.py", args));
    },
  });
}

export function registerTranscriptTools(api: PluginApi, getCfg: GetCfgFn) {
  registerDeployEncoder(api, getCfg);
  registerTranscribe(api, getCfg);
  registerTranscriptSearch(api, getCfg);
}
