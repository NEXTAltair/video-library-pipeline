import { parseJsonObject, resolvePythonScript, runCmd, toToolResult } from "./runtime";
import type { AnyObj, PluginApi, GetCfgFn } from "./types";

/** DBバックアップ整理の結果を件数だけに縮める。失敗しても本処理は止めず、結果で分かるようにする。 */
export function backupRotationSummary(r: { ok: boolean; stdout: string; stderr: string }): AnyObj {
  const parsed = parseJsonObject(r.stdout);
  if (r.ok && parsed?.ok === true) {
    return { ok: true, deletedCount: parsed.deleted_count ?? 0, remaining: parsed.remaining ?? null };
  }
  return { ok: false, error: String(parsed?.error || r.stderr || "DB backup rotation failed") };
}

export function registerToolDbBackup(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool(
    {
      name: "video_pipeline_db_backup",
      description: "DB バックアップ管理: backup (スナップショット作成) / list (一覧) / preview (保持理由の分類、読み取り専用) / rotate (未完了runが参照するもの・手動のもの・直近keep件を残して削除)。",
      parameters: {
        type: "object",
        additionalProperties: false,
        properties: {
          action: {
            type: "string",
            enum: ["backup", "list", "preview", "rotate"],
            default: "backup",
            description: "実行するアクション (backup | list | preview | rotate)",
          },
          descriptor: {
            type: "string",
            description: "バックアップ名のサフィックス (action=backup 時のみ有効、例: pre_apply)",
          },
          keep: {
            type: "integer",
            minimum: 1,
            default: 10,
            description: "保持するバックアップ件数 (action=preview/rotate 時のみ有効)",
          },
        },
      },
      async execute(_id: string, params: AnyObj) {
        const cfg = getCfg(api);
        const resolved = resolvePythonScript("backup_mediaops_db.py");
        const action = typeof params.action === "string" ? params.action : "backup";

        const args = [
          "run", "python", resolved.scriptPath,
          "--db", String(cfg.db || ""),
          "--action", action,
        ];

        if (action === "backup" && typeof params.descriptor === "string" && params.descriptor.trim()) {
          args.push("--descriptor", params.descriptor.trim());
        }
        if (action === "rotate" || action === "preview") {
          const keep = typeof params.keep === "number" && Number.isFinite(params.keep) ? Math.trunc(params.keep) : 10;
          args.push("--keep", String(keep), "--ops-root", String(cfg.windowsOpsRoot || ""));
        }

        const r = runCmd("uv", args, resolved.cwd);
        const parsed = parseJsonObject(r.stdout);
        const out: AnyObj = {
          ok: r.ok,
          tool: "video_pipeline_db_backup",
          action,
          exitCode: r.code,
          stdout: r.stdout,
          stderr: r.stderr,
        };
        if (parsed) {
          for (const [k, v] of Object.entries(parsed)) out[k] = v;
        }
        return toToolResult(out);
      },
    }
  );
}

export function registerToolDbRestore(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool(
    {
      name: "video_pipeline_db_restore",
      description: "DB をバックアップからリストアする。リストア前に現在の DB を自動退避。",
      parameters: {
        type: "object",
        additionalProperties: false,
        required: ["backupPath"],
        properties: {
          backupPath: {
            type: "string",
            description: "リストア元のバックアップファイルパス (必須)",
          },
        },
      },
      async execute(_id: string, params: AnyObj) {
        const cfg = getCfg(api);
        const resolved = resolvePythonScript("backup_mediaops_db.py");

        const backupPath = typeof params.backupPath === "string" ? params.backupPath.trim() : "";
        if (!backupPath) {
          return toToolResult({
            ok: false,
            tool: "video_pipeline_db_restore",
            error: "backupPath is required",
          });
        }

        const args = [
          "run", "python", resolved.scriptPath,
          "--db", String(cfg.db || ""),
          "--action", "restore",
          "--backup-path", backupPath,
        ];

        const r = runCmd("uv", args, resolved.cwd);
        const parsed = parseJsonObject(r.stdout);
        const out: AnyObj = {
          ok: r.ok,
          tool: "video_pipeline_db_restore",
          backupPath,
          exitCode: r.code,
          stdout: r.stdout,
          stderr: r.stderr,
        };
        if (parsed) {
          for (const [k, v] of Object.entries(parsed)) out[k] = v;
        }
        return toToolResult(out);
      },
    }
  );
}
