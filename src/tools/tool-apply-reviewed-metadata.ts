import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { byProgramGroupFromPath, chooseSourceJsonl, getExtensionRootDir, latestJsonlFile, looksSwallowedProgramTitle, lowerCompact, resolvePythonScript, runCmd, sha256Short, toToolResult, tsCompact, tsCompactMs } from "./runtime";
import { backupRotationSummary } from "./tool-db-backup";
import type { AnyObj, PluginApi, GetCfgFn } from "./types";

const SUBTITLE_SEPARATORS = /[▽▼◇「]/;
export const TITLE_RELATED_REASONS = new Set([
  "needs_review_flagged",
  "program_title_may_include_description",
  "suspicious_program_title",
  "relocate_suspicious_program_title",
  "suspicious_program_title_shortened",
  "relocate_suspicious_program_title_shortened",
  "subtitle_separator_in_program_title",
  "relocate_subtitle_separator_in_program_title",
]);

function isRawExtractOutputJsonl(p: string): boolean {
  const base = path.basename(p);
  return /^llm_filename_extract_output_\d{4}_\d{4}\.jsonl$/i.test(base);
}

function inferBaselineExtractOutputPath(reviewedPath: string): string | null {
  const base = path.basename(reviewedPath);
  const m = base.match(/^(llm_filename_extract_output_\d{4}_\d{4})_reviewed_[0-9_]+\.jsonl$/i);
  if (!m) return null;
  return path.join(path.dirname(reviewedPath), `${m[1]}.jsonl`);
}

function stripReviewAuditFields(row: AnyObj): AnyObj {
  const out: AnyObj = { ...row };
  delete out.human_reviewed;
  delete out.human_reviewed_at;
  delete out.human_reviewed_by;
  delete out.review_acceptance;
  delete out.review_accepted_at;
  delete out.human_confirmation;
  return out;
}

function stableStringify(v: unknown): string {
  if (v === null || typeof v !== "object") return JSON.stringify(v);
  if (Array.isArray(v)) return `[${v.map((x) => stableStringify(x)).join(",")}]`;
  const obj = v as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${stableStringify(obj[k])}`).join(",")}}`;
}

function looksSwallowedProgramTitleInRow(row: AnyObj): boolean {
  const programTitle = typeof row.program_title === "string" ? row.program_title : "";
  const folderTitle = byProgramGroupFromPath(typeof row.path === "string" ? row.path : undefined);
  if (!folderTitle) return false;
  return looksSwallowedProgramTitle(programTitle, folderTitle);
}

function looksShortenedProgramTitleInRow(row: AnyObj): boolean {
  const programTitle = typeof row.program_title === "string" ? row.program_title.trim() : "";
  const folderTitle = byProgramGroupFromPath(typeof row.path === "string" ? row.path : undefined);
  if (!programTitle || !folderTitle) return false;
  const programNorm = lowerCompact(programTitle);
  const folderNorm = lowerCompact(folderTitle);
  if (!programNorm || !folderNorm || programNorm === folderNorm) return false;
  return folderNorm.startsWith(programNorm) && folderNorm.length >= programNorm.length + 3;
}

export function hasOnlyTitleRelatedReviewReasons(reasonValue: unknown): boolean {
  const parts = String(reasonValue || "")
    .split(",")
    .map((part) => part.trim())
    .filter(Boolean);
  return parts.every((part) => TITLE_RELATED_REASONS.has(part));
}

export function hasSuspiciousProgramTitleInRow(row: AnyObj): boolean {
  const programTitle = typeof row.program_title === "string" ? row.program_title : "";
  return SUBTITLE_SEPARATORS.test(programTitle)
    || looksSwallowedProgramTitleInRow(row)
    || looksShortenedProgramTitleInRow(row);
}

function readComparableRows(sourcePath: string): { rows: AnyObj[]; parseErrors: number } {
  const out: AnyObj[] = [];
  let parseErrors = 0;
  const lines = fs.readFileSync(sourcePath, "utf-8").split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    const raw = i === 0 ? lines[i].replace(/^\uFEFF/, "") : lines[i];
    const s = raw.trim();
    if (!s) continue;
    try {
      const obj = JSON.parse(s);
      if (!obj || typeof obj !== "object" || Array.isArray(obj)) continue;
      if ("_meta" in obj) continue;
      out.push(stripReviewAuditFields(obj as AnyObj));
    } catch {
      parseErrors += 1;
    }
  }
  return { rows: out, parseErrors };
}

function summarizeReviewRisk(rows: AnyObj[]): {
  rows: number;
  needsReviewRows: number;
  suspiciousProgramTitleRows: number;
} {
  let needsReviewRows = 0;
  let suspiciousProgramTitleRows = 0;
  for (const row of rows) {
    if (row && row.needs_review === true) needsReviewRows += 1;
    if (hasSuspiciousProgramTitleInRow(row)) suspiciousProgramTitleRows += 1;
  }
  return { rows: rows.length, needsReviewRows, suspiciousProgramTitleRows };
}

function compareReviewContent(editedPath: string, baselinePath: string): {
  comparable: boolean;
  changedRowsCount: number;
  changedFieldsCountEstimate: number;
  baselineRows: number;
  editedRows: number;
  parseErrors: number;
} {
  const base = readComparableRows(baselinePath);
  const edited = readComparableRows(editedPath);
  if (base.parseErrors || edited.parseErrors) {
    return {
      comparable: false,
      changedRowsCount: 0,
      changedFieldsCountEstimate: 0,
      baselineRows: base.rows.length,
      editedRows: edited.rows.length,
      parseErrors: base.parseErrors + edited.parseErrors,
    };
  }
  const n = Math.max(base.rows.length, edited.rows.length);
  let changedRowsCount = 0;
  let changedFieldsCountEstimate = 0;
  for (let i = 0; i < n; i++) {
    const a = i < base.rows.length ? stableStringify(base.rows[i]) : "__MISSING__";
    const b = i < edited.rows.length ? stableStringify(edited.rows[i]) : "__MISSING__";
    if (a !== b) {
      changedRowsCount += 1;
      changedFieldsCountEstimate += 1;
    }
  }
  return {
    comparable: true,
    changedRowsCount,
    changedFieldsCountEstimate,
    baselineRows: base.rows.length,
    editedRows: edited.rows.length,
    parseErrors: 0,
  };
}

export function stampAcceptance(row: AnyObj, human: boolean, by?: string, evidence?: string) {
  if (human && (!by?.trim() || !evidence?.trim())) throw new Error("Human confirmation requires identity and evidence");
  delete row.human_reviewed_at;
  delete row.human_reviewed_by;
  delete row.human_confirmation;
  row.human_reviewed = human;
  row.review_acceptance = human ? "human_confirmed" : "agent_accepted";
  row.review_accepted_at = new Date().toISOString();
  if (human) {
    row.human_reviewed_at = row.review_accepted_at;
    row.human_reviewed_by = by;
    row.human_confirmation = { confirmed_by: by, evidence };
  }
}

function stampReviewedRows(
  sourcePath: string,
  markHumanReviewed: boolean,
  reviewedBy: string | undefined,
  humanEvidence?: string,
): { rows: AnyObj[]; parseErrors: number } {
  const out: AnyObj[] = [];
  let parseErrors = 0;
  const lines = fs.readFileSync(sourcePath, "utf-8").split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    const raw = i === 0 ? lines[i].replace(/^\uFEFF/, "") : lines[i];
    const s = raw.trim();
    if (!s) continue;
    try {
      const obj = JSON.parse(s);
      if (!obj || typeof obj !== "object" || Array.isArray(obj)) continue;
      if ("_meta" in obj) continue;
      const row: AnyObj = { ...obj };
      stampAcceptance(row, markHumanReviewed, reviewedBy, humanEvidence);
      out.push(row);
    } catch {
      parseErrors += 1;
    }
  }
  return { rows: out, parseErrors };
}

function writeJsonlRows(target: string, rows: AnyObj[]) {
  const body = rows.map((r) => JSON.stringify(r)).join("\n");
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.writeFileSync(target, `${body}${rows.length > 0 ? "\n" : ""}`, "utf-8");
}

function isYamlPath(p: string): boolean {
  return /\.(ya?ml)$/i.test(path.basename(p));
}

function parseJsonStringLiteral(s: string): string {
  try {
    const v = JSON.parse(s);
    return typeof v === "string" ? v : "";
  } catch {
    return "";
  }
}

type YamlCohort = {
  sourceJsonlSha256?: string;
  pathIdCount?: number;
  pathIdSetHash?: string;
};

function parseAliasMappingsFromYaml(yamlPath: string): {
  sourceJsonlPath?: string;
  aliasToCanonical: Map<string, string>;
  cohort?: YamlCohort;
} {
  const lines = fs.readFileSync(yamlPath, "utf-8").split(/\r?\n/);
  const aliasToCanonical = new Map<string, string>();
  let sourceJsonlPath: string | undefined;
  let currentCanonical = "";
  let inAliases = false;
  let inCohort = false;
  const cohort: YamlCohort = {};

  for (const line of lines) {
    const sourceMatch = line.match(/^source_jsonl:\s*(".*")\s*$/);
    if (sourceMatch) {
      const p = parseJsonStringLiteral(sourceMatch[1]);
      sourceJsonlPath = p || sourceJsonlPath;
      inCohort = false;
      continue;
    }

    if (/^cohort:\s*$/.test(line)) {
      inCohort = true;
      continue;
    }
    if (inCohort) {
      const sha256Match = line.match(/^\s+source_jsonl_sha256:\s*(".*")\s*$/);
      if (sha256Match) { cohort.sourceJsonlSha256 = parseJsonStringLiteral(sha256Match[1]); continue; }
      const pidCountMatch = line.match(/^\s+path_id_count:\s*(\d+)\s*$/);
      if (pidCountMatch) { cohort.pathIdCount = Number(pidCountMatch[1]); continue; }
      const pidHashMatch = line.match(/^\s+path_id_set_hash:\s*(".*")\s*$/);
      if (pidHashMatch) { cohort.pathIdSetHash = parseJsonStringLiteral(pidHashMatch[1]); continue; }
      if (/^\S/.test(line)) inCohort = false;
    }

    const canonicalMatch = line.match(/^\s*-\s+canonical_title:\s*(".*")\s*$/);
    if (canonicalMatch) {
      const canonical = parseJsonStringLiteral(canonicalMatch[1]).trim();
      currentCanonical = canonical;
      inAliases = false;
      if (canonical) aliasToCanonical.set(lowerCompact(canonical), canonical);
      continue;
    }

    if (/^\s+aliases:\s*$/.test(line)) {
      inAliases = true;
      continue;
    }

    const aliasMatch = line.match(/^\s+-\s+(".*")\s*$/);
    if (inAliases && currentCanonical && aliasMatch) {
      const alias = parseJsonStringLiteral(aliasMatch[1]).trim();
      if (alias) aliasToCanonical.set(lowerCompact(alias), currentCanonical);
      continue;
    }

    if (/^\S/.test(line)) {
      inAliases = false;
      currentCanonical = "";
    }
  }

  const hasCohort = cohort.sourceJsonlSha256 || cohort.pathIdCount != null || cohort.pathIdSetHash;
  return { sourceJsonlPath, aliasToCanonical, cohort: hasCohort ? cohort : undefined };
}

export function applyYamlReviewToRows(rows: AnyObj[], aliasToCanonical: Map<string, string>): {
  editedRows: AnyObj[];
  changedRowsCount: number;
  retitledRowsCount: number;
  reviewClearedRowsCount: number;
  staleReviewFlagsClearedWithoutRetitle: number;
} {
  // canonical titles の逆引きリストを構築 (prefix マッチ用)
  const canonicalSet = new Set(aliasToCanonical.values());
  const canonicalByNorm: Array<[string, string]> = [];
  for (const ct of canonicalSet) {
    canonicalByNorm.push([lowerCompact(ct), ct]);
  }
  // 長い順にソート → 最長一致を保証
  canonicalByNorm.sort((a, b) => b[0].length - a[0].length);

  const editedRows: AnyObj[] = [];
  let changedRowsCount = 0;
  let retitledRowsCount = 0;
  let reviewClearedRowsCount = 0;
  let staleReviewFlagsClearedWithoutRetitle = 0;
  for (const row of rows) {
    const next: AnyObj = { ...row };
    let changed = false;
    let retitled = false;
    const beforeTitle = typeof row.program_title === "string" ? row.program_title.trim() : "";
    let canonical = beforeTitle ? aliasToCanonical.get(lowerCompact(beforeTitle)) : undefined;

    // Prefix fallback: exact match がない場合、canonical_title の最長 prefix マッチを試行
    if (!canonical && beforeTitle) {
      const titleNorm = lowerCompact(beforeTitle);
      for (const [ctNorm, ct] of canonicalByNorm) {
        if (titleNorm.startsWith(ctNorm) && titleNorm.length >= ctNorm.length + 8) {
          canonical = ct;
          break; // 最長一致 (ソート済み)
        }
      }
    }

    if (canonical && canonical !== beforeTitle) {
      next.program_title = canonical;
      retitledRowsCount += 1;
      retitled = true;
      changed = true;
    }
    // canonical title が確認でき、タイトル系理由だけが残っていて、
    // 現在の program_title が安全になった場合のみ needs_review を解除する。
    if (canonical && next.needs_review === true && hasOnlyTitleRelatedReviewReasons(next.needs_review_reason)) {
      if (!hasSuspiciousProgramTitleInRow(next)) {
        next.needs_review = false;
        next.needs_review_reason = "";
        reviewClearedRowsCount += 1;
        if (!retitled) staleReviewFlagsClearedWithoutRetitle += 1;
        changed = true;
      }
    }
    if (changed) changedRowsCount += 1;
    editedRows.push(next);
  }
  return {
    editedRows,
    changedRowsCount,
    retitledRowsCount,
    reviewClearedRowsCount,
    staleReviewFlagsClearedWithoutRetitle,
  };
}

export function registerToolApplyReviewedMetadata(api: PluginApi, getCfg: GetCfgFn) {
  api.registerTool(
    {
      name: "video_pipeline_apply_reviewed_metadata",
      description:
        "Apply reviewed extracted metadata as agent-accepted by default; human confirmation requires explicit evidence. " +
        "Pass sourceYamlPath (preferred, from video_pipeline_export_program_yaml) or sourceJsonlPath (legacy). " +
        "If video_pipeline_apply_llm_extract_output returned needsReviewFlagRows=0, do NOT call this tool — records are already in DB; proceed to video_pipeline_relocate_existing_files instead. " +
        "When no content changes are detected and no review-risk rows exist (needsReviewRows=0, suspiciousProgramTitleRows=0), the tool auto-allows without requiring allowNoContentChanges=true.",
      parameters: {
        type: "object",
        additionalProperties: false,
        properties: {
          sourceJsonlPath: { type: "string", description: "Path to the reviewed extraction JSONL. If omitted, sourceYamlPath can be used instead." },
          sourceYamlPath: { type: "string", description: "Path to the reviewed YAML generated by video_pipeline_export_program_yaml." },
          markHumanReviewed: { type: "boolean", default: false, description: "Only true after actual human confirmation, with reviewedBy and humanEvidence." },
          allowNoContentChanges: { type: "boolean", default: false },
          reviewedBy: { type: "string" },
          humanEvidence: { type: "string", description: "Original human confirmation reference; never inferred from agent review." },
          source: { type: "string", description: "Optional matching provenance source: agent_accepted or human_reviewed." },
        },
      },
      async execute(_id: string, params: AnyObj) {
        const cfg = getCfg(api);
        const hostRoot = String(cfg.windowsOpsRoot || "/tmp").replace(/\/+$/, "");
        const llmDir = path.join(hostRoot, "llm");
        const resolved = resolvePythonScript("upsert_path_metadata_jsonl.py");
        const franchiseRulesPath = path.join(getExtensionRootDir(), "rules", "franchise_rules.yaml");
        const explicitYamlPath = typeof params.sourceYamlPath === "string" ? params.sourceYamlPath.trim() : "";
        // YAML パスが指定された場合は chooseSourceJsonl を経由せず直接使う
        let source: { ok: boolean; path?: string; error?: string };
        if (explicitYamlPath) {
          if (!fs.existsSync(explicitYamlPath)) {
            source = { ok: false, error: `sourceYamlPath not found: ${explicitYamlPath}` };
          } else {
            source = { ok: true, path: explicitYamlPath };
          }
        } else {
          source = chooseSourceJsonl(llmDir, typeof params.sourceJsonlPath === "string" ? params.sourceJsonlPath : undefined);
        }
        if (!source.ok || !source.path) {
          return toToolResult({
            ok: false,
            tool: "video_pipeline_apply_reviewed_metadata",
            error: source.error ?? "failed to resolve source",
            llmDir,
          });
        }

        const markHumanReviewed = params.markHumanReviewed === true;
        const humanEvidence = typeof params.humanEvidence === "string" ? params.humanEvidence.trim() : "";
        const allowNoContentChanges = params.allowNoContentChanges === true;
        const reviewedBy = typeof params.reviewedBy === "string" && params.reviewedBy.trim() ? params.reviewedBy.trim() : undefined;

        if (markHumanReviewed && (!reviewedBy || !humanEvidence)) {
          return toToolResult({ ok: false, error: "Actual human confirmation requires reviewedBy and humanEvidence" });
        }
        const acceptedSource = markHumanReviewed ? "human_reviewed" : "agent_accepted";
        if (params.source && params.source !== acceptedSource) {
          return toToolResult({ ok: false, error: "source must match review provenance" });
        }

        const sourceBase = path.basename(source.path);
        const sourceIsYaml = explicitYamlPath ? true : isYamlPath(source.path);

        let effectiveSourceJsonlPath = source.path;
        let yamlDerived: ReturnType<typeof applyYamlReviewToRows> | null = null;
        let yamlAliasCount = 0;
        let yamlCohort: YamlCohort | undefined;
        let sourceJsonlDrifted = false;
        let currentSourceJsonlSha256: string | undefined;
        let currentPathIdSetHash: string | undefined;
        if (sourceIsYaml) {
          const yamlParsed = parseAliasMappingsFromYaml(source.path);
          yamlAliasCount = yamlParsed.aliasToCanonical.size;
          yamlCohort = yamlParsed.cohort;
          if (!yamlParsed.sourceJsonlPath || !fs.existsSync(yamlParsed.sourceJsonlPath)) {
            return toToolResult({
              ok: false,
              tool: "video_pipeline_apply_reviewed_metadata",
              error: "reviewed YAML must include an existing source_jsonl path",
              sourceYamlPath: source.path,
              sourceJsonlPath: yamlParsed.sourceJsonlPath ?? null,
            });
          }
          effectiveSourceJsonlPath = yamlParsed.sourceJsonlPath;

          // Drift detection: compare current source JSONL hash against YAML export time
          const currentContent = fs.readFileSync(effectiveSourceJsonlPath, "utf-8");
          currentSourceJsonlSha256 = sha256Short(currentContent);
          if (yamlCohort?.sourceJsonlSha256 && currentSourceJsonlSha256 !== yamlCohort.sourceJsonlSha256) {
            sourceJsonlDrifted = true;
          }

          const baseRows = readComparableRows(effectiveSourceJsonlPath);
          yamlDerived = applyYamlReviewToRows(baseRows.rows, yamlParsed.aliasToCanonical);

          // Compute current path_id set hash for cohort verification
          const currentPathIds = baseRows.rows
            .map((r) => (typeof r.path_id === "string" ? r.path_id : ""))
            .filter(Boolean)
            .sort();
          currentPathIdSetHash = sha256Short(currentPathIds.join("\n"));
        }

        const sourceLooksRawExtractionOutput = isRawExtractOutputJsonl(effectiveSourceJsonlPath);
        const reviewBaselinePath = inferBaselineExtractOutputPath(effectiveSourceJsonlPath);
        const reviewBaselineExists = reviewBaselinePath ? fs.existsSync(reviewBaselinePath) : false;
        const diff =
          reviewBaselinePath && reviewBaselineExists ? compareReviewContent(effectiveSourceJsonlPath, reviewBaselinePath) : null;
        const sourceComparable = sourceIsYaml && yamlDerived
          ? { rows: yamlDerived.editedRows, parseErrors: 0 }
          : readComparableRows(effectiveSourceJsonlPath);
        const reviewRiskSummary = summarizeReviewRisk(sourceComparable.rows);

        // Gate 1: raw 抽出ファイルは allowNoContentChanges でもバイパス不可
        // YAML フローでは source_jsonl が生抽出ファイルを指すのが正常なのでスキップ
        if (sourceLooksRawExtractionOutput && !sourceIsYaml) {
          return toToolResult({
            ok: false,
            tool: "video_pipeline_apply_reviewed_metadata",
            error: "refusing to accept raw extraction output as reviewed; this check cannot be bypassed",
            sourceJsonlPath: effectiveSourceJsonlPath,
            sourceBaseName: sourceBase,
            sourceLooksRawExtractionOutput: true,
            hint: "Use sourceYamlPath parameter instead of sourceJsonlPath. Pass the YAML file path from video_pipeline_export_program_yaml. The tool will read the YAML's alias mappings and apply them to the source JSONL automatically. Do NOT copy or rename JSONL files.",
          });
        }

        // Gate 2: 変更なしチェック (allowNoContentChanges で合法的にバイパス可能)
        // YAML フローでは yamlDerived の変更数で判定
        const effectiveChangedRows = sourceIsYaml && yamlDerived ? yamlDerived.changedRowsCount : (diff?.comparable ? diff.changedRowsCount : null);
        // 変更 0 件かつリスク行 0 件なら「本当に修正不要」→ 自動パス
        const noRiskRows = reviewRiskSummary.needsReviewRows === 0 && reviewRiskSummary.suspiciousProgramTitleRows === 0;
        if (!allowNoContentChanges && !noRiskRows) {
          if (effectiveChangedRows === 0) {
            // Determine why no changes were detected for diagnostic clarity
            let noChangeDetail: string | undefined;
            if (sourceIsYaml && sourceJsonlDrifted) {
              noChangeDetail = "source_rewritten_after_yaml_export: The source JSONL was modified after this YAML was exported. Titles may already match the YAML aliases due to re-extraction with updated hints.";
            } else if (sourceIsYaml && yamlAliasCount === 0) {
              noChangeDetail = "no_alias_mappings_in_yaml: The YAML file contains no alias mappings.";
            } else if (sourceIsYaml && yamlDerived && yamlDerived.retitledRowsCount === 0 && yamlAliasCount > 0) {
              noChangeDetail = "aliases_already_materialized_in_source: All YAML aliases already match current source JSONL titles — no retitling needed.";
            }
            return toToolResult({
              ok: false,
              tool: "video_pipeline_apply_reviewed_metadata",
              error:
                "no content edits detected between reviewed JSONL and its baseline extraction output; refusing review acceptance without explicit override",
              sourceJsonlPath: effectiveSourceJsonlPath,
              reviewBaselinePath,
              reviewBaselineExists,
              sourceLooksRawExtractionOutput: false,
              reviewDiff: diff,
              reviewRiskSummary,
              sourceJsonlDrifted,
              noChangeDetail,
              hint: sourceJsonlDrifted
                ? "Source JSONL was rewritten since YAML export. If titles are already correct, set allowNoContentChanges=true to accept."
                : "Review-risk rows remain but no edits were made. Fix the flagged rows first, or set allowNoContentChanges=true if intentionally accepting all rows unchanged.",
            });
          }
        }
        if (
          allowNoContentChanges &&
          (reviewRiskSummary.suspiciousProgramTitleRows > 0 || reviewRiskSummary.needsReviewRows > 0)
        ) {
          return toToolResult({
            ok: false,
            tool: "video_pipeline_apply_reviewed_metadata",
            error:
              "allowNoContentChanges=true is not permitted while review-risk rows remain (suspicious program_title and/or needs_review=true present)",
            sourceJsonlPath: effectiveSourceJsonlPath,
            sourceBaseName: sourceBase,
            sourceLooksRawExtractionOutput,
            reviewBaselinePath,
            reviewBaselineExists,
            reviewDiff: diff,
            reviewRiskSummary,
            hint:
              "Edit the reviewed JSONL first (program_title / needs_review fields), then re-run without allowNoContentChanges. This override is only for true no-change approvals with no remaining review-risk rows.",
          });
        }

        const stamped = sourceIsYaml && yamlDerived
          ? {
            rows: sourceComparable.rows.map((row) => {
              const next: AnyObj = { ...row };
              stampAcceptance(next, markHumanReviewed, reviewedBy, humanEvidence);
              return next;
            }),
            parseErrors: 0,
          }
          : stampReviewedRows(effectiveSourceJsonlPath, markHumanReviewed, reviewedBy, humanEvidence);
        if (stamped.rows.length === 0) {
          return toToolResult({
            ok: false,
            tool: "video_pipeline_apply_reviewed_metadata",
            error: "no valid metadata rows found in source jsonl",
            sourceJsonlPath: effectiveSourceJsonlPath,
            parseErrors: stamped.parseErrors,
          });
        }

        const outputStampedJsonlPath = path.join(os.tmpdir(), `video_pipeline_apply_reviewed_${tsCompactMs()}_${process.pid}.jsonl`);
        writeJsonlRows(outputStampedJsonlPath, stamped.rows);

        // --- auto backup before DB write ---
        const backupResolved = resolvePythonScript("backup_mediaops_db.py");
        const backupResult = runCmd("uv", [
          "run", "python", backupResolved.scriptPath,
          "--db", String(cfg.db || ""),
          "--action", "backup",
          "--descriptor", "pre_apply_reviewed_metadata",
        ], backupResolved.cwd);
        if (backupResult.code !== 0) {
          return toToolResult({
            ok: false,
            tool: "video_pipeline_apply_reviewed_metadata",
            error: "pre-apply DB backup failed; aborting to protect data",
            backupStderr: backupResult.stderr,
          });
        }
        // auto rotate after successful backup
        const backupRotation = backupRotationSummary(runCmd("uv", [
          "run", "python", backupResolved.scriptPath,
          "--db", String(cfg.db || ""),
          "--action", "rotate",
          "--keep", "10",
          "--ops-root", String(cfg.windowsOpsRoot || ""),
        ], backupResolved.cwd));

        const upsertArgs = [
          "run",
          "python",
          resolved.scriptPath,
          "--db",
          String(cfg.db || ""),
          "--in",
          outputStampedJsonlPath,
          "--source",
          acceptedSource,
          "--franchise-rules",
          franchiseRulesPath,
        ];
        const r = runCmd("uv", upsertArgs, resolved.cwd);
        try {
          fs.unlinkSync(outputStampedJsonlPath);
        } catch {
          // best effort cleanup for temp file
        }

        // --- auto archive after successful DB write ---
        const archivedFiles: string[] = [];
        if (r.ok) {
          const archiveDir = path.join(llmDir, "archive");
          const toArchive: string[] = [];
          // YAML ファイル
          if (sourceIsYaml && source.path) toArchive.push(source.path);
          // 抽出出力 JSONL
          if (effectiveSourceJsonlPath && fs.existsSync(effectiveSourceJsonlPath)) {
            toArchive.push(effectiveSourceJsonlPath);
          }
          // 対応する入力 JSONL (_output_ → _input_)
          const inputJsonlPath = effectiveSourceJsonlPath.replace(/_output_/g, "_input_");
          if (inputJsonlPath !== effectiveSourceJsonlPath && fs.existsSync(inputJsonlPath)) {
            toArchive.push(inputJsonlPath);
          }
          if (toArchive.length > 0) {
            try {
              fs.mkdirSync(archiveDir, { recursive: true });
              for (const src of toArchive) {
                if (!fs.existsSync(src)) continue;
                const dst = path.join(archiveDir, path.basename(src));
                fs.renameSync(src, dst);
                archivedFiles.push(path.basename(src));
              }
            } catch {
              // archive failure is non-fatal
            }
          }
        }

        // --- Detailed no-op reason classification ---
        const effectiveChangedFinal = sourceIsYaml && yamlDerived ? yamlDerived.changedRowsCount : (diff?.comparable ? diff.changedRowsCount : null);
        let noChangeReason: string | null = null;
        if (effectiveChangedFinal === 0 && sourceIsYaml) {
          if (sourceJsonlDrifted) {
            noChangeReason = "source_rewritten_after_yaml_export";
          } else if (yamlAliasCount === 0) {
            noChangeReason = "no_alias_mappings_in_yaml";
          } else if (yamlDerived && yamlDerived.retitledRowsCount === 0 && yamlAliasCount > 0) {
            noChangeReason = "aliases_already_materialized_in_source";
          } else {
            noChangeReason = "no_matching_aliases_found";
          }
        }
        // Stale review flag warning (even when changes > 0)
        const staleReviewFlagsDetected = reviewRiskSummary.needsReviewRows > 0 && effectiveChangedFinal === 0;

        // --- Cohort summary for traceability ---
        const cohortSummary = sourceIsYaml ? {
          sourceYamlPath: source.path,
          sourceJsonlPath: effectiveSourceJsonlPath,
          yamlCohort: yamlCohort ?? null,
          currentSourceJsonlSha256: currentSourceJsonlSha256 ?? null,
          currentPathIdSetHash: currentPathIdSetHash ?? null,
          sourceJsonlDrifted,
          pathIdSetDrifted: yamlCohort?.pathIdSetHash && currentPathIdSetHash
            ? yamlCohort.pathIdSetHash !== currentPathIdSetHash
            : null,
          retitledRowsCount: yamlDerived?.retitledRowsCount ?? 0,
          reviewClearedRowsCount: yamlDerived?.reviewClearedRowsCount ?? 0,
          staleReviewFlagsClearedWithoutRetitle: yamlDerived?.staleReviewFlagsClearedWithoutRetitle ?? 0,
        } : null;

        // --- Write review manifest for downstream cohort tracking ---
        let reviewManifestPath: string | null = null;
        if (r.ok && sourceIsYaml && yamlDerived) {
          const manifestPathIds = sourceComparable.rows
            .map((row) => (typeof row.path_id === "string" ? row.path_id : ""))
            .filter(Boolean);
          if (manifestPathIds.length > 0) {
            const manifest = {
              generated_at: new Date().toISOString(),
              source_yaml_path: source.path,
              source_jsonl_path: effectiveSourceJsonlPath,
              path_ids: manifestPathIds,
              path_id_count: manifestPathIds.length,
              retitled_count: yamlDerived.retitledRowsCount,
              review_cleared_count: yamlDerived.reviewClearedRowsCount,
              changed_rows_count: yamlDerived.changedRowsCount,
              cohort_hash: currentPathIdSetHash ?? null,
            };
            try {
              reviewManifestPath = path.join(llmDir, `review_manifest_${tsCompactMs()}.json`);
              fs.mkdirSync(path.dirname(reviewManifestPath), { recursive: true });
              fs.writeFileSync(reviewManifestPath, JSON.stringify(manifest, null, 2), "utf-8");
            } catch {
              reviewManifestPath = null;
            }
          }
        }

        // --- followUpToolCalls: route to next stage based on cohort origin ---
        const followUpToolCalls: AnyObj[] = [];
        if (r.ok) {
          const sourceRootNorm = String(cfg.sourceRoot || "").replace(/[\\/]+$/, "").toLowerCase();
          const destRootNorm = String(cfg.destRoot || "").replace(/[\\/]+$/, "").toLowerCase();
          const samplePaths = sourceComparable.rows
            .slice(0, 10)
            .map((row) => (typeof row.path === "string" ? row.path.toLowerCase() : ""))
            .filter(Boolean);
          const isUnwatchedCohort = sourceRootNorm && samplePaths.some((p) => p.startsWith(sourceRootNorm));
          const isLibraryCohort = destRootNorm && samplePaths.some((p) => p.startsWith(destRootNorm));

          if (isUnwatchedCohort) {
            followUpToolCalls.push({
              tool: "video_pipeline_analyze_and_move_videos",
              reason: "reviewed_unwatched_cohort_ready_for_move",
              params: { apply: false },
            });
          } else if (isLibraryCohort) {
            followUpToolCalls.push({
              tool: "video_pipeline_relocate_existing_files",
              reason: "reviewed_library_cohort_ready_for_relocate",
              params: { apply: false },
            });
          }
        }

        return toToolResult({
          ok: r.ok,
          backupRotation,
          tool: "video_pipeline_apply_reviewed_metadata",
          scriptSource: resolved.source,
          scriptPath: resolved.scriptPath,
          exitCode: r.code,
          stdout: r.stdout,
          stderr: r.stderr,
          sourceJsonlPath: effectiveSourceJsonlPath,
          sourceYamlPath: sourceIsYaml ? source.path : null,
          outputStampedJsonlPath: null,
          rows: stamped.rows.length,
          parseErrors: stamped.parseErrors,
          markHumanReviewed,
          allowNoContentChanges,
          reviewedBy: reviewedBy ?? null,
          sourceBaseName: sourceBase,
          sourceIsYaml,
          yamlAliasCount,
          yamlReviewApplied: yamlDerived,
          staleReviewFlagsClearedWithoutRetitle: yamlDerived?.staleReviewFlagsClearedWithoutRetitle ?? 0,
          sourceLooksRawExtractionOutput,
          reviewBaselinePath,
          reviewBaselineExists,
          reviewDiff: diff,
          reviewRiskSummary,
          sourceParseErrors: sourceComparable.parseErrors,
          archivedFiles,
          // Cohort & drift diagnostics
          noChangeReason,
          sourceJsonlDrifted,
          staleReviewFlagsDetected,
          cohortSummary,
          reviewManifestPath,
          // Next step routing
          followUpToolCalls: followUpToolCalls.length > 0 ? followUpToolCalls : [],
          hasFollowUpToolCalls: followUpToolCalls.length > 0,
          nextStep: r.ok
            ? followUpToolCalls.length > 0
              ? `Review metadata applied. ${yamlDerived?.changedRowsCount ?? 0} rows changed, ${yamlDerived?.retitledRowsCount ?? 0} retitled, ${yamlDerived?.reviewClearedRowsCount ?? 0} review flags cleared. ` +
                `Proceed with followUpToolCalls. ` +
                (sourceJsonlDrifted ? "WARNING: Source JSONL was rewritten since YAML export — review results may differ from expectations. " : "") +
                (reviewManifestPath ? `Review manifest: ${reviewManifestPath}` : "")
              : `Review metadata applied. ${yamlDerived?.changedRowsCount ?? 0} rows changed. No follow-up action needed.` +
                (noChangeReason ? ` (noChangeReason: ${noChangeReason})` : "")
            : undefined,
        });
      },
    }
  );
}
