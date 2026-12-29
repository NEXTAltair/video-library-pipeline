import { describe, expect, it } from "vitest";
import { buildReviewDiagnostics } from "./tool-export-program-yaml";

const row = { path: "B:\\Unwatched\\a.ts", program_title: "番組A", air_date: "2026-11-20", needs_review: false };

describe("buildReviewDiagnostics genre", () => {
  it("counts a missing genre as reviewable but not as a required field", () => {
    const { summary, candidates } = buildReviewDiagnostics([{ ...row, genre: null }]);
    expect(summary.rowsNeedingReview).toBe(1);
    expect(summary.requiredFieldMissingRows).toBe(0);
    expect(candidates[0].reasons).toEqual(["missing_genre"]);
  });

  it("leaves a row with a genre alone", () => {
    expect(buildReviewDiagnostics([{ ...row, genre: "ドラマ" }]).summary.rowsNeedingReview).toBe(0);
  });
});
