import { describe, expect, it } from "vitest";
import { backupRotationSummary } from "./tool-db-backup";

describe("backupRotationSummary", () => {
  it("reports deleted count and what remains", () => {
    const stdout = JSON.stringify({ ok: true, action: "rotate", deleted_count: 3, remaining: { recent: { count: 10 } } });
    expect(backupRotationSummary({ ok: true, stdout, stderr: "" }))
      .toEqual({ ok: true, deletedCount: 3, remaining: { recent: { count: 10 } } });
  });

  it("surfaces a rotation that did not run", () => {
    const stdout = JSON.stringify({ ok: false, action: "rotate", error: "run manifest is not readable" });
    expect(backupRotationSummary({ ok: false, stdout, stderr: "" }))
      .toEqual({ ok: false, error: "run manifest is not readable" });
    expect(backupRotationSummary({ ok: false, stdout: "", stderr: "boom" })).toEqual({ ok: false, error: "boom" });
  });
});
