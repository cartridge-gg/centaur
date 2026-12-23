import { describe, expect, it } from "vitest";

import { apiClientScopes, invalidWorkflowNames, parseWorkflowNames, workflowNamesOf } from "./api";

describe("API client workflow scopes", () => {
  it("reads one workflow name from each line, comma or space, without duplicates", () => {
    expect(parseWorkflowNames(" nightly_report\nweekly-report, nightly_report  monthly.report\n")).toEqual([
      "nightly_report",
      "weekly-report",
      "monthly.report",
    ]);
    expect(parseWorkflowNames("  \n")).toEqual([]);
  });

  it("refuses a name that the Console API refuses", () => {
    expect(invalidWorkflowNames(["nightly_report", "weekly-report.v2", "a".repeat(128)])).toEqual([]);
    const refused = ["*", "nightly:report", "nightly/report", "rapport_été", "a".repeat(129)];
    expect(invalidWorkflowNames(refused)).toEqual(refused);
  });

  it("sends the session scopes and one workflow scope for each name", () => {
    expect(apiClientScopes(["sessions:read"], ["nightly_report", "weekly_report"])).toEqual([
      "sessions:read",
      "workflows:run:nightly_report",
      "workflows:run:weekly_report",
    ]);
    // A client can have a workflow scope and no session scope.
    expect(apiClientScopes([], ["nightly_report"])).toEqual(["workflows:run:nightly_report"]);
    // An emptied text entry removes each workflow scope.
    expect(apiClientScopes(["sessions:write", "workflows:run:old"], [])).toEqual(["sessions:write"]);
  });

  it("shows the stored workflow scopes as names when the admin edits a client", () => {
    const stored = ["sessions:read", "sessions:write", "workflows:run:nightly_report"];
    expect(workflowNamesOf(stored)).toEqual(["nightly_report"]);
    expect(apiClientScopes(stored, workflowNamesOf(stored))).toEqual(stored);
  });
});
