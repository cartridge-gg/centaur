import { describe, expect, it } from "vitest";

import { apiClientScopes, workflowNamesOf, workflowOptions } from "./api";

describe("API client workflow scopes", () => {
  it("sends the session scopes and one workflow scope for each name", () => {
    expect(apiClientScopes(["sessions:read"], ["nightly_report", "weekly_report"])).toEqual([
      "sessions:read",
      "workflows:run:nightly_report",
      "workflows:run:weekly_report",
    ]);
    // A client can have a workflow scope and no session scope.
    expect(apiClientScopes([], ["nightly_report"])).toEqual(["workflows:run:nightly_report"]);
    // With no selected workflow, each workflow scope goes.
    expect(apiClientScopes(["sessions:write", "workflows:run:old"], [])).toEqual(["sessions:write"]);
  });

  it("shows the stored workflow scopes as names when the admin edits a client", () => {
    const stored = ["sessions:read", "sessions:write", "workflows:run:nightly_report"];
    expect(workflowNamesOf(stored)).toEqual(["nightly_report"]);
    expect(apiClientScopes(stored, workflowNamesOf(stored))).toEqual(stored);
  });
});

describe("the rows of the workflow select", () => {
  it("lists each registered workflow in sorted order", () => {
    expect(workflowOptions(["weekly_report", "nightly_report"], [])).toEqual([
      { name: "nightly_report", registered: true },
      { name: "weekly_report", registered: true },
    ]);
    expect(workflowOptions([], [])).toEqual([]);
  });

  it("keeps a name of the client that is not registered, with a mark, at the start of the list", () => {
    expect(workflowOptions(["nightly_report", "weekly_report"], ["old_report", "nightly_report", "old_report"])).toEqual([
      { name: "old_report", registered: false },
      { name: "nightly_report", registered: true },
      { name: "weekly_report", registered: true },
    ]);
    // With no registered workflow, each name of the client has the mark.
    expect(workflowOptions([], ["nightly_report"])).toEqual([{ name: "nightly_report", registered: false }]);
  });

  it("lists only the names of the client, with no mark, while the registered workflows are not known", () => {
    expect(workflowOptions(undefined, ["weekly_report", "nightly_report"])).toEqual([
      { name: "nightly_report" },
      { name: "weekly_report" },
    ]);
    expect(workflowOptions(undefined, [])).toEqual([]);
  });
});
