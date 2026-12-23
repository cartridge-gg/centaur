// The workflow select of the API client form: an admin selects from the
// registered workflows, and the form sends each selected name as a scope.
import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

import { apiResponse, mockApi, renderRoute } from "@/test/utils";

import type { ApiClientInput } from "./api";
import { ApiClientForm } from "./sections/ApiClientForm";

const REGISTERED_WORKFLOWS = "GET /api/v1/console/api_clients/workflows";

afterEach(() => {
  vi.unstubAllGlobals();
});

function renderForm(mode: "new" | "edit", scopes: string[]) {
  const onSubmit = vi.fn(async (_input: ApiClientInput) => {});
  renderRoute(
    <ApiClientForm mode={mode} defaults={{ name: "runner", scopes }} cancelTo="/console/api_clients" onSubmit={onSubmit} />,
  );
  const workflow = (name: string) => screen.getByRole("checkbox", { name });
  const save = async () => {
    await userEvent.click(screen.getByRole("button", { name: mode === "new" ? "Create API client" : "Save API client" }));
    await waitFor(() => expect(onSubmit).toHaveBeenCalled());
    const scopes = onSubmit.mock.lastCall?.[0].scopes;
    onSubmit.mockClear();
    return scopes;
  };
  return { workflow, save };
}

describe("the workflow select of the API client form", () => {
  it("sends each selected workflow as a scope", async () => {
    mockApi({ [REGISTERED_WORKFLOWS]: { data: ["nightly_report", "weekly_report"] } });
    const { workflow, save } = renderForm("new", ["sessions:read"]);

    await userEvent.click(await screen.findByRole("checkbox", { name: "weekly_report" }));
    expect(workflow("weekly_report")).toBeChecked();
    expect(workflow("nightly_report")).not.toBeChecked();
    expect(screen.queryByText("not registered")).not.toBeInTheDocument();
    expect(await save()).toEqual(["sessions:read", "workflows:run:weekly_report"]);

    // The scopes follow the order of the list, not the order of the clicks.
    await userEvent.click(workflow("nightly_report"));
    expect(await save()).toEqual(["sessions:read", "workflows:run:nightly_report", "workflows:run:weekly_report"]);
  });

  it("keeps a name that is not registered in the list, with a mark, until the admin removes it", async () => {
    mockApi({ [REGISTERED_WORKFLOWS]: { data: ["nightly_report", "weekly_report"] } });
    const { workflow, save } = renderForm("edit", ["workflows:run:old_report", "workflows:run:nightly_report"]);

    await screen.findByRole("checkbox", { name: "weekly_report" });
    expect(workflow("old_report")).toBeChecked();
    expect(workflow("old_report").parentElement).toHaveTextContent("not registered");
    expect(workflow("nightly_report")).toBeChecked();
    expect(workflow("nightly_report").parentElement).not.toHaveTextContent("not registered");
    expect(workflow("weekly_report")).not.toBeChecked();

    // A save with no change does not drop the name.
    expect(await save()).toEqual(["workflows:run:old_report", "workflows:run:nightly_report"]);

    // The admin removes it. The name stays in the list, so the admin can select it again.
    await userEvent.click(workflow("old_report"));
    expect(workflow("old_report")).not.toBeChecked();
    expect(workflow("old_report").parentElement).toHaveTextContent("not registered");
    expect(await save()).toEqual(["workflows:run:nightly_report"]);
    await userEvent.click(workflow("old_report"));
    expect(await save()).toEqual(["workflows:run:old_report", "workflows:run:nightly_report"]);
  });

  it("says that the list did not load, and then an admin can remove a name but cannot add one", async () => {
    let requests = 0;
    mockApi({
      [REGISTERED_WORKFLOWS]: () => {
        requests += 1;
        return requests === 1
          ? apiResponse(503, { error: { message: "the workflow runtime is not available" } })
          : { data: ["monthly_report", "nightly_report", "weekly_report"] };
      },
    });
    const { workflow, save } = renderForm("edit", [
      "sessions:read",
      "workflows:run:nightly_report",
      "workflows:run:weekly_report",
    ]);

    expect(
      await screen.findByText(/The list of registered workflows did not load: the workflow runtime is not available\./),
    ).toBeInTheDocument();
    // Only the names of the client are in the list, and they have no mark.
    expect(screen.getAllByRole("checkbox").map((checkbox) => checkbox.id)).toEqual([
      "api-client-scope-sessions-read",
      "api-client-scope-sessions-write",
      "api-client-workflow-nightly_report",
      "api-client-workflow-weekly_report",
    ]);
    expect(screen.queryByText("not registered")).not.toBeInTheDocument();
    expect(workflow("nightly_report")).toBeChecked();
    expect(workflow("weekly_report")).toBeChecked();

    await userEvent.click(workflow("weekly_report"));
    expect(await save()).toEqual(["sessions:read", "workflows:run:nightly_report"]);

    // After a new try, the list has the registered workflows.
    await userEvent.click(screen.getByRole("button", { name: "Try again" }));
    expect(await screen.findByRole("checkbox", { name: "monthly_report" })).not.toBeChecked();
    expect(screen.queryByText(/did not load/)).not.toBeInTheDocument();
    expect(workflow("weekly_report")).not.toBeChecked();
    expect(workflow("nightly_report")).toBeChecked();
  });

  it("says so when no workflow is registered", async () => {
    mockApi({ [REGISTERED_WORKFLOWS]: { data: [] } });
    const { save } = renderForm("new", ["sessions:read"]);

    expect(await screen.findByText("No workflow is registered.")).toBeInTheDocument();
    expect(await save()).toEqual(["sessions:read"]);
  });
});
