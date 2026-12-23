import { zodResolver } from "@hookform/resolvers/zod";
import { useState } from "react";
import { Controller, useForm } from "react-hook-form";
import { Link } from "react-router";
import { z } from "zod";

import { ErrorAlert } from "@/components/alerts";
import { FormSection, TextField } from "@/components/form/fields";
import { applyApiErrors, FormErrorSummary } from "@/components/form/form-errors";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { errorMessage } from "@/lib/api";

import {
  API_CLIENT_SCOPES,
  API_CLIENT_WORKFLOW_SCOPE_PREFIX,
  type ApiClientInput,
  apiClientScopes,
  useRegisteredWorkflows,
  workflowNamesOf,
  workflowOptions,
} from "../api";

const schema = z.object({
  name: z.string().trim().min(1, "can't be blank"),
  principal: z.string().trim(),
  scopes: z.array(z.string()),
  /** The names of the workflows that the client can start. */
  workflows: z.array(z.string()),
});

type Values = z.infer<typeof schema>;
// The API reports each scope error, also one for a workflow scope, on `scopes`.
const FIELDS = ["name", "principal", "scopes"] as const;

interface ApiClientFormProps {
  /** New clients pick an optional default principal; existing ones manage principals on the detail page. */
  mode: "new" | "edit";
  defaults: { name: string; scopes: string[] };
  cancelTo: string;
  onSubmit: (input: ApiClientInput) => Promise<void>;
}

export function ApiClientForm({ mode, defaults, cancelTo, onSubmit }: ApiClientFormProps) {
  // The names that the client has now. They stay in the select, also after an
  // admin clears one, so the admin can select it again before the save.
  const [clientWorkflows] = useState(() => workflowNamesOf(defaults.scopes));
  const form = useForm<Values>({
    resolver: zodResolver(schema),
    defaultValues: {
      name: defaults.name,
      principal: "",
      scopes: defaults.scopes.filter((scope) => !scope.startsWith(API_CLIENT_WORKFLOW_SCOPE_PREFIX)),
      workflows: clientWorkflows,
    },
  });

  // The last submit error, for the summary (the server response only).
  const [error, setError] = useState<unknown>(null);

  const submit = form.handleSubmit(async (values) => {
    setError(null);
    try {
      await onSubmit({
        name: values.name,
        scopes: apiClientScopes(values.scopes, values.workflows),
        ...(mode === "new" && values.principal ? { principal: values.principal } : {}),
      });
    } catch (caught) {
      setError(caught);
      applyApiErrors(form.setError, caught, FIELDS);
    }
  });

  const scopesError = form.formState.errors.scopes?.message;

  return (
    <>
      <FormErrorSummary error={error} subject="API client" />
      <form onSubmit={submit} className="max-w-4xl space-y-6" noValidate>
        <FormSection title="Client">
          <div className="grid gap-5 sm:grid-cols-2">
            <TextField control={form.control} name="name" label="Name *" placeholder="eval-runner" />
            {mode === "new" && (
              <TextField
                className="sm:col-span-2"
                control={form.control}
                name="principal"
                label="Default principal"
                placeholder="prn_… or foreign ID"
                hint="Principal OID or foreign ID. Sessions use it unless they name another attached principal. You can attach more after creating the client."
              />
            )}
          </div>
        </FormSection>

        <FormSection title="Scopes">
          <Controller
            control={form.control}
            name="scopes"
            render={({ field }) => (
              <fieldset className="grid gap-3" aria-describedby="api-client-scopes-hint">
                <legend className="sr-only">Scopes</legend>
                {API_CLIENT_SCOPES.map((scope) => {
                  const id = `api-client-scope-${scope.replace(/[^a-z]/g, "-")}`;
                  return (
                    <div key={scope} className="flex items-center gap-2">
                      <Checkbox
                        id={id}
                        checked={field.value.includes(scope)}
                        onCheckedChange={(checked) =>
                          field.onChange(
                            checked === true
                              ? API_CLIENT_SCOPES.filter((s) => s === scope || field.value.includes(s))
                              : field.value.filter((s) => s !== scope),
                          )
                        }
                      />
                      <label htmlFor={id} className="cursor-pointer text-sm font-medium">
                        {scope}
                      </label>
                    </div>
                  );
                })}
              </fieldset>
            )}
          />
          {scopesError && <p className="mt-1 text-xs text-destructive">{scopesError}</p>}
          <p id="api-client-scopes-hint" className="mt-1 text-xs text-muted-foreground">
            sessions:write creates sessions and starts turns; sessions:read reads session state and events.
          </p>
        </FormSection>

        <FormSection title="Workflows">
          <Controller
            control={form.control}
            name="workflows"
            render={({ field }) => (
              <WorkflowSelect clientWorkflows={clientWorkflows} selected={field.value} onChange={field.onChange} />
            )}
          />
        </FormSection>

        <div className="flex items-center gap-3">
          <Button type="submit" disabled={form.formState.isSubmitting}>
            {mode === "new" ? "Create API client" : "Save API client"}
          </Button>
          <Button asChild variant="secondary">
            <Link to={cancelTo}>Cancel</Link>
          </Button>
        </div>
      </form>
    </>
  );
}

/**
 * The workflows that the client can start: one checkbox for each registered
 * workflow. A name that the client has but that is not registered stays at the
 * start of the list, with a mark. If the registered workflows do not load, the
 * list has only the names of the client, so an admin can remove a name but
 * cannot add one.
 */
function WorkflowSelect({
  clientWorkflows,
  selected,
  onChange,
}: {
  clientWorkflows: string[];
  selected: string[];
  onChange: (names: string[]) => void;
}) {
  const registered = useRegisteredWorkflows();
  const options = workflowOptions(registered.data, [...clientWorkflows, ...selected]);
  const hasUnregistered = options.some((option) => option.registered === false);

  return (
    <>
      {registered.isError && (
        <ErrorAlert className="mb-4">
          <p>
            The list of registered workflows did not load: {errorMessage(registered.error)}. You can remove a workflow
            from this client, but you cannot add one.
          </p>
          <Button type="button" variant="secondary" size="sm" className="mt-2" onClick={() => void registered.refetch()}>
            Try again
          </Button>
        </ErrorAlert>
      )}
      {registered.isPending && (
        <p role="status" className="mb-3 text-sm text-muted-foreground">
          Loading the registered workflows…
        </p>
      )}
      {registered.isSuccess && options.length === 0 && (
        <p className="text-sm text-muted-foreground">No workflow is registered.</p>
      )}
      {options.length > 0 && (
        // The padding keeps the focus ring of a checkbox inside the scroll box.
        <fieldset
          className="-m-1 grid max-h-72 gap-3 overflow-y-auto p-1 sm:grid-cols-2"
          aria-describedby="api-client-workflows-hint"
        >
          <legend className="sr-only">Workflows that the client can start</legend>
          {options.map((option) => {
            const id = `api-client-workflow-${option.name}`;
            return (
              <div key={option.name} className="flex min-w-0 items-center gap-2">
                <Checkbox
                  id={id}
                  checked={selected.includes(option.name)}
                  onCheckedChange={(checked) =>
                    onChange(
                      options
                        .map((other) => other.name)
                        .filter((name) => (name === option.name ? checked === true : selected.includes(name))),
                    )
                  }
                />
                <label htmlFor={id} title={option.name} className="min-w-0 cursor-pointer truncate font-mono text-sm">
                  {option.name}
                </label>
                {option.registered === false && <Badge variant="outline">not registered</Badge>}
              </div>
            );
          })}
        </fieldset>
      )}
      <p id="api-client-workflows-hint" className="mt-3 text-xs text-muted-foreground">
        The client can start the selected workflows and read the runs that it started. It cannot read other runs or use
        other workflow routes.
        {hasUnregistered &&
          " The mark “not registered” means that this deployment has no workflow with that name. To remove the name from the client, clear its checkbox."}
      </p>
    </>
  );
}
