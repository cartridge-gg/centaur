from __future__ import annotations

import dataclasses
import datetime as dt
import inspect
import json
import re
import uuid
from contextvars import ContextVar
from typing import Any, Literal

from api.app import WorkflowToolManager, WorkflowTools, bind_context_rpc, reset_context_rpc


class _CallScope:
    """Names the keyed calls made in one place: a step's body, or the handler
    outside any step. A call's name is the place and the call's position there."""

    def __init__(self, place: str) -> None:
        self._place = place
        self._calls = 0

    def next_key(self) -> str:
        self._calls += 1
        return f"{self._place}:{self._calls}"


# The scope of the step whose body is running. A task started in the body
# inherits it; a nested step replaces it for its own body.
_STEP_CALLS: ContextVar[_CallScope | None] = ContextVar("centaur_workflow_step_calls", default=None)


@dataclasses.dataclass
class Delivery:
    channel: str = ""
    thread_ts: str = ""
    mode: str = ""
    metadata: dict[str, Any] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(frozen=True)
class Button:
    label: str
    style: Literal["primary", "danger"] | None = None


@dataclasses.dataclass(frozen=True)
class ButtonClick:
    """Slack click identity supplied by the verified ingress. `id` identifies the button group."""

    id: str
    action: str
    user_id: str
    team_id: str
    channel_id: str
    message_ts: str
    action_ts: str


class WorkflowContext:
    def __init__(
        self,
        rpc: Any,
        *,
        run_id: str,
        task_id: str,
        workflow_name: str,
        pool: Any = None,
        agent_defaults: dict[str, Any] | None = None,
        caller: dict[str, Any] | None = None,
    ) -> None:
        self._rpc = rpc
        self.run_id = run_id
        self.task_id = task_id
        self.workflow_name = workflow_name
        # Who started the run, as api-rs authenticated it: ``{"class",
        # "identity", "principal"}``; ``principal`` is set for a principal
        # token (a sandbox). None for schedules, webhooks, and child runs.
        self.caller = dict(caller) if caller else None
        self._pool = pool
        self._action_names: set[str] = set()
        # Module-level `AGENT_DEFAULTS` (e.g. {"model": ..., "reasoning": ...})
        # applied to every ctx.agent_turn as a per-workflow default; explicit
        # per-call kwargs always win. See agent_turn().
        self._agent_defaults = dict(agent_defaults or {})
        self._task_calls = _CallScope("task")
        self._step_started = False
        self.tools = WorkflowTools(WorkflowToolManager(self._rpc))

    def _keyed(self, request: dict[str, Any]) -> dict[str, Any]:
        """Name a request that api-rs keys (an agent turn, an agent batch, a
        Slack post), so the same call gets the same key on every pass of the
        task and no other call of the task gets it.

        The request number cannot be that name. It restarts at 1 on every pass,
        and a replay does not repeat the requests of a checkpointed step, so
        after a durable sleep a new call can get the number an earlier call
        had. api-rs would then answer a new agent turn with the earlier turn's
        stored result.

        A call in a step is named by the step's checkpoint and its position in
        the step: checkpoint names are unique in a task, and a step that runs
        again makes the same calls in the same order. A call outside any step
        is named by its position among the calls outside any step, which every
        pass repeats in the same order. Until the handler starts its first
        step, no request can have been skipped, so the request number is stable
        there; those calls stay unnamed and api-rs keys them by request number,
        as it always has.
        """
        scope = _STEP_CALLS.get()
        if scope is not None:
            request["call_key"] = scope.next_key()
        else:
            key = self._task_calls.next_key()
            if self._step_started:
                request["call_key"] = key
        return request

    def log(self, event: str, **fields: Any) -> None:
        self._rpc.notify(
            {
                "type": "ctx.log",
                "message": event,
                "fields": fields,
            }
        )

    async def step(
        self,
        name: str,
        fn: Any,
        *,
        retry: Any = None,
        timeout: Any = None,
        step_kind: str | None = None,
    ) -> Any:
        del retry, timeout
        # From here on a replay can skip requests; see _keyed.
        self._step_started = True
        request: dict[str, Any] = {"type": "ctx.step.get", "step": name}
        if step_kind:
            request["step_kind"] = step_kind
        started = await self._rpc.request(request)
        if started.get("done"):
            return started.get("value")

        token = bind_context_rpc(self._rpc)
        calls = _STEP_CALLS.set(_CallScope(f"step:{started['checkpoint_name']}"))
        try:
            value = fn()
            if inspect.isawaitable(value):
                value = await value
        finally:
            _STEP_CALLS.reset(calls)
            reset_context_rpc(token)
        await self._rpc.request(
            {
                "type": "ctx.step.put",
                "checkpoint_name": started["checkpoint_name"],
                "value": value,
                **({"step_kind": step_kind} if step_kind else {}),
            }
        )
        return value

    async def sleep(self, name: str, duration: dt.timedelta | int | float) -> None:
        await self._rpc.request(
            {
                "type": "ctx.sleep",
                "step": name,
                "duration_seconds": duration_seconds(duration),
            }
        )

    async def sleep_until(self, name: str, when: dt.datetime) -> None:
        if when.tzinfo is None:
            when = when.replace(tzinfo=dt.timezone.utc)
        await self._rpc.request(
            {
                "type": "ctx.sleep_until",
                "step": name,
                "wake_at": when.astimezone(dt.timezone.utc).isoformat(),
            }
        )

    async def wait_for_event(
        self,
        name: str,
        event_type: str,
        correlation_id: str,
        *,
        timeout: dt.timedelta | int | float | None = None,
    ) -> Any:
        """Suspend until the matching durable workflow event is delivered."""
        request: dict[str, Any] = {
            "type": "ctx.event.wait",
            "step": name,
            "event_type": event_type,
            "correlation_id": correlation_id,
        }
        if timeout is not None:
            request["timeout_seconds"] = duration_seconds(timeout)
        return await self._rpc.request(request)

    async def session_keepalive(
        self,
        thread_key: str,
        *,
        key: str,
        generation: str,
        until: dt.datetime | None,
    ) -> dict[str, Any]:
        """Keep a session's sandbox past the max lifetime while ``key`` (e.g. a
        pull request the session owns) is open. ``until=None`` closes that
        lease without stopping the sandbox. Never creates a session or boots a
        sandbox; the control plane bounds ``until`` by its retention cap."""
        if until is not None:
            if until.tzinfo is None:
                until = until.replace(tzinfo=dt.timezone.utc)
            until_value: str | None = until.astimezone(dt.timezone.utc).isoformat()
        else:
            until_value = None
        return await self._rpc.request(
            {
                "type": "ctx.session_keepalive",
                "thread_key": thread_key,
                "key": key,
                "generation": generation,
                "until": until_value,
            }
        )

    async def stop_session_sandbox(
        self,
        thread_key: str,
        *,
        key: str,
        idempotency_key: str,
        generation: str = "",
    ) -> dict[str, Any]:
        """Close the retention lease ``key`` and, when the session holds no
        other active lease, stop its sandbox. An empty ``generation`` closes
        whichever generation of the lease is active. A retry with the same
        ``idempotency_key`` is a no-op."""
        return await self._rpc.request(
            {
                "type": "ctx.stop_session_sandbox",
                "thread_key": thread_key,
                "key": key,
                "generation": generation,
                "idempotency_key": idempotency_key,
            }
        )

    async def agent_turn(self, text: str | None = None, **kwargs: Any) -> Any:
        # Per-workflow AGENT_DEFAULTS (model / provider / reasoning / harness,
        # ...) form the base; explicit per-call kwargs override them key by key.
        args = {**self._agent_defaults, **kwargs}
        if text is not None:
            args.setdefault("text", text)
        return await self._rpc.request(self._keyed({"type": "ctx.agent_turn", "args": args}))

    async def run_agent(self, *args: Any, text: str | None = None, **kwargs: Any) -> Any:
        if args:
            kwargs.setdefault("name", args[0])
            if len(args) > 1:
                raise TypeError("run_agent accepts at most one positional name argument")
        return await self.agent_turn(text, **kwargs)

    async def start_agent(self, *args: Any, text: str | None = None, **kwargs: Any) -> Any:
        return await self.run_agent(*args, text=text, **kwargs)

    async def run_agents(
        self,
        agents: list[dict[str, Any]],
        *,
        max_concurrency: int | None = None,
    ) -> dict[str, Any]:
        """Run named agent turns concurrently and return every outcome in input order."""
        if not isinstance(agents, list):
            raise TypeError("run_agents agents must be a list")

        normalized_agents: list[dict[str, Any]] = []
        for index, agent in enumerate(agents):
            if not isinstance(agent, dict):
                raise TypeError(f"run_agents agent at index {index} must be a dict")
            normalized_agents.append({**self._agent_defaults, **agent})

        request: dict[str, Any] = {
            "type": "ctx.run_agents",
            "agents": normalized_agents,
        }
        if max_concurrency is not None:
            request["max_concurrency"] = max_concurrency
        return await self._rpc.request(self._keyed(request))

    async def start_workflow(
        self,
        workflow_name: str,
        input: dict[str, Any] | None = None,
        *,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Queue a child; use a stable idempotency key to prevent duplicate starts."""
        request: dict[str, Any] = {
            "type": "ctx.workflow.start",
            "workflow_name": workflow_name,
            "input": input or {},
        }
        if idempotency_key:
            request["idempotency_key"] = idempotency_key
        return await self._rpc.request(request)

    async def slack_buttons(
        self, name: str, *, channel: str, text: str, workflow: str,
        buttons: dict[str, str | Button], input: dict[str, Any] | None = None,
        thread_ts: str | None = None,
    ) -> dict[str, Any]:
        """Post workflow buttons to a Slack channel ID (buttons are signed against the ID)."""
        normalized = {action: Button(button) if isinstance(button, str) else button
                      for action, button in buttons.items()}
        if (
            not name.strip() or len(name) > 200 or name in self._action_names
            or not re.fullmatch(r"[CDG][A-Z0-9]+", channel) or not workflow.strip() or not text.strip() or len(text) > 3000
            or not 1 <= len(buttons) <= 5
            or any(not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", action)
                   or not isinstance(button, Button)
                   or not button.label.strip() or len(button.label) > 75
                   or button.style not in (None, "primary", "danger")
                   for action, button in normalized.items())
            or (input is not None and not isinstance(input, dict))
        ):
            raise ValueError(
                "invalid Slack button configuration (channel must be a Slack channel ID) "
                "or duplicate step name"
            )
        value = json.dumps({"workflow_name": workflow, "input": input or {}}, separators=(",", ":"))
        if len(value.encode("utf-8")) > 2000:
            raise ValueError("Slack button workflow and input must fit within 2000 bytes")
        self._action_names.add(name)
        group_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{self.task_id}:{name}"))
        blocks = [
            {"type": "section", "text": {"type": "mrkdwn", "text": text}},
            {"type": "actions", "elements": [
                {"type": "button", "text": {"type": "plain_text", "text": button.label},
                 "action_id": f"centaur.workflow.action:{group_id}:{action}", "value": value,
                 **({"style": button.style} if button.style else {})}
                for action, button in normalized.items()
            ]},
        ]
        return await self.step(f"{name}.post", lambda: self.post_to_slack(
            channel, text, blocks=blocks, client_msg_id=group_id, thread_ts=thread_ts,
        ))

    async def update_slack(self, channel: str, message_ts: str, text: str, **kwargs: Any) -> Any:
        return await self._rpc.request({
            "type": "ctx.update_slack",
            "message": {**kwargs, "channel": channel, "ts": message_ts, "text": text},
        })

    async def call_tool(self, tool: str, method: str, args: dict[str, Any] | None = None) -> Any:
        return await WorkflowToolManager(self._rpc).call_tool_raw(tool, method, args or {})

    async def post_to_slack(self, channel: str, text: str, **kwargs: Any) -> Any:
        return await self._rpc.request(
            self._keyed(
                {
                    "type": "ctx.post_to_slack",
                    "channel": channel,
                    "text": text,
                    "args": kwargs,
                }
            )
        )


def duration_seconds(value: dt.timedelta | int | float) -> float:
    if isinstance(value, dt.timedelta):
        return max(value.total_seconds(), 0.0)
    return max(float(value), 0.0)
