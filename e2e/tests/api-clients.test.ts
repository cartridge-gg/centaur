// API clients: machine callers of the session API, such as eval runners. An
// operator creates one in the console; it exchanges its secret for an access
// token, then runs sessions as its attached principal, only under its own
// api:<client id>: thread keys. Rotating its secret revokes its tokens, and
// disabling it revokes all access.
import { randomUUID } from 'node:crypto'
import { expect, test } from 'bun:test'
import { api, apiClients, ironControl, model, releaseSandboxesAfterAll, turnTimeoutMs } from '../lib'

releaseSandboxesAfterAll()

const sessionPath = (key: string) => `/api/session/${encodeURIComponent(key)}`

test('an API client runs a turn as its principal, only in its own namespace', async () => {
  const client = await apiClients.create()
  const token = await apiClients.token(client)
  expect(token.status).toBe(200)
  expect(token.body).toMatchObject({ token_type: 'Bearer', scope: 'sessions:read sessions:write' })
  const session = apiClients.as(token.body.access_token)

  const key = `api:${client.clientId}:${randomUUID()}`
  const created = await session.ok('POST', sessionPath(key), { harness_type: 'codex' })
  expect(created.iron_control_principal).toBe(client.principalId)

  for (const other of [`api:acl_other:${randomUUID()}`, `e2e-api:${randomUUID()}`]) {
    const { status } = await session.request('POST', sessionPath(other), { harness_type: 'codex' })
    expect({ other, status }).toEqual({ other, status: 403 })
  }
  expect((await session.request('POST', '/api/sandboxes/drain')).status).toBe(403)

  const script = model.says('Hello from the API client.')
  await model.register(script)
  const text = `Say hello. ${script.token}`
  await session.ok('POST', `${sessionPath(key)}/messages`, {
    messages: [{ role: 'user', parts: [{ type: 'text', text }] }]
  })
  const execution = await session.ok('POST', `${sessionPath(key)}/execute`, {
    input_lines: [JSON.stringify({ type: 'user', message: { content: [{ type: 'text', text }] } })]
  })
  const events = await session.events(key, execution.execution_id)

  expect(events.at(-1)?.event).toBe('session.execution_completed')
  const ready = events.find(event => event.event === 'session.sandbox_ready')
  if (!ready) throw new Error(`the turn recorded no ready sandbox: ${JSON.stringify(events)}`)
  const proxy = await ironControl.proxy(JSON.parse(ready.data).sandbox_id)
  expect(proxy.principal.foreignId).toBe(client.principalForeignId)
  expect(proxy.requester).toBeNull()
  expect(await model.requests(script)).toHaveLength(1)

  const rotated = await apiClients.rotate(client)
  expect((await session.request('GET', sessionPath(key))).status).toBe(401)
  expect((await apiClients.token(client)).status).toBe(401)
  const renewed = await apiClients.token(rotated)
  expect(renewed.status).toBe(200)
  const renewedSession = apiClients.as(renewed.body.access_token)
  expect((await renewedSession.request('GET', sessionPath(key))).status).toBe(200)

  await apiClients.disable(client)
  expect((await renewedSession.request('GET', sessionPath(key))).status).toBe(401)
  expect((await apiClients.token(rotated)).status).toBe(401)
}, turnTimeoutMs + 120_000)

test('an API client token carries only the scopes it asked for', async () => {
  const client = await apiClients.create({ scopes: ['sessions:read'] })
  expect((await apiClients.token(client, 'sessions:write')).body.error).toBe('invalid_scope')

  const token = await apiClients.token(client)
  expect(token.body.scope).toBe('sessions:read')
  const session = apiClients.as(token.body.access_token)
  const { status } = await session.request('POST', sessionPath(`api:${client.clientId}:${randomUUID()}`), {
    harness_type: 'codex'
  })
  expect(status).toBe(403)

  const wrongSecret = await apiClients.token({ ...client, secret: 'acs_wrong' })
  expect(wrongSecret).toEqual({
    status: 401,
    body: { error: 'invalid_client', error_description: 'client authentication failed' }
  })
}, 120_000)

test('an API client starts only the workflows it names and reads only its own runs', async () => {
  // No workflow file has these names: a run is queued and read here, and
  // cancelled before a workflow host starts.
  const name = `e2e_client_${randomUUID().slice(0, 8)}`
  // The Console lists the registered workflows for the API client form, in
  // sorted order. The Console API also accepts a name that is not in the list.
  const registered = await apiClients.registeredWorkflows()
  expect(registered).toEqual([...registered].sort())
  expect(registered).not.toContain(name)
  const client = await apiClients.create({ scopes: [`workflows:run:${name}`] })
  const token = await apiClients.token(client)
  expect(token.body.scope).toBe(`workflows:run:${name}`)
  const caller = apiClients.as(token.body.access_token)
  const runPath = (runId: string) => `/api/workflows/runs/${runId}`

  const started = await caller.ok('POST', '/api/workflows/runs', { workflow_name: name, input: {}, max_attempts: 1 })
  const foreign = await api.ok('POST', '/api/workflows/runs', { workflow_name: name, input: {}, max_attempts: 1 })
  try {
    const own = await caller.ok('GET', runPath(started.run_id))
    expect(own.run.caller).toEqual({ class: 'api_client', identity: client.clientId })

    const refused = [
      await caller.request('POST', '/api/workflows/runs', { workflow_name: `${name}_other`, input: {} }),
      await caller.request('GET', runPath(foreign.run_id)),
      await caller.request('GET', '/api/workflows/runs'),
      await caller.request('POST', `${runPath(started.run_id)}/cancel`),
      await caller.request('GET', '/api/workflows/schedules'),
      await caller.request('POST', '/api/workflows/events', { event_name: 'e2e.api_client', payload: {} }),
      await caller.request('POST', `/api/session/${encodeURIComponent(`api:${client.clientId}:${randomUUID()}`)}`, {
        harness_type: 'codex'
      })
    ]
    expect(refused.map(response => response.status)).toEqual(refused.map(() => 403))
  } finally {
    await api.request('POST', `${runPath(started.run_id)}/cancel`)
    await api.request('POST', `${runPath(foreign.run_id)}/cancel`)
  }

  await apiClients.disable(client)
  expect((await caller.request('GET', runPath(started.run_id))).status).toBe(401)
}, 120_000)
