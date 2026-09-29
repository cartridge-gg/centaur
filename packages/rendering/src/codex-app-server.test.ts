import { describe, expect, it } from 'bun:test'
import {
  CodexAppServerRendererEventMapper,
  codexAppServerToChatSdkStream,
  codexAppServerToRendererEvents,
  isRetryableCodexErrorNotification
} from './codex-app-server'
import type { RendererEvent } from './types'

describe('CodexAppServerRendererEventMapper', () => {
  it.each([
    ['', ''],
    ['\n', ''],
    ['', '\n'],
    ['\n', '\n'],
    ['\n\n', ''],
    ['', '\n\n']
  ])('separates distinct answer items with a paragraph boundary (%j, %j)', (suffix, prefix) => {
    const mapper = new CodexAppServerRendererEventMapper({ preStreamGraceMs: 0 })
    const question = 'Does it stay chopped?\n- Stays chopped\n- Only during animation'
    const answer = 'Opened draft PR to fix overlapping digits.'
    const events = [
      ...mapper.process({ type: 'item.agentMessage.delta', itemId: 'question', delta: question + suffix }),
      // Token chunks within one item must still concatenate exactly.
      ...mapper.process({ type: 'item.agentMessage.delta', itemId: 'answer', delta: prefix + 'Opened draft' }),
      ...mapper.process({ type: 'item.agentMessage.delta', itemId: 'answer', delta: ' PR to fix overlapping digits.' }),
      ...mapper.process({ type: 'item.completed', item: { id: 'answer', type: 'agentMessage', text: prefix + answer } }),
      ...mapper.flush()
    ]
    const streamed = events.flatMap(event => event.type === 'renderer.message.delta' ? [event.delta] : []).join('')
    expect(streamed).toBe(question + '\n\n' + answer)
    expect(events.at(-1)).toMatchObject({ type: 'renderer.done', answerMarkdown: streamed })
  })

  it('maps final answer deltas to generic renderer message deltas after activity exists', () => {
    const mapper = new CodexAppServerRendererEventMapper()

    const commandEvents = mapper.process({
      type: 'item.started',
      item: { id: 'cmd-1', type: 'commandExecution', command: 'pnpm test' }
    })
    expect(commandEvents).toContainEqual({
      type: 'renderer.task.update',
      task: {
        id: 'cmd-1',
        title: '1. Command execution',
        status: 'in_progress',
        details: [
          {
            type: 'code',
            language: 'sh',
            text: 'pnpm test'
          }
        ],
        output: undefined
      },
      flush: true
    })

    expect(
      mapper.process({
        type: 'item.started',
        item: { id: 'msg-1', type: 'agentMessage', phase: 'final_answer' }
      })
    ).toEqual([])

    expect(
      mapper.process({
        type: 'item.agentMessage.delta',
        itemId: 'msg-1',
        delta: 'Done.'
      })
    ).toContainEqual({
      type: 'renderer.message.delta',
      delta: 'Done.',
      force: false,
      planPrefix: true
    })
  })

  it('suppresses commentary thinking blocks', () => {
    const mapper = new CodexAppServerRendererEventMapper()

    expect(mapper.process({
      type: 'item.started',
      item: { id: 'thinking-1', type: 'agentMessage', phase: 'commentary' }
    })).toEqual([])
    expect(mapper.process({
      type: 'item.agentMessage.delta',
      itemId: 'thinking-1',
      delta: 'Checking the runtime.'
    })).toEqual([])

    const events = mapper.process({
      type: 'item.completed',
      item: {
        id: 'thinking-1',
        type: 'agentMessage',
        phase: 'commentary',
        text: 'Checking the runtime.'
      }
    })

    expect(events.some(event => event.type === 'renderer.message.delta')).toBe(false)
    expect(events.some(event => event.type === 'renderer.task.update')).toBe(false)

    const next = mapper.process({
      type: 'item.started',
      item: { id: 'cmd-1', type: 'commandExecution', command: 'pnpm test' }
    })
    expect(next.find(event => event.type === 'renderer.task.update')).toMatchObject({
      task: { id: 'cmd-1', title: '1. Command execution', status: 'in_progress' }
    })
  })

  it('suppresses unphased progress messages and promotes only the terminal message', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const output: Array<ReturnType<typeof mapper.process>[number]> = []
    const process = (event: unknown) => output.push(...mapper.process(event))

    process({ type: 'item.started', item: { id: 'progress-1', type: 'agentMessage' } })
    process({
      type: 'item.agentMessage.delta',
      itemId: 'progress-1',
      delta: 'Let me inspect the linked thread.'
    })
    process({
      type: 'item.completed',
      item: { id: 'progress-1', type: 'agentMessage', text: 'Let me inspect the linked thread.' }
    })
    process({
      type: 'item.started',
      item: { id: 'cmd-1', type: 'commandExecution', command: 'slack thread C123:123.456' }
    })
    process({
      type: 'item.completed',
      item: {
        id: 'cmd-1',
        type: 'commandExecution',
        command: 'slack thread C123:123.456',
        status: 'completed'
      }
    })
    process({ type: 'item.started', item: { id: 'final-1', type: 'agentMessage' } })
    process({ type: 'item.agentMessage.delta', itemId: 'final-1', delta: 'Investigation complete.' })
    process({
      type: 'item.completed',
      item: { id: 'final-1', type: 'agentMessage', text: 'Investigation complete.' }
    })
    process({ type: 'turn.completed', turn: { status: 'completed' } })

    const messages = output.filter(event => event.type === 'renderer.message.delta')
    expect(messages).toEqual([
      {
        type: 'renderer.message.delta',
        delta: 'Investigation complete.',
        force: false,
        planPrefix: true
      }
    ])
    expect(output.at(-1)).toMatchObject({
      type: 'renderer.done',
      answerMarkdown: 'Investigation complete.'
    })
  })

  it('keeps every unphased message after the last tool call', () => {
    const mapper = new CodexAppServerRendererEventMapper({ preStreamGraceMs: 0 })
    const output: Array<ReturnType<typeof mapper.process>[number]> = []
    const process = (event: unknown) => output.push(...mapper.process(event))
    const message = (id: string, text: string) => {
      process({ type: 'item.started', item: { id, type: 'agentMessage' } })
      process({ type: 'item.agentMessage.delta', itemId: id, delta: text })
      process({ type: 'item.completed', item: { id, type: 'agentMessage', text } })
    }

    message('progress-1', 'Let me run the tests.')
    process({ type: 'item.started', item: { id: 'cmd-1', type: 'commandExecution', command: 'pnpm test' } })
    process({
      type: 'item.completed',
      item: { id: 'cmd-1', type: 'commandExecution', command: 'pnpm test', status: 'completed' }
    })
    message('final-1', 'The tests pass.')
    message('final-2', 'The fix is ready for review.')
    process({ type: 'turn.completed', turn: { status: 'completed' } })

    expect(output.at(-1)).toMatchObject({
      type: 'renderer.done',
      answerMarkdown: 'The tests pass.\n\nThe fix is ready for review.'
    })
  })

  it('discards unphased messages before any non-message work item', () => {
    for (const item of [
      { type: 'webSearch', query: 'release notes' },
      { type: 'mcpToolCall', server: 'docs', tool: 'search' },
      { type: 'collabAgentToolCall', tool: 'spawn_agent' }
    ]) {
      const mapper = new CodexAppServerRendererEventMapper({ preStreamGraceMs: 0 })
      const output: Array<ReturnType<typeof mapper.process>[number]> = []
      const process = (event: unknown) => output.push(...mapper.process(event))
      const message = (id: string, text: string) => {
        process({ type: 'item.started', item: { id, type: 'agentMessage' } })
        process({ type: 'item.completed', item: { id, type: 'agentMessage', text } })
      }

      message('progress-1', 'Let me look that up.')
      process({ type: 'item.started', item: { id: 'work-1', ...item } })
      process({ type: 'item.completed', item: { id: 'work-1', ...item } })
      message('final-1', 'Here is the answer.')
      process({ type: 'turn.completed', turn: { status: 'completed' } })

      expect(output.at(-1)).toMatchObject({
        type: 'renderer.done',
        answerMarkdown: 'Here is the answer.'
      })
    }
  })

  it('uses the phased completed text when the phase arrives after deltas', () => {
    const mapper = new CodexAppServerRendererEventMapper({ preStreamGraceMs: 0 })
    const output: Array<ReturnType<typeof mapper.process>[number]> = []
    const process = (event: unknown) => output.push(...mapper.process(event))

    process({ type: 'item.started', item: { id: 'narration', type: 'agentMessage' } })
    process({ type: 'item.agentMessage.delta', itemId: 'narration', delta: 'Narration draft.' })
    process({
      type: 'item.completed',
      item: { id: 'narration', type: 'agentMessage', phase: 'commentary', text: 'Narration.' }
    })
    process({ type: 'item.started', item: { id: 'answer', type: 'agentMessage' } })
    process({ type: 'item.agentMessage.delta', itemId: 'answer', delta: 'Draft answer.' })
    process({
      type: 'item.completed',
      item: { id: 'answer', type: 'agentMessage', phase: 'final_answer', text: 'Canonical answer.' }
    })
    process({ type: 'turn.completed', turn: { status: 'completed' } })

    expect(output.at(-1)).toMatchObject({
      type: 'renderer.done',
      answerMarkdown: 'Canonical answer.'
    })
  })

  it('suppresses reasoning thinking blocks', () => {
    const mapper = new CodexAppServerRendererEventMapper()

    const first = mapper.process({
      type: 'item.reasoning.textDelta',
      itemId: 'reasoning-1',
      delta: 'Inspecting the '
    })
    expect(first).toEqual([])

    const command = mapper.process({
      type: 'item.started',
      item: { id: 'cmd-1', type: 'commandExecution', command: 'pnpm test' }
    })
    expect(command.find(event => event.type === 'renderer.task.update')).toMatchObject({
      task: { id: 'cmd-1', title: '1. Command execution', status: 'in_progress' }
    })

    const second = mapper.process({
      type: 'item.reasoning.textDelta',
      itemId: 'reasoning-1',
      delta: 'event stream'
    })
    expect(second.some(event => event.type === 'renderer.task.update')).toBe(false)

    const sealed = mapper.process({
      type: 'item.completed',
      item: { id: 'reasoning-1', type: 'reasoning', content: ['Inspecting the event stream'] }
    })
    expect(sealed.some(event => event.type === 'renderer.task.update')).toBe(false)
  })

  it('holds the last finished task in_progress so the Slack header never claims completion mid-turn', () => {
    const mapper = new CodexAppServerRendererEventMapper()

    mapper.process({
      type: 'item.started',
      item: { id: 'cmd-1', type: 'commandExecution', command: 'pnpm test' }
    })

    // The command finishes, leaving nothing else running. Slack would show
    // a completed-task header, so the completion is held back and the task
    // stays presented as in_progress.
    const completed = mapper.process({
      type: 'item.completed',
      item: {
        id: 'cmd-1',
        type: 'commandExecution',
        command: 'pnpm test',
        aggregatedOutput: 'tests passed',
        status: 'completed'
      }
    })
    const heldUpdate = completed.find(event => event.type === 'renderer.task.update')
    expect(heldUpdate).toMatchObject({
      task: { id: 'cmd-1', status: 'in_progress' }
    })

    // The next command releases the held completion in the same batch,
    // ordered before the new task's in_progress update.
    const next = mapper.process({
      type: 'item.started',
      item: { id: 'cmd-2', type: 'commandExecution', command: 'pnpm build' }
    })
    const updates = next.filter(event => event.type === 'renderer.task.update')
    const firstIndex = updates.findIndex(
      update => update.type === 'renderer.task.update' && update.task.id === 'cmd-1'
    )
    const secondIndex = updates.findIndex(
      update => update.type === 'renderer.task.update' && update.task.id === 'cmd-2'
    )
    expect(updates[firstIndex]).toMatchObject({ task: { id: 'cmd-1', status: 'complete' } })
    expect(updates[secondIndex]).toMatchObject({ task: { id: 'cmd-2', status: 'in_progress' } })
    expect(firstIndex).toBeLessThan(secondIndex)

    // The final flush reports true statuses for everything.
    const done = mapper.flush()
    const finalStatuses = done
      .filter(event => event.type === 'renderer.task.update')
      .map(event => (event.type === 'renderer.task.update' ? event.task : null))
    expect(finalStatuses).toContainEqual(
      expect.objectContaining({ id: 'cmd-2', status: 'complete' })
    )
  })

  it('suppresses Codex reasoning summary sections', () => {
    const mapper = new CodexAppServerRendererEventMapper()

    expect(mapper.process({
      type: 'item.reasoning.summaryTextDelta',
      itemId: 'reasoning-1',
      summaryIndex: 0,
      delta: 'First section.'
    })).toEqual([])
    const events = mapper.process({
      type: 'item.reasoning.summaryTextDelta',
      itemId: 'reasoning-1',
      summaryIndex: 1,
      delta: 'Second section.'
    })
    expect(events).toEqual([])
  })

  it('parses Rust session output lines before mapping app-server notifications', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    mapper.process({
      eventKind: 'session.output.line',
      data: JSON.stringify({
        type: 'item.started',
        item: { id: 'msg-1', type: 'agentMessage', phase: 'final_answer' }
      })
    })
    const events = mapper.process({
      eventKind: 'session.output.line',
      data: JSON.stringify({
        type: 'turn.done',
        result: 'PONG'
      })
    })

    expect(events).toContainEqual({
      type: 'renderer.message.delta',
      delta: 'PONG',
      force: true,
      planPrefix: false
    })
    expect(events.at(-1)).toMatchObject({
      type: 'renderer.done',
      answerMarkdown: 'PONG'
    })
  })

  it('hydrates final answer text from Rust execution completion payloads', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    mapper.process({
      eventKind: 'session.output.line',
      data: JSON.stringify({
        type: 'item.started',
        item: { id: 'cmd-1', type: 'commandExecution', command: 'true' }
      })
    })

    const events = mapper.process({
      eventKind: 'session.execution_completed',
      data: {
        execution_id: 'exe-1',
        result_text: 'TERMINAL_RESULT_OK'
      }
    })

    expect(events).toContainEqual({
      type: 'renderer.message.delta',
      delta: 'TERMINAL_RESULT_OK',
      force: true,
      planPrefix: true
    })
    expect(events.at(-1)).toMatchObject({
      type: 'renderer.done',
      answerMarkdown: 'TERMINAL_RESULT_OK'
    })
  })

  it('maps Rust activity summary events to renderer status updates', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      eventKind: 'session.activity_summary',
      data: {
        execution_id: 'exe-1',
        summary: 'The agent is inspecting App Server events.'
      }
    })

    expect(events).toEqual([
      {
        type: 'renderer.status',
        status: 'The agent is inspecting App Server events.'
      }
    ])
  })

  it('maps app-server agent message deltas keyed by turnId', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      eventKind: 'session.output.line',
      data: JSON.stringify({
        type: 'item.agentMessage.delta',
        turnId: 'turn-1',
        delta: 'PONG 1'
      })
    })

    expect(mapper.flush()).toContainEqual({
      type: 'renderer.message.delta',
      delta: 'PONG 1',
      force: true,
      planPrefix: false
    })
    expect(events).toEqual([])
  })

  it('accepts already-parsed Rust session output payloads from API clients', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    mapper.process({
      eventKind: 'session.output.line',
      data: {
        type: 'item.started',
        item: { id: 'msg-1', type: 'agentMessage', phase: 'final_answer' }
      }
    })

    const events = mapper.process({
      eventKind: 'session.output.line',
      data: {
        type: 'turn.done',
        result: 'PONG'
      }
    })

    expect(events).toContainEqual({
      type: 'renderer.message.delta',
      delta: 'PONG',
      force: true,
      planPrefix: false
    })
  })

  it('maps thread name updates without making them Slack-specific', () => {
    const mapper = new CodexAppServerRendererEventMapper()

    expect(
      mapper.process({
        type: 'thread/name/updated',
        name: 'Investigate staging deploy'
      })
    ).toEqual([{ type: 'renderer.title.update', title: 'Investigate staging deploy' }])
  })

  it('accepts App Server slash-method notifications from Slackbotv2 streams', async () => {
    const titles: string[] = []
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            method: 'thread/name/updated',
            params: { threadId: 'thread-1', threadName: 'Investigate staging deploy' }
          },
          {
            method: 'turn/plan/updated',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              explanation: 'Implementation plan',
              plan: [{ step: 'Inspect App Server events', status: 'completed' }]
            }
          },
          {
            method: 'item/reasoning/summaryTextDelta',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              itemId: 'reasoning-1',
              summaryIndex: 0,
              delta: 'Inspecting the event stream'
            }
          },
          {
            method: 'item/agentMessage/delta',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              itemId: 'answer-1',
              delta: 'Done.'
            }
          },
          {
            method: 'turn/completed',
            params: {
              threadId: 'thread-1',
              turn: { id: 'turn-1', items: [], status: 'completed' }
            }
          }
        ]),
        {
          onRendererEvent(event) {
            if (event.type === 'renderer.title.update') titles.push(event.title)
          }
        }
      )
    )

    expect(titles).toEqual(['Investigate staging deploy'])
    expect(chunks).toContainEqual({ type: 'plan_update', title: 'Implementation plan' })
    expect(chunks).toContainEqual({
      type: 'task_update',
      id: 'plan-1',
      title: 'Inspect App Server events',
      status: 'complete'
    })
    expect(chunks.some(chunk => chunk.type === 'task_update' && chunk.title === 'Thinking')).toBe(
      false
    )
    expect(chunks).toContainEqual({ type: 'markdown_text', text: 'Done.' })
  })

  it('suppresses repeated reasoning deltas from Chat SDK output', async () => {
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            method: 'item/reasoning/summaryTextDelta',
            params: {
              itemId: 'reasoning-1',
              delta: 'Inspecting '
            }
          },
          {
            method: 'item/reasoning/summaryTextDelta',
            params: {
              itemId: 'reasoning-1',
              delta: 'the event stream'
            }
          },
          {
            method: 'turn/completed',
            params: {
              turn: { id: 'turn-1', items: [], status: 'completed' }
            }
          }
        ])
      )
    )

    expect(chunks.some(chunk => chunk.type === 'task_update' && chunk.title === 'Thinking')).toBe(
      false
    )
  })

  it('streams command details once and command output incrementally', async () => {
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            method: 'item/started',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              item: {
                id: 'cmd-1',
                type: 'commandExecution',
                command: 'echo one && echo two',
                status: 'inProgress'
              }
            }
          },
          {
            method: 'item/commandExecution/outputDelta',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              itemId: 'cmd-1',
              delta: 'one\n'
            }
          },
          {
            method: 'item/commandExecution/outputDelta',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              itemId: 'cmd-1',
              delta: 'two\n'
            }
          },
          {
            method: 'item/completed',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              item: {
                id: 'cmd-1',
                type: 'commandExecution',
                command: 'echo one && echo two',
                status: 'completed',
                aggregatedOutput: 'one\ntwo\n',
                exitCode: 0
              }
            }
          }
        ]),
        { taskOutput: 'full' }
      )
    )

    const taskChunks = chunks.filter(
      (chunk): chunk is Extract<(typeof chunks)[number], { type: 'task_update' }> =>
        chunk.type === 'task_update' && chunk.id === 'cmd-1'
    )
    expect(taskChunks.filter(chunk => chunk.details).map(chunk => chunk.details)).toEqual([
      '```sh\necho one && echo two\n```'
    ])
    expect(taskChunks.filter(chunk => chunk.output).map(chunk => chunk.output)).toEqual([
      'one\n',
      'two\n'
    ])
    expect(taskChunks.at(-1)).toMatchObject({
      id: 'cmd-1',
      status: 'complete'
    })
  })

  it('omits command output before task updates by default', async () => {
    const largeOutput = 'large-context-line\n'.repeat(1_000)
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            method: 'item/started',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              item: {
                id: 'cmd-1',
                type: 'commandExecution',
                command: 'gh run view --log',
                status: 'inProgress'
              }
            }
          },
          {
            method: 'item/commandExecution/outputDelta',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              itemId: 'cmd-1',
              delta: largeOutput.slice(0, 5_000)
            }
          },
          {
            method: 'item/commandExecution/outputDelta',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              itemId: 'cmd-1',
              delta: largeOutput.slice(5_000)
            }
          },
          {
            method: 'item/completed',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              item: {
                id: 'cmd-1',
                type: 'commandExecution',
                command: 'gh run view --log',
                status: 'completed',
                aggregatedOutput: largeOutput,
                exitCode: 0
              }
            }
          }
        ])
      )
    )

    const taskChunks = chunks.filter(
      (chunk): chunk is Extract<(typeof chunks)[number], { type: 'task_update' }> =>
        chunk.type === 'task_update' && chunk.id === 'cmd-1'
    )
    expect(taskChunks.map(chunk => chunk.output).filter(Boolean)).toEqual([])
    expect(taskChunks.some(chunk => chunk.details?.includes('gh run view --log'))).toBe(true)
    expect(taskChunks.at(-1)).toMatchObject({
      id: 'cmd-1',
      status: 'complete'
    })
    expect(JSON.stringify(taskChunks)).not.toContain('large-context-line')
  })

  it('preserves full command output in task updates', async () => {
    const longSuffix = 'x'.repeat(13_000)
    const aggregatedOutput = `one\ntwo\nthree\nfour\nfive\n${longSuffix}`
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            method: 'item/completed',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              item: {
                id: 'cmd-1',
                type: 'commandExecution',
                command: 'cat long-output.log',
                status: 'completed',
                aggregatedOutput,
                exitCode: 0
              }
            }
          }
        ]),
        { taskOutput: 'full' }
      )
    )

    const taskChunk = chunks.find(
      (chunk): chunk is Extract<(typeof chunks)[number], { type: 'task_update' }> =>
        chunk.type === 'task_update' && chunk.id === 'cmd-1'
    )
    expect(taskChunk?.output).toContain(aggregatedOutput)
    expect(taskChunk?.output).not.toContain('// truncated')
    expect(taskChunk?.output).not.toContain('/* truncated */')
    expect(taskChunk?.output).not.toContain('[output truncated]')
    expect(taskChunk?.output).not.toContain('[truncated')
  })

  it('preserves full file change diffs in task updates', async () => {
    const longLine = `+${'diff-line'.repeat(400)}`
    const diff = ['diff --git a/file.txt b/file.txt', '@@ -1 +1 @@', '-old', longLine].join('\n')
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            method: 'item/completed',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              item: {
                id: 'file-1',
                type: 'fileChange',
                status: 'completed',
                changes: [{ path: 'file.txt', diff }]
              }
            }
          }
        ]),
        { taskOutput: 'full' }
      )
    )

    const taskChunk = chunks.find(
      (chunk): chunk is Extract<(typeof chunks)[number], { type: 'task_update' }> =>
        chunk.type === 'task_update' && chunk.id === 'file-1'
    )
    expect(taskChunk?.output).toContain(diff)
    expect(taskChunk?.output).not.toContain('// truncated')
    expect(taskChunk?.output).not.toContain('/* truncated */')
    expect(taskChunk?.output).not.toContain('[output truncated]')
    expect(taskChunk?.output).not.toContain('[truncated')
  })

  it('omits binary command output from task updates', async () => {
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            method: 'item/completed',
            params: {
              threadId: 'thread-1',
              turnId: 'turn-1',
              item: {
                id: 'cmd-1',
                type: 'commandExecution',
                command: 'head -40 $(which centaur-tools)',
                status: 'completed',
                aggregatedOutput: `ELF\u0000\u0001\u0002\u0003${'\u0004'.repeat(16)}`,
                exitCode: 0
              }
            }
          }
        ]),
        { taskOutput: 'full' }
      )
    )

    const taskChunk = chunks.find(
      (chunk): chunk is Extract<(typeof chunks)[number], { type: 'task_update' }> =>
        chunk.type === 'task_update' && chunk.id === 'cmd-1'
    )
    expect(taskChunk?.output).toContain('[binary output omitted;')
    expect(taskChunk?.output).not.toContain('\u0000')
  })

  it('suppresses the live delta instead of interleaving when the recomposed answer diverges from streamed text', () => {
    // Two concurrent final-answer items compose as separate paragraphs. Growing A (a
    // non-trailing component) after B was already streamed shifts B's bytes, so
    // a byte-offset slice would re-read and re-emit B, duplicating it
    // ("Hello world." -> "Hello world.world."). The guard refuses the
    // non-continuation and freezes at the clean prefix instead, and records the
    // divergence once for the metric.
    const logs: string[] = []
    const mapper = new CodexAppServerRendererEventMapper({
      logInfo: event => logs.push(event)
    })

    const deltas: string[] = []
    const run = (event: unknown) => {
      for (const out of mapper.process(event)) {
        if (out.type === 'renderer.message.delta') deltas.push(out.delta)
      }
    }

    // A task makes the plan visible so answer deltas stream immediately.
    run({ type: 'item.started', item: { id: 'cmd-1', type: 'commandExecution', command: 'true' } })
    run({ type: 'item.started', item: { id: 'A', type: 'agentMessage', phase: 'final_answer' } })
    run({ type: 'item.started', item: { id: 'B', type: 'agentMessage', phase: 'final_answer' } })
    run({ type: 'item.agentMessage.delta', itemId: 'A', delta: 'Hello ' })
    run({ type: 'item.agentMessage.delta', itemId: 'B', delta: 'world.' })
    // A grows after B was already streamed: a byte-offset slice would duplicate
    // "world." here. The guard suppresses the non-continuation instead.
    run({ type: 'item.agentMessage.delta', itemId: 'A', delta: 'there ' })

    const streamed = deltas.join('')
    expect(streamed).toBe('Hello \n\nworld.')
    expect(streamed).not.toContain('world.world.')
    expect(logs).toContain('codex_renderer_stream_divergence_suppressed')
    // The signal is recorded once per render, not on every subsequent event.
    expect(logs.filter(event => event === 'codex_renderer_stream_divergence_suppressed')).toHaveLength(
      1
    )
  })

  it('marks open tasks as errors on Rust session failures and emits done', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    mapper.process({
      type: 'item.started',
      item: { id: 'cmd-1', type: 'commandExecution', command: 'kubectl get pods' }
    })

    const events = mapper.process({
      eventKind: 'session.execution_failed',
      data: { error: 'sandbox exited' }
    })

    expect(events).toContainEqual({
      type: 'renderer.task.update',
      task: {
        id: 'cmd-1',
        title: '1. Command execution',
        status: 'error',
        details: undefined,
        output: undefined
      },
      flush: true
    })
    expect(events.at(-1)).toMatchObject({
      type: 'renderer.done',
      error: 'sandbox exited'
    })
  })

  it('emits interrupted final text for cancelled Rust sessions', async () => {
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            type: 'item.started',
            item: { id: 'cmd-1', type: 'commandExecution', command: 'sleep 60' }
          },
          {
            eventKind: 'session.execution_cancelled',
            data: { error: 'Execution interrupted.' }
          }
        ])
      )
    )

    expect(chunks.filter(chunk => chunk.type === 'markdown_text')).toEqual([
      {
        type: 'markdown_text',
        text: 'Execution interrupted.'
      }
    ])
  })

  it('emits interrupted final text when the interrupted turn precedes cancellation', async () => {
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            type: 'item.started',
            item: { id: 'cmd-1', type: 'commandExecution', command: 'sleep 60' }
          },
          { type: 'turn.completed', turn: { id: 'turn-1', status: 'interrupted' } },
          {
            eventKind: 'session.execution_cancelled',
            data: { error: 'Execution interrupted.' }
          }
        ])
      )
    )

    expect(chunks.filter(chunk => chunk.type === 'markdown_text')).toEqual([
      {
        type: 'markdown_text',
        text: 'Execution interrupted.'
      }
    ])
  })

  it('ends cancelled Rust sessions silently with silentInterrupt', async () => {
    const events: RendererEvent[] = []
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            type: 'item.started',
            item: { id: 'cmd-1', type: 'commandExecution', command: 'sleep 60' }
          },
          {
            eventKind: 'session.execution_cancelled',
            data: { reason: 'turn_interrupted' }
          }
        ]),
        { silentInterrupt: true, onRendererEvent: event => void events.push(event) }
      )
    )

    expect(chunks.filter(chunk => chunk.type === 'markdown_text')).toEqual([])
    expect(events.at(-1)).toMatchObject({ type: 'renderer.done', interrupted: true })
  })

  it('ends silently on an interrupted turn with silentInterrupt', async () => {
    const events: RendererEvent[] = []
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            type: 'item.started',
            item: { id: 'cmd-1', type: 'commandExecution', command: 'sleep 60' }
          },
          { type: 'turn.completed', turn: { id: 'turn-1', status: 'interrupted' } }
        ]),
        { silentInterrupt: true, onRendererEvent: event => void events.push(event) }
      )
    )

    expect(chunks.filter(chunk => chunk.type === 'markdown_text')).toEqual([])
    expect(events.at(-1)).toMatchObject({ type: 'renderer.done', interrupted: true })
  })

  it('keeps partial answer text when a silent interrupt stops the turn', async () => {
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            type: 'item.completed',
            item: { id: 'msg-1', type: 'agentMessage', phase: 'final_answer', text: 'Partial answer' }
          },
          {
            eventKind: 'session.execution_cancelled',
            data: { reason: 'turn_interrupted' }
          }
        ]),
        { silentInterrupt: true }
      )
    )

    const text = chunks
      .filter(chunk => chunk.type === 'markdown_text')
      .map(chunk => chunk.text)
      .join('')
    expect(text).toBe('Partial answer')
  })
})

async function collect<T>(source: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = []
  for await (const item of source) out.push(item)
  return out
}

async function* toAsyncIterable<T>(source: Iterable<T>): AsyncIterable<T> {
  for (const item of source) yield item
}

describe('codexAppServerToRendererEvents', () => {
  it('flushes buffered answer text and emits renderer.done when the source ends without a terminal event', () => {
    const events = codexAppServerToRendererEvents([
      {
        type: 'item.started',
        item: { id: 'msg-1', type: 'agentMessage', phase: 'final_answer' }
      },
      {
        type: 'item.agentMessage.delta',
        itemId: 'msg-1',
        delta: 'Final answer text.'
      }
    ])

    const done = events.find(event => event.type === 'renderer.done')
    expect(done).toMatchObject({
      type: 'renderer.done',
      answerMarkdown: 'Final answer text.'
    })
  })
})

describe('isRetryableCodexErrorNotification', () => {
  const retryable = {
    method: 'error',
    params: {
      error: {
        message: 'Reconnecting... 1/5',
        additionalDetails: 'stream disconnected before completion: provider error'
      },
      willRetry: true
    }
  }

  it('recognizes Codex reconnect error notifications', () => {
    expect(isRetryableCodexErrorNotification(retryable)).toBe(true)
    expect(
      isRetryableCodexErrorNotification({
        type: 'error',
        error: { message: 'Reconnecting... 1/5' },
        willRetry: true
      })
    ).toBe(true)
  })

  it('does not treat exhausted or terminal turn failures as retryable', () => {
    expect(
      isRetryableCodexErrorNotification({
        ...retryable,
        params: { ...retryable.params, willRetry: false }
      })
    ).toBe(false)
    expect(
      isRetryableCodexErrorNotification({
        type: 'turn.failed',
        error: { message: 'Reconnecting... 2/5' }
      })
    ).toBe(false)
  })
})

describe('CodexAppServerRendererEventMapper provider exhaustion', () => {
  const exhausted = {
    resetAt: 1790220376,
    signal: 'poolMarker',
    detail: 'unexpected status 503: pool_exhausted'
  }

  it('explains a Codex error from an exhausted provider', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      method: 'error',
      params: {
        error: { message: 'unexpected status 503: pool_exhausted', codexErrorInfo: 'other' },
        willRetry: false,
        centaur: { providerExhausted: exhausted }
      }
    })
    const done = events.find(event => event.type === 'renderer.done')
    expect(done).toMatchObject({
      type: 'renderer.done',
      error: expect.stringContaining('no capacity left until 2026-09-24 03:26 UTC')
    })
  })

  it('explains a failed Claude turn from an exhausted provider, without a reset time', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      method: 'turn/completed',
      params: {
        turn: { id: 't', status: 'failed', error: { message: 'API Error: 503 pool_exhausted' } },
        centaur: { providerExhausted: { signal: 'usageLimit', detail: 'usage limit reached' } }
      }
    })
    const done = events.find(event => event.type === 'renderer.done')
    expect(done).toMatchObject({
      type: 'renderer.done',
      error: expect.stringMatching(/^The model provider has no capacity left: /)
    })
  })

  it('shows a switch to another harness as a completed task', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      method: 'centaur/providerFailover',
      params: {
        from: 'codex',
        to: 'claudecode',
        mode: 'reactive',
        resume: 'replay',
        history: 'converted',
        sessionId: '00000000-0000-4000-8000-000000000001',
        providerExhausted: exhausted
      }
    })
    const update = events.find(event => event.type === 'renderer.task.update')
    expect(update).toMatchObject({
      task: {
        id: 'task-1',
        title: 'Switched to Claude Code',
        details: [
          {
            type: 'text',
            text:
              'Codex has no model capacity left until 2026-09-24 03:26 UTC, so this session ' +
              'continues on Claude Code with its history.'
          }
        ]
      }
    })
    expect(mapper.isDone()).toBe(false)
    expect(mapper.threadId()).toBe('')
    // The turn goes on; its end shows the task as complete.
    expect(mapper.flush()).toContainEqual(
      expect.objectContaining({
        type: 'renderer.task.update',
        task: expect.objectContaining({ id: 'task-1', status: 'complete' })
      })
    )
  })

  it('shows a switch once when both the line and the session event arrive', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const params = { from: 'codex', to: 'claudecode', mode: 'reactive', history: 'converted' }
    const first = mapper.process({
      eventKind: 'session.output.line',
      data: JSON.stringify({ method: 'centaur/providerFailover', params })
    })
    const second = mapper.process({
      eventKind: 'session.provider_failover',
      data: { ...params, execution_id: 'exec-1' }
    })
    const tasks = [...first, ...second].filter(event => event.type === 'renderer.task.update')
    expect(tasks).toHaveLength(1)
  })

  it('shows a switch that the control plane made before the turn', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      eventKind: 'session.provider_failover',
      data: { from: 'codex', to: 'claudecode', mode: 'proactive', history: 'empty' }
    })
    expect(events.find(event => event.type === 'renderer.task.update')).toMatchObject({
      task: {
        title: 'Switched to Claude Code',
        details: [
          { type: 'text', text: 'Codex has no model capacity left, so this session continues on Claude Code.' }
        ]
      }
    })
  })

  it('shows a switch that the user asked for', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      method: 'centaur/providerFailover',
      params: { from: 'claudecode', to: 'codex', mode: 'requested', history: 'converted' }
    })
    expect(events.find(event => event.type === 'renderer.task.update')).toMatchObject({
      task: {
        title: 'Switched to Codex',
        details: [{ type: 'text', text: 'As requested, this session continues on Codex with its history.' }]
      }
    })
  })

  it('names Hermes in a switch from and back to it', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = [
      ...mapper.process({
        method: 'centaur/providerFailover',
        params: { from: 'hermes', to: 'codex', mode: 'reactive', history: 'converted' }
      }),
      ...mapper.process({
        method: 'centaur/providerFailover',
        params: { from: 'codex', to: 'hermes', mode: 'requested', history: 'converted' }
      })
    ]
    const titles = events
      .filter(event => event.type === 'renderer.task.update')
      .map(event => (event as any).task.title)
    expect([...new Set(titles)]).toEqual(['Switched to Codex', 'Switched to Hermes'])
    expect(events.at(-1)).toMatchObject({
      task: {
        details: [{ type: 'text', text: 'As requested, this session continues on Hermes with its history.' }]
      }
    })
  })

  it('shows a revert to the session from before the switch', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const switched = { from: 'codex', to: 'claudecode', mode: 'reactive', history: 'converted' }
    const reverted = {
      from: 'claudecode',
      to: 'codex',
      mode: 'revert',
      stage: 'resume',
      history: 'original',
      reason: 'No conversation found with session ID: 4dac5b9a'
    }
    const events = [
      ...mapper.process({ method: 'centaur/providerFailover', params: switched }),
      ...mapper.process({ method: 'centaur/providerFailover', params: reverted })
    ]
    const titles = events
      .filter(event => event.type === 'renderer.task.update')
      .map(event => (event as any).task.title)
    // Each update lists every task so far.
    expect([...new Set(titles)]).toEqual(['Switched to Claude Code', 'Back on Codex'])
    expect(events.at(-1)).toMatchObject({
      task: {
        details: [
          {
            type: 'text',
            text:
              'Claude Code could not read the converted session (No conversation found with session ID: 4dac5b9a), ' +
              'so this session is back on Codex with its own history.'
          }
        ]
      }
    })
  })

  it('shows a session that could not move', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      eventKind: 'session.provider_failover',
      data: { from: 'claudecode', to: 'codex', mode: 'revert', stage: 'convert', reason: 'x'.repeat(300) }
    })
    const task = (events.find(event => event.type === 'renderer.task.update') as any).task
    expect(task.title).toBe('Stayed on Codex')
    expect(task.details[0].text).toMatch(/^The session could not be converted for Claude Code \(x{199}…\), so it stays on Codex\.$/)
  })

  it('keeps the upstream text for other failures', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      method: 'error',
      params: { error: { message: 'model error' }, willRetry: false }
    })
    expect(events.find(event => event.type === 'renderer.done')).toMatchObject({
      error: 'model error'
    })
  })
})

describe('CodexAppServerRendererEventMapper retryable errors', () => {
  it('does not fail the mapper on retryable Codex error notifications', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      method: 'error',
      params: {
        error: {
          message: 'Reconnecting... 1/5',
          additionalDetails: 'stream disconnected before completion: provider error'
        },
        willRetry: true
      }
    })
    expect(events.some(event => event.type === 'renderer.done')).toBe(false)
    expect(mapper.isDone()).toBe(false)
  })

  it('fails the mapper on non-retryable Codex error notifications', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process({
      method: 'error',
      params: {
        error: {
          message: 'Reconnecting... 5/5',
          additionalDetails: 'stream disconnected before completion: provider error'
        },
        willRetry: false
      }
    })
    const done = events.find(event => event.type === 'renderer.done')
    expect(mapper.isDone()).toBe(true)
    expect(done).toMatchObject({
      type: 'renderer.done',
      error:
        'Reconnecting... 5/5: stream disconnected before completion: provider error'
    })
  })
})

describe('background agent task cards', () => {
  it('tracks a Claude background agent from launch to its summary', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const item = {
      id: 'agent-1',
      type: 'dynamicToolCall',
      tool: 'BackgroundAgent',
      arguments: {
        description: 'Research card prices',
        subagent_type: 'general-purpose'
      }
    }

    expect(
      mapper.process({
        type: 'item.started',
        item: { ...item, status: 'inProgress' }
      })
    ).toContainEqual(
      expect.objectContaining({
        type: 'renderer.task.update',
        task: expect.objectContaining({
          id: 'agent-1',
          title: 'Agent: Research card prices',
          status: 'in_progress'
        })
      })
    )

    expect(
      mapper.process({
        type: 'item.completed',
        item: {
          ...item,
          status: 'completed',
          success: true,
          contentItems: [{ type: 'inputText', text: 'Prices are up 4%.' }]
        }
      })
    ).toContainEqual(
      expect.objectContaining({
        type: 'renderer.task.update',
        task: expect.objectContaining({
          id: 'agent-1',
          output: [expect.objectContaining({ text: 'Prices are up 4%.' })]
        })
      })
    )
  })
})

describe('CodexAppServerRendererEventMapper dynamic tool calls', () => {
  // harness-server sends every tool call of Hermes, and every Claude Code
  // tool other than Bash, as a dynamicToolCall item.
  const toolItem = (id: string, tool: string, args: Record<string, unknown>, extra = {}) => ({
    id,
    type: 'dynamicToolCall',
    tool,
    arguments: args,
    status: 'inProgress',
    ...extra
  })
  const started = (item: unknown) => ({
    method: 'item/started',
    params: { threadId: 'thread-1', turnId: 'turn-1', item }
  })
  const completed = (item: unknown) => ({
    method: 'item/completed',
    params: { threadId: 'thread-1', turnId: 'turn-1', item }
  })
  const taskUpdates = (chunks: any[], id: string) =>
    chunks.filter(chunk => chunk.type === 'task_update' && chunk.id === id)

  it('shows a Hermes terminal call as a numbered command, with its output', async () => {
    const terminal = toolItem('call-1', 'terminal', { command: 'git status --short' })
    const result = JSON.stringify({ output: ' M README.md\n', exit_code: 0, error: null })
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          started({ id: 'cmd-1', type: 'commandExecution', command: 'pnpm test' }),
          started(terminal),
          completed({
            ...terminal,
            status: 'completed',
            success: true,
            contentItems: [{ type: 'inputText', text: result }]
          })
        ]),
        { taskOutput: 'full' }
      )
    )

    const updates = taskUpdates(chunks, 'call-1')
    // Commands of both kinds share one count.
    expect(updates[0]).toMatchObject({
      title: '2. Command execution',
      status: 'in_progress',
      details: '```sh\ngit status --short\n```'
    })
    expect(updates.map(update => update.output).filter(Boolean).join('')).toContain('M README.md')
    expect(updates.at(-1)).toMatchObject({ status: 'complete' })
  })

  it('shows the exit code of a failed Hermes terminal call', async () => {
    const terminal = toolItem('call-1', 'terminal', { command: 'false' })
    const result = JSON.stringify({ output: '', exit_code: 1, error: 'command failed' })
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          completed({
            ...terminal,
            status: 'failed',
            success: false,
            contentItems: [{ type: 'inputText', text: result }]
          })
        ]),
        { taskOutput: 'full' }
      )
    )

    const output = taskUpdates(chunks, 'call-1')
      .map(update => update.output)
      .filter(Boolean)
      .join('')
    expect(output).toContain('exit code 1')
    expect(output).toContain('command failed')
  })

  it('points a clarify question to the reply instead of repeating it', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process(
      started(
        toolItem('call-2', 'clarify', {
          question: 'How should I reconcile #476 and #480?',
          choices: ['Close #480', 'Rebase #480 on #476']
        })
      )
    )
    expect(events).toContainEqual({
      type: 'renderer.task.update',
      task: {
        id: 'call-2',
        title: 'Ask a question',
        status: 'in_progress',
        details: [
          {
            type: 'text',
            text: 'The question and its 2 options are in the reply. Answer in this thread.'
          }
        ],
        output: undefined
      },
      flush: true
    })
  })

  it('names file, search, and web tools of Claude Code and Hermes', () => {
    const titles = [
      toolItem('a', 'Read', { file_path: 'src/app.ts' }),
      toolItem('b', 'write_file', { path: 'notes.md', content: 'x' }),
      toolItem('c', 'Edit', { file_path: 'src/app.ts', old_string: 'a', new_string: 'b' }),
      toolItem('d', 'search_files', { pattern: 'TODO' }),
      toolItem('e', 'WebSearch', { query: 'hermes agent' }),
      toolItem('f', 'web_extract', { urls: ['https://example.com'] }),
      toolItem('g', 'delegate_task', { goal: 'Review the diff' }),
      // Arguments can arrive as JSON text.
      toolItem('h', 'Read', JSON.stringify({ file_path: 'README.md' }) as any)
    ].flatMap(item =>
      new CodexAppServerRendererEventMapper()
        .process(started(item))
        .filter((event: any) => event.type === 'renderer.task.update')
        .map((event: any) => event.task.title)
    )
    expect(titles).toEqual([
      'Read src/app.ts',
      'Write notes.md',
      'Edit src/app.ts',
      'Search files',
      'Search the web',
      'Fetch web pages',
      'Start a subagent',
      'Read README.md'
    ])
  })

  it('does not show a reply twice when the harness resends its whole text', async () => {
    const clarify = toolItem('call-1', 'clarify', { question: 'Which PR?', choices: ['#480', '#476'] })
    const delta = (text: string) => ({
      method: 'item/agentMessage/delta',
      params: { threadId: 'thread-1', turnId: 'turn-1', itemId: 'msg-1', delta: text }
    })
    const reply = 'which pr did you mean? reply *#480* or *#476*.'
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          started(clarify),
          completed({ ...clarify, status: 'completed', success: true }),
          started({ id: 'msg-1', type: 'agentMessage', text: '' }),
          // As recorded from a Hermes turn: the streamed text starts with
          // newlines, and the trimmed text follows as one more delta.
          delta('\n\nwhich pr did you mean?'),
          delta(' reply *#480* or *#476*.'),
          delta(reply),
          completed({ id: 'msg-1', type: 'agentMessage', text: reply, phase: 'final_answer' }),
          {
            method: 'turn/completed',
            params: { threadId: 'thread-1', turn: { id: 'turn-1', items: [], status: 'completed', error: null } }
          }
        ])
      )
    )

    const text = chunks
      .filter(chunk => chunk.type === 'markdown_text')
      .map(chunk => (chunk as any).text)
      .join('')
    expect(text.trim()).toBe(reply)
  })

  it('shows an unknown tool with its arguments', () => {
    const mapper = new CodexAppServerRendererEventMapper()
    const events = mapper.process(started(toolItem('call-3', 'memory', { action: 'add' })))
    expect(events).toContainEqual({
      type: 'renderer.task.update',
      task: {
        id: 'call-3',
        title: 'Use memory',
        status: 'in_progress',
        details: [{ type: 'code', language: 'json', text: '{\n  "action": "add"\n}' }],
        output: undefined
      },
      flush: true
    })
  })
})

describe('summarizedTasks mode', () => {
  it('updates one rolling task card with activity summaries while hiding raw reasoning and tool calls', async () => {
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            method: 'item/reasoning/textDelta',
            params: { threadId: 't-1', turnId: 'turn-1', itemId: 'r-1', delta: 'Inspecting ' }
          },
          {
            method: 'item/reasoning/textDelta',
            params: { threadId: 't-1', turnId: 'turn-1', itemId: 'r-1', delta: 'the billing config.' }
          },
          {
            method: 'item/started',
            params: {
              threadId: 't-1',
              turnId: 'turn-1',
              item: { id: 'mcp-1', type: 'mcpToolCall', server: 'centaur', tool: 'centaur_search', status: 'inProgress' }
            }
          },
          {
            method: 'item/started',
            params: {
              threadId: 't-1',
              turnId: 'turn-1',
              item: { id: 'cmd-1', type: 'commandExecution', command: 'rg billing', status: 'inProgress' }
            }
          },
          {
            eventKind: 'session.activity_summary',
            data: { execution_id: 'exe-1', summary: "I'm checking the billing config" }
          },
          {
            eventKind: 'session.activity_summary',
            data: { execution_id: 'exe-1', summary: "I'm checking the billing config" }
          },
          {
            eventKind: 'session.activity_summary',
            data: { execution_id: 'exe-1', summary: 'I found two stale keys' }
          },
          {
            method: 'item/agentMessage/delta',
            params: { threadId: 't-1', turnId: 'turn-1', itemId: 'msg-1', delta: 'All done.' }
          },
          {
            eventKind: 'session.execution_completed',
            data: { execution_id: 'exe-1', result_text: 'All done.' }
          }
        ]),
        { summarizedTasks: true }
      )
    )

    const taskChunks = chunks.filter(
      (chunk): chunk is Extract<(typeof chunks)[number], { type: 'task_update' }> =>
        chunk.type === 'task_update'
    )
    expect(taskChunks).toEqual([
      {
        type: 'task_update',
        id: 'thinking',
        title: "I'm checking the billing config",
        status: 'in_progress'
      },
      {
        type: 'task_update',
        id: 'thinking',
        title: 'I found two stale keys',
        status: 'in_progress'
      },
      {
        type: 'task_update',
        id: 'thinking',
        title: 'I found two stale keys',
        status: 'complete'
      }
    ])
    expect(chunks).toContainEqual({ type: 'markdown_text', text: 'All done.' })
  })

  it('emits renderer.status alongside the single rolling task update', () => {
    const mapper = new CodexAppServerRendererEventMapper({ summarizedTasks: true })
    expect(
      mapper.process({
        type: 'item.reasoning.summaryTextDelta',
        itemId: 'r-1',
        summaryIndex: 0,
        delta: 'Internal reasoning should not emit a task.'
      })
    ).toEqual([])

    const statusEvents = mapper.process({
      eventKind: 'session.activity_summary',
      data: { execution_id: 'exe-1', summary: "I'm reviewing the logs" }
    })
    expect(statusEvents).toEqual([
      {
        type: 'renderer.status',
        status: "I'm reviewing the logs"
      },
      {
        type: 'renderer.task.update',
        task: {
          id: 'thinking',
          title: "I'm reviewing the logs",
          status: 'in_progress',
          details: undefined,
          output: undefined
        },
        flush: true
      }
    ])
  })

  it('emits no task cards when a turn completes without activity summaries', async () => {
    const chunks = await collect(
      codexAppServerToChatSdkStream(
        toAsyncIterable([
          {
            method: 'item/reasoning/textDelta',
            params: { threadId: 't-1', turnId: 'turn-1', itemId: 'r-1', delta: 'Quick thought.' }
          },
          {
            method: 'item/agentMessage/delta',
            params: { threadId: 't-1', turnId: 'turn-1', itemId: 'msg-1', delta: 'Quick answer.' }
          },
          {
            eventKind: 'session.execution_completed',
            data: { execution_id: 'exe-1', result_text: 'Quick answer.' }
          }
        ]),
        { summarizedTasks: true }
      )
    )

    expect(chunks).toEqual([{ type: 'markdown_text', text: 'Quick answer.' }])
  })
})
