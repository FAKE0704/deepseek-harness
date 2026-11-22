import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { spawn } from 'node:child_process'
import { describe, expect, it, onTestFinished } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies, unsupportedInbox, unsupportedModel } from '@deepseek-ai/dsh-agent-loop-testkit'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { LlmAdapter, type LlmResolvedModelInfo, type StreamChunk } from '@deepseek-ai/dsh-llm'
import { Session, SessionId } from '@deepseek-ai/dsh-session'
import { JobId } from '@deepseek-ai/dsh-jobs'
import LocalJobRegistry from '@deepseek-ai/dsh-jobs-local'
import { HarnessSdkJsonRpcServer } from '../src/server.ts'
import { createColdPaths, processStartTime, writeColdRecord, COLD_RECORD_VERSION } from '../../../jobs/jobs-local/src/cold.ts'

class UnusedModel extends LlmAdapter {
  override resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    return Promise.resolve({ provider, id: model, name: model })
  }

  async *stream(): AsyncIterable<StreamChunk> {
    throw new Error('jobs RPCs must not call the model')
  }
}

function stubAgent(ctx: Context, rawId: string): Agent {
  const id = SessionId(rawId)
  const scopeFiber = ctx.plugin(() => {})
  return {
    id,
    options: {},
    session: Session.create(id),
    model: unsupportedModel(),
    inbox: unsupportedInbox(),
    status: 'idle',
    ctx: scopeFiber.ctx,
    send: () => {},
    followup: () => {},
    steer: () => ({ outcome: Promise.resolve({ status: 'rejected' as const }) }),
    inject: () => {},
    cancel() {},
    runMaintenance: <T>(job: (signal: AbortSignal) => Promise<T>) => job(new AbortController().signal),
    whenIdle() { return Promise.resolve() },
  } satisfies Agent
}

async function setup(coldRoot?: string) {
  const ctx = new Context()
  onTestFinished(() => ctx.fiber.dispose())
  await mountAgentLoopTestDependencies(ctx, { workingDirectory: true })
  await ctx.plugin(AgentLoop, { agents: [] })
  await ctx.plugin(LocalJobRegistry, coldRoot === undefined ? {} : { coldRoot })
  ctx.jobs.attachController('test-controller')
  ctx.llm.registerAdapter(['mock'], new UnusedModel())
  const server = new HarnessSdkJsonRpcServer(ctx, {
    request: async () => { throw new Error('the jobs RPC path must not call the host') },
    notify: () => {},
  })
  onTestFinished(async () => { await server.shutdown() })
  await server.initialize({ cwd: process.cwd(), provider: 'mock', model: 'mock' })
  return { ctx, server }
}

async function waitFor(predicate: () => boolean, timeoutMs = 5_000): Promise<void> {
  const started = Date.now()
  while (!predicate()) {
    if (Date.now() - started > timeoutMs) throw new Error('condition not reached in time')
    await new Promise(resolve => setTimeout(resolve, 20))
  }
}

describe('SDK job inventory and sweep RPCs', () => {
  it('lists only unsettled jobs with their running time', async () => {
    const { ctx, server } = await setup()
    let settle!: (value: { status: 'killed' }) => void
    const done = new Promise<{ status: 'killed' }>((resolve) => { settle = resolve })
    const id = ctx.jobs.start({
      kind: 'bash',
      label: 'sleep 30',
      run: () => ({ done, cancel: () => { settle({ status: 'killed' }) } }),
    })

    const inventory = await server.handleRequest('jobs/inventory', { sessionId: 'sess-x' }) as {
      jobs: { id: string; kind: string; status: string; runningMs: number; detached?: boolean }[]
    }
    expect(inventory.jobs).toHaveLength(1)
    expect(inventory.jobs[0]).toMatchObject({ id, kind: 'bash', status: 'running' })
    expect(inventory.jobs[0]!.runningMs).toBeGreaterThanOrEqual(0)

    ctx.jobs.kill(id)
    await waitFor(() => {
      const job = ctx.jobs.get(id)
      return job.status === 'killed'
    })
    const after = await server.handleRequest('jobs/inventory', { sessionId: 'sess-x' }) as { jobs: unknown[] }
    expect(after.jobs).toEqual([])
  })

  it('validates params instead of inventing a session or an age', async () => {
    const { server } = await setup()
    await expect(server.handleRequest('jobs/inventory', {})).rejects.toThrow('non-empty sessionId')
    await expect(server.handleRequest('jobs/sweep', { maxAgeMs: 0 })).rejects.toThrow('positive number')
    await expect(server.handleRequest('jobs/sweep', { retentionMs: -1 })).rejects.toThrow('positive number')
  })

  it('sweeps a vanished durable record through the RPC', async () => {
    const root = mkdtempSync(join(tmpdir(), 'dsh-sdk-jobs-'))
    onTestFinished(() => rmSync(root, { recursive: true, force: true }))
    const { server } = await setup(root)
    const paths = createColdPaths(root, 'sess-x', 'bash-gone')
    const dead = spawn('bash', ['-c', 'exit 0'], { detached: true, stdio: 'ignore' })
    await new Promise(resolve => dead.once('exit', resolve))
    writeColdRecord(paths, {
      version: COLD_RECORD_VERSION,
      jobId: 'bash-gone', owner: 'sess-x', kind: 'bash', label: 'gone',
      startedAt: Date.now() - 5_000, updatedAt: Date.now(),
      stdoutPath: paths.stdoutPath, stderrPath: paths.stderrPath, exitPath: paths.exitPath,
      pid: dead.pid as number, pidStartTime: processStartTime(dead.pid as number),
    })
    const result = await server.handleRequest('jobs/sweep', {}) as { swept: { jobId: string; action: string }[] }
    expect(result.swept).toContainEqual(expect.objectContaining({ jobId: 'bash-gone', action: 'settled' }))
  })

  it('reports a detached job adopted from durable state', async () => {
    const root = mkdtempSync(join(tmpdir(), 'dsh-sdk-jobs-'))
    onTestFinished(() => rmSync(root, { recursive: true, force: true }))
    const { ctx, server } = await setup(root)
    await ctx.agents.register(stubAgent(ctx, 'sess-detached'))
    const paths = createColdPaths(root, 'sess-detached', 'bash-detached')
    const child = spawn('bash', ['-c', 'sleep 30'], { detached: true, stdio: 'ignore' })
    const pid = child.pid as number
    onTestFinished(() => { try { process.kill(-pid, 'SIGKILL') } catch { /* already gone */ } })
    writeColdRecord(paths, {
      version: COLD_RECORD_VERSION,
      jobId: 'bash-detached', owner: 'sess-detached', kind: 'bash', label: 'detached',
      startedAt: Date.now() - 1_000, updatedAt: Date.now(),
      stdoutPath: paths.stdoutPath, stderrPath: paths.stderrPath, exitPath: paths.exitPath,
      pid,
      ...processStartTime(pid) !== undefined ? { pidStartTime: processStartTime(pid) as number } : {},
      gen: { pid: 99_999_999, startedAt: Date.now() - 1_000 },
    })
    const inventory = await server.handleRequest('jobs/inventory', { sessionId: 'sess-detached' }) as {
      jobs: { id: string; detached?: boolean }[]
    }
    expect(inventory.jobs).toContainEqual(expect.objectContaining({ id: 'bash-detached', detached: true }))
    ctx.jobs.kill(JobId('bash-detached'), SessionId('sess-detached'))
    await waitFor(() => !(() => {
      try { process.kill(pid, 0); return true } catch { return false }
    })())
  })
})
