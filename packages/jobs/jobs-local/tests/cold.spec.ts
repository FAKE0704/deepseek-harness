import { closeSync, existsSync, mkdtempSync, openSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { spawn } from 'node:child_process'
import type { ChildProcess } from 'node:child_process'
import { afterEach, describe, expect, it } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { Session, SessionId } from '@deepseek-ai/dsh-session'
import AgentRegistry from '@deepseek-ai/dsh-agent'
import type { Agent } from '@deepseek-ai/dsh-agent'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import type { JobHandle, JobHooks, JobOutcome, JobSpec } from '@deepseek-ai/dsh-jobs'
import LocalJobRegistry from '@deepseek-ai/dsh-jobs-local'
import { unsupportedInbox, unsupportedModel } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  createColdPaths, processAlive, processStartTime, readColdRecord, writeColdRecord, COLD_RECORD_VERSION,
} from '../src/cold.ts'

const roots: string[] = []
const cleanups: (() => Promise<void>)[] = []

afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) {
    try { await cleanup() } catch { /* best-effort test cleanup */ }
  }
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true })
})

function coldRoot(): string {
  const root = mkdtempSync(join(tmpdir(), 'dsh-cold-test-'))
  roots.push(root)
  return root
}

function stubAgent(ctx: Context, rawId: string): Agent {
  const id = SessionId(rawId)
  const session = Session.create(id)
  const scopeFiber = ctx.plugin(() => {})
  return {
    id,
    options: {},
    session,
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

async function harness(root: string) {
  const ctx = new Context()
  await ctx.plugin(SessionProjectionRegistry)
  await ctx.plugin(AgentRegistry)
  await ctx.plugin(LocalJobRegistry, { coldRoot: root, pumpPollMs: 20 })
  ctx.jobs.attachController('test-controller')
  return ctx
}

async function liveAgent(ctx: Context, rawId: string): Promise<Agent> {
  const agent = stubAgent(ctx, rawId)
  await ctx.agents.register(agent)
  return agent
}

/** Spawn a detached command whose stdio is the job's whole-stream files. */
function spawnWriter(paths: { stdoutPath: string; stderrPath: string }, script: string): ChildProcess {
  const stdout = openSync(paths.stdoutPath, 'w')
  const stderr = openSync(paths.stderrPath, 'w')
  try {
    return spawn('bash', ['-c', script], { detached: true, stdio: ['ignore', stdout, stderr] })
  } finally {
    closeSync(stdout)
    closeSync(stderr)
  }
}

interface ColdProducer {
  spec: JobSpec
  child(): ChildProcess
  exited(): Promise<number | null>
}

/** A cold producer over one detached process; its detach hook intentionally does not kill. */
function coldProducer(owner: Agent, script: string): ColdProducer {
  let child: ChildProcess | undefined
  let exitedResolve!: (code: number | null) => void
  const exited = new Promise<number | null>((resolve) => { exitedResolve = resolve })
  let settle!: (outcome: JobOutcome) => void
  const done = new Promise<JobOutcome>((resolve) => { settle = resolve })
  const spec: JobSpec = {
    kind: 'bash',
    label: 'cold writer',
    owner: owner.id,
    cold: {},
    run: (job: JobHandle): JobHooks => {
      const paths = job.cold
      if (paths === undefined) throw new Error('cold handle missing')
      child = spawnWriter(paths, script)
      const pid = child.pid
      if (pid === undefined) throw new Error('spawn produced no pid')
      job.cold?.started({
        pid,
        ...processStartTime(pid) !== undefined ? { pidStartTime: processStartTime(pid) as number } : {},
      })
      child.once('exit', (code) => {
        exitedResolve(code)
        settle({ status: 'completed', detail: `exit code: ${String(code ?? 0)}` })
      })
      return {
        done,
        cancel: () => { child?.kill('SIGTERM') },
        detach: () => { /* the process is already detached; nothing to release here */ },
      }
    },
  }
  return {
    spec,
    child: () => {
      if (child === undefined) throw new Error('producer did not spawn')
      return child
    },
    exited: () => exited,
  }
}

async function waitFor(predicate: () => boolean, timeoutMs = 5_000): Promise<void> {
  const started = Date.now()
  while (!predicate()) {
    if (Date.now() - started > timeoutMs) throw new Error('condition not reached in time')
    await new Promise(resolve => setTimeout(resolve, 20))
  }
}

function joined(view: { chunks: readonly { text: string }[] }): string {
  return view.chunks.map(chunk => chunk.text).join('')
}

describe('cold-separated jobs', () => {
  it('keeps the process alive across registry disposal and adopts its output', async () => {
    const root = coldRoot()
    const ctx = await harness(root)
    cleanups.push(async () => { await ctx.fiber.dispose() })
    const owner = await liveAgent(ctx, 'cold-owner')
    const producer = coldProducer(owner, "printf 'one\\n'; sleep 0.4; printf 'two\\n'")
    const id = ctx.jobs.start(producer.spec)
    const child = producer.child()
    const pid = child.pid as number

    await waitFor(() => existsSync(join(root, 'cold-owner', id, 'stdout.log'))
      && readFileSync(join(root, 'cold-owner', id, 'stdout.log'), 'utf8').includes('one'))
    await ctx.fiber.dispose()
    cleanups.splice(cleanups.length - 1, 1)

    expect(processAlive(pid)).toBe(true)

    const next = await harness(root)
    cleanups.push(async () => { await next.fiber.dispose() })
    const nextOwner = await liveAgent(next, 'cold-owner')
    // Adopt while the process still runs: the first read is the live view.
    const first = next.jobs.read(id, nextOwner.id)
    expect(joined(first)).toContain('one')
    await producer.exited()
    await waitFor(() => existsSync(join(root, 'cold-owner', id, 'exit.json')))
    const view = await next.jobs.wait(id, 8_000, nextOwner.id)
    expect(view.status).toBe('completed')
    expect(view.detached).toBe(true)
    expect(view.output.spillPaths).toContain(join(root, 'cold-owner', id, 'stdout.log'))
    const second = next.jobs.read(id, nextOwner.id)
    expect(joined(second)).toContain('two')
    expect(joined(second)).not.toContain('one')
  }, 20_000)

  it('kills an adopted detached job through the registry', async () => {
    const root = coldRoot()
    const ctx = await harness(root)
    cleanups.push(async () => { await ctx.fiber.dispose() })
    const owner = await liveAgent(ctx, 'cold-kill')
    const producer = coldProducer(owner, 'sleep 30')
    const id = ctx.jobs.start(producer.spec)
    const pid = producer.child().pid as number
    await waitFor(() => processAlive(pid))
    await ctx.fiber.dispose()
    cleanups.splice(cleanups.length - 1, 1)

    const next = await harness(root)
    cleanups.push(async () => { await next.fiber.dispose() })
    const nextOwner = await liveAgent(next, 'cold-kill')
    expect(next.jobs.list(nextOwner.id).find(job => job.id === id)?.status).toBe('running')
    expect(next.jobs.kill(id, nextOwner.id)).toBe('requested')
    const view = await next.jobs.wait(id, 5_000, nextOwner.id)
    expect(view.status).toBe('killed')
    await waitFor(() => !processAlive(pid))
  }, 20_000)

  it('sweeps vanished, orphaned, and expired durable records', async () => {
    const root = coldRoot()
    const ctx = await harness(root)
    cleanups.push(async () => { await ctx.fiber.dispose() })
    const owner = await liveAgent(ctx, 'cold-sweep')
    const ownerId = owner.id

    // Vanished: the recorded pid is already gone.
    const vanished = createColdPaths(root, ownerId, 'bash-vanished')
    const dead = spawn('bash', ['-c', 'exit 0'], { detached: true, stdio: 'ignore' })
    await new Promise(resolve => dead.once('exit', resolve))
    writeColdRecord(vanished, {
      version: COLD_RECORD_VERSION,
      jobId: 'bash-vanished', owner: ownerId, kind: 'bash', label: 'vanished',
      startedAt: Date.now() - 5_000, updatedAt: Date.now(),
      stdoutPath: vanished.stdoutPath, stderrPath: vanished.stderrPath, exitPath: vanished.exitPath,
      pid: dead.pid as number, pidStartTime: processStartTime(dead.pid as number),
    })

    // Orphan: alive, no live generation, older than the cap.
    const orphan = createColdPaths(root, ownerId, 'bash-orphan')
    const orphanChild = spawnWriter(orphan, 'sleep 30')
    const orphanPid = orphanChild.pid as number
    writeColdRecord(orphan, {
      version: COLD_RECORD_VERSION,
      jobId: 'bash-orphan', owner: ownerId, kind: 'bash', label: 'orphan',
      startedAt: Date.now() - 120_000, updatedAt: Date.now(),
      stdoutPath: orphan.stdoutPath, stderrPath: orphan.stderrPath, exitPath: orphan.exitPath,
      pid: orphanPid,
      ...processStartTime(orphanPid) !== undefined ? { pidStartTime: processStartTime(orphanPid) as number } : {},
      gen: { pid: 99_999_999, startedAt: Date.now() - 120_000 },
    })

    // Expired: settled long ago.
    const expired = createColdPaths(root, ownerId, 'bash-expired')
    writeColdRecord(expired, {
      version: COLD_RECORD_VERSION,
      jobId: 'bash-expired', owner: ownerId, kind: 'bash', label: 'expired',
      startedAt: Date.now() - 1_000_000, updatedAt: Date.now(),
      stdoutPath: expired.stdoutPath, stderrPath: expired.stderrPath, exitPath: expired.exitPath,
      settled: { status: 'completed', finishedAt: Date.now() - 172_800_000, cause: 'producer' },
    })

    const result = await ctx.jobs.sweepColdJobs({ maxAgeMs: 60_000, retentionMs: 86_400_000 })
    const actions = new Map(result.swept.map(entry => [entry.jobId, entry.action]))
    expect(actions.get('bash-vanished')).toBe('settled')
    expect(actions.get('bash-orphan')).toBe('killed')
    expect(actions.get('bash-expired')).toBe('pruned')

    expect(readColdRecord(vanished.metaPath)?.settled?.status).toBe('failed')
    expect(readColdRecord(orphan.metaPath)?.settled?.status).toBe('killed')
    await waitFor(() => !processAlive(orphanPid))
    await waitFor(() => !existsSync(expired.metaPath))
  }, 20_000)
})
