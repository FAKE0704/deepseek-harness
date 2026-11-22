/**
 * Generic-job adaptation for bash process handles: the terminal outcome the
 * registry records, the pull sources it pumps, and the ring read a foreground
 * call renders when it stops waiting.
 *
 * @module @deepseek-ai/dsh-tool-bash/background
 */

import { readFileSync } from 'node:fs'
import type { SandboxMode } from '@deepseek-ai/dsh-sandbox'
import { escalationHintMarker, sandboxDenialMarker } from '@deepseek-ai/dsh-sandbox'
import type { ShellProcess, ShellSandboxInfo } from '@deepseek-ai/dsh-shell'
import type { JobChunk, JobHooks, JobOutcome, JobOutputSource } from '@deepseek-ai/dsh-jobs'

/** Job hooks plus the original error of a job that failed before its process produced an outcome. */
export interface ProcessJobHooks extends JobHooks {
  /**
   * The error that ended a `failed` job, kept with its own class and code;
   * undefined while the job runs and for a completed or killed job.
   * @returns the original failure, boxed so any thrown value is preserved.
   */
  failure(): { error: unknown } | undefined
}

/**
 * Sandbox facts worth the terminal detail: a runner that never ran the
 * command, or a denial (with the escalation hint this composition offers).
 * @param sandbox - settled sandbox facts, when this was a confined process.
 * @param escalationModes - escalation targets advertised by this composition.
 * @returns the markers to append, oldest first.
 */
function sandboxNotes(sandbox: ShellSandboxInfo | undefined, escalationModes: readonly SandboxMode[]): string[] {
  if (sandbox?.runnerFailed) {
    return [`[sandbox: the sandbox runner itself failed under ${sandbox.mode} mode — the command did not run; this is a sandbox problem, not a command failure]`]
  }
  if (sandbox?.denied) {
    const notes = [sandboxDenialMarker(sandbox.mode)]
    if (escalationModes.length > 0) notes.push(escalationHintMarker('command'))
    return notes
  }
  return []
}

/** Conventional shell exit status (`128 + signo`) back to a signal name. */
function exitStatusSignal(code: number): NodeJS.Signals | null {
  switch (code) {
    case 129: return 'SIGHUP'
    case 130: return 'SIGINT'
    case 137: return 'SIGKILL'
    case 143: return 'SIGTERM'
    default: return null
  }
}

/**
 * Map a settled background process onto the generic job-outcome vocabulary:
 * `killed` stays `killed` (detail: the signal when one is known), everything
 * else is `completed` with the exit code as detail. A nonzero command exit is
 * reported, not failed, exactly like the foreground rendering. Sandbox facts
 * join the detail, since a job's terminal reason is the one line every
 * reader — the model's status line, the roster row — shows.
 * @param proc - the settled process handle.
 * @param escalationModes - escalation targets advertised by this composition.
 * @returns the outcome for the `ctx.jobs` registration.
 */
export function processOutcome(
  proc: ShellProcess,
  escalationModes: readonly SandboxMode[] = [],
  cold = false,
): JobOutcome {
  // TODO(background-infrastructure-outcome): widen ShellProcess with an explicit
  // infrastructure-failure outcome, then map it to job `failed`. Restricted
  // runner failures expose sandbox.runnerFailed, but unconfined spawn failures
  // still alias a signal-less kill; real nonzero command exits must remain
  // `completed`.
  // A cold command runs under the anchor wrapper, so a signal death to the
  // command surfaces as the conventional 128+N shell exit status instead of
  // the wrapper itself being signalled. Map that back to the signal vocabulary
  // the job projection uses; a command that deliberately exits 143 is
  // indistinguishable at this layer and reads as a SIGTERM death (rare, and
  // the anchor file carries the same convention).
  const derivedSignal = cold && proc.signal === null && proc.exitCode !== null && proc.exitCode > 128
    ? exitStatusSignal(proc.exitCode)
    : null
  const signal = proc.signal ?? derivedSignal
  const base: JobOutcome = proc.status === 'killed' || derivedSignal !== null
    ? { status: 'killed', detail: signal !== null ? `signal: ${signal}` : 'killed before exit' }
    : { status: 'completed', detail: `exit code: ${proc.exitCode ?? 0}` }
  const notes = sandboxNotes(proc.sandbox, escalationModes)
  return notes.length === 0 ? base : { ...base, detail: `${base.detail}; ${notes.join(' ')}` }
}

/**
 * The process's non-consuming stream readers as registry pull sources. They
 * bind lazily because the process is spawned inside the starter, after the
 * registry admitted the job; a read before the spawn yields nothing, and the
 * pump keeps the model's consuming cursor untouched. A rejected spawn's
 * stderr reader carries the provider's `subprocess failed before reporting an
 * outcome: …` note.
 * @param proc - the started process's observed streams, once the starter has spawned it.
 * @returns one source per stream, stdout first.
 */
export function processSources(proc: () => Pick<ShellProcess, 'observed'> | undefined): JobOutputSource[] {
  const source = (channel: 'stdout' | 'stderr'): JobOutputSource => ({
    channel,
    read: (fromByte) => {
      const live = proc()
      return live === undefined ? { text: '', nextOffset: fromByte, lossy: false } : live.observed[channel].readFrom(fromByte)
    },
  })
  return [source('stdout'), source('stderr')]
}

/**
 * The ring chunks of one consuming registry read as the shell tools render a
 * process read: stdout chunks in order, then every stderr chunk in one
 * `[stderr]` section, so the output a foreground call hands over when it
 * stops waiting reads exactly like the `job_output` reads that follow it.
 * @param chunks - the chunks since the model cursor, in offset order.
 * @returns the delta text, possibly empty.
 */
export function ringDelta(chunks: readonly JobChunk[]): string {
  const out = chunks.filter(chunk => chunk.channel !== 'stderr').map(chunk => chunk.text).join('')
  const err = chunks.filter(chunk => chunk.channel === 'stderr').map(chunk => chunk.text).join('')
  const separator = out.length > 0 && !out.endsWith('\n') ? '\n' : ''
  return out + (err.length > 0 ? `${separator}[stderr]\n${err}` : '')
}

/**
 * Adapt asynchronous shell preparation after job admission without exposing a partial process.
 * @param start - starts the process with job-owned cancellation.
 * @param outcome - projects the settled process into the job outcome.
 * @returns synchronous job hooks whose completion includes preparation and process settlement,
 *   and the original error of a failed preparation for a caller that reports it.
 */
export function processJob(
  start: (signal: AbortSignal) => Promise<ShellProcess>,
  outcome: (process: ShellProcess) => JobOutcome,
): ProcessJobHooks {
  const controller = new AbortController()
  let process: ShellProcess | undefined
  let failure: { error: unknown } | undefined
  const done: Promise<JobOutcome> = (async () => {
    try {
      process = await start(controller.signal)
      try {
        if (controller.signal.aborted) process.kill()
      } finally {
        await process.done
      }
      return outcome(process)
    } catch (error: unknown) {
      const killed = controller.signal.aborted && process === undefined
      if (!killed) failure = { error }
      return {
        status: killed ? 'killed' : 'failed',
        detail: error instanceof Error ? error.message : String(error),
      }
    }
  })()
  return {
    cancel: (reason) => {
      if (controller.signal.aborted) return
      controller.abort(reason)
      process?.kill()
    },
    done,
    // Cold separation: release the managed range without terminating it, so
    // the detached command keeps running for a later generation to adopt.
    detach: () => {
      process?.detach?.()
    },
    failure: () => failure,
  }
}

/**
 * The `/proc/<pid>/stat` start time of one process (Linux), used to pin a
 * detached job identity against pid reuse. Other platforms report undefined
 * and adoption falls back to a bare liveness check.
 * @param pid - process id.
 * @returns the start time in clock ticks, or undefined.
 */
export function processStartTime(pid: number): number | undefined {
  try {
    const stat = readFileSync(`/proc/${String(pid)}/stat`, 'utf8')
    const tail = stat.slice(stat.lastIndexOf(')') + 2).split(' ')
    const start = Number(tail[19])
    return Number.isSafeInteger(start) && start > 0 ? start : undefined
  } catch {
    return undefined
  }
}
