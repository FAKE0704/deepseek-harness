/**
 * Local Service Provider for the bash capability seam over the subprocess
 * capability seam. Public commands run as `bash -c` in a provider-managed range
 * through `ctx.subprocess`; subclasses may reuse the same mechanics with an
 * explicit argv. This executor owns command defaulting, deadlines and cause
 * classification, the model-friendly terminal environment, and the model-facing
 * stdout/stderr merge for background reads. Execution policy belongs in
 * `tools/pre-execute` or a sandboxing executor.
 * @module @deepseek-ai/dsh-bash-local
 */

import type { Volatile } from '@deepseek-ai/cordis'
import { Context } from '@deepseek-ai/cordis'
import z from '@deepseek-ai/schemastery'
import { closeSync, fstatSync, openSync, readSync } from 'node:fs'
import { ShellExecutor } from '@deepseek-ai/dsh-shell'
import type { ShellExecRequest, ShellExecSpec, ShellExecution, ShellProcess, ShellProcessRead, ShellRunResult, CollectedOutput } from '@deepseek-ai/dsh-shell'
import {
  stripNodeOptionsHeapCap,
  type SubprocessCollect,
  type SubprocessHandle,
  type SubprocessOutputReader,
  type SubprocessSpawnSpec,
} from '@deepseek-ai/dsh-subprocess'
import { clampTimeout, deadline, MAX_TIMER_DELAY_MS, timeoutOf } from '@deepseek-ai/dsh-timeout'

/**
 * Model-friendly environment overrides: disable colors, pagers, and
 * interactive terminal features that would garble tool output (the same set
 * Codex hardcodes; Claude Code achieves it via TERM=dumb). Bash-tool policy —
 * merged first into the spawn's explicit env, so a trusted caller's own entry
 * still wins; the subprocess service applies its credential scrub independently.
 */
export const ENV_OVERRIDES = {
  NO_COLOR: '1',
  TERM: 'dumb',
  PAGER: 'cat',
  GIT_PAGER: 'cat',
} as const

/**
 * Ambient env knob: the heap ceiling (MiB) a spawned tool command gets by default.
 * `0` disables the default entirely (the inherited harness ceiling is still stripped, so
 * the command falls back to the runtime's own default); non-numeric or sub-floor values
 * are treated as typos and fall back to {@link DEFAULT_SHELL_HEAP_MB}.
 */
export const SHELL_HEAP_ENV = 'DSH_SHELL_HEAP_MB'

/**
 * Default heap ceiling (MiB) for tool commands when {@link SHELL_HEAP_ENV} is unset.
 * Tool commands (`tsc`, a project build, a test runner) are workloads, not the agent
 * kernel: they need the headroom a build expects, so the process default matches the
 * CI heavy-slot tier (1024MiB) instead of the runtime default that also scales down
 * under a cgroup limit.
 */
export const DEFAULT_SHELL_HEAP_MB = 1024

/**
 * Floor for {@link SHELL_HEAP_ENV} (MiB): below this the value is almost certainly a
 * typo, and honouring it would make every tool command die on start-up. Mirrors the
 * harness-side floor for its own tier knob.
 */
export const MIN_SHELL_HEAP_MB = 64

/**
 * Resolve the explicit `NODE_OPTIONS` heap ceiling for a spawned command.
 * @returns the ceiling in MiB, or `0` when the default is switched off.
 */
export function resolveShellHeapMb(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env[SHELL_HEAP_ENV]
  const cur = typeof raw === 'string' ? raw.trim() : ''
  if (!/^\d+$/.test(cur)) return DEFAULT_SHELL_HEAP_MB
  const mb = Number(cur)
  if (mb === 0) return 0
  if (mb < MIN_SHELL_HEAP_MB) return DEFAULT_SHELL_HEAP_MB
  return mb
}

/**
 * The explicit `NODE_OPTIONS` entry for a spawned command: the ambient
 * `NODE_OPTIONS` minus any V8 heap ceiling, plus this tool process' own ceiling
 * ({@link DEFAULT_SHELL_HEAP_MB}, knob {@link SHELL_HEAP_ENV}).
 *
 * Two scopes, deliberately separated: the harness itself runs under a
 * deployment-selected cap so a runaway agent loop stays bounded, while a command the
 * model runs through a shell (`tsc`, a project build, a test runner) that inherited that
 * cap would die with a heap-limit OOM while the machine still has memory to spare.
 * Stripping alone leaves such a command on the runtime default, which shrinks with a
 * cgroup limit and is not a build-sized budget — hence the explicit ceiling.
 *
 * Merged before the caller's `env`, so an explicit `spec.env.NODE_OPTIONS` still wins,
 * and a command-level `NODE_OPTIONS=--max-old-space-size=…` prefix can raise the cap
 * again. Every non-heap ambient flag passes through verbatim.
 */
function shellNodeOptions(): { NODE_OPTIONS?: string } {
  const inherited = process.env.NODE_OPTIONS
  const rest = inherited === undefined ? '' : stripNodeOptionsHeapCap(inherited)
  const mb = resolveShellHeapMb(process.env)
  if (mb === 0) return inherited === undefined ? {} : { NODE_OPTIONS: rest }
  const flag = `--max-old-space-size=${mb}`
  return { NODE_OPTIONS: rest === '' ? flag : `${rest} ${flag}` }
}

/** Default SIGTERM→SIGKILL grace period (the `graceMs` config; matches OpenCode's 3s). */
const DEFAULT_GRACE_MS = 3_000

/** Default per-stream spill cap (the `maxSpillBytes` config). */
const DEFAULT_MAX_SPILL_BYTES = 64 * 1024 * 1024

/** Validated plugin configuration with live command budgets. */
export interface Config {
  /** Default working directory for commands (default: process.cwd()). */
  cwd: Volatile<string | undefined>
  /** Default foreground timeout in milliseconds. */
  timeoutMs: Volatile<number>
  /** Upper bound for per-call timeout overrides. */
  maxTimeoutMs: Volatile<number>
  /** Per-stream in-memory output cap; overflow spills to a temp file. */
  maxOutputBytes: Volatile<number>
  /** Per-stream spill-file cap; larger streams retain only their in-memory tail. */
  maxSpillBytes: Volatile<number>
  /** Grace period for kill escalation and inherited pipes; at most `MAX_TIMER_DELAY_MS`. */
  graceMs: Volatile<number>
}

/** Read at most the last `maxBytes` of one file as UTF-8 text; missing files read as empty. */
function readFileTail(path: string, maxBytes: number): string {
  let fd: number
  try {
    fd = openSync(path, 'r')
  } catch {
    return ''
  }
  try {
    const size = fstatSync(fd).size
    const length = Math.min(size, maxBytes)
    const buffer = Buffer.alloc(length)
    if (length > 0) readSync(fd, buffer, 0, length, size - length)
    return buffer.toString('utf8')
  } catch {
    return ''
  } finally {
    closeSync(fd)
  }
}

/** Project a settled collect-mode reader into the final CollectedOutput shape. */
function finalOutput(reader: SubprocessOutputReader): CollectedOutput {
  const read = reader.readFrom(0)
  return {
    text: read.text,
    truncated: read.lossy,
    ...read.spillPath !== undefined ? { spillPath: read.spillPath } : {},
  }
}

function assertPositiveFinite(name: string, value: number): void {
  if (!Number.isFinite(value) || value <= 0) {
    throw new Error(`bash-local: ${name} must be a positive finite number`)
  }
}

/**
 * Reject a resolved section this executor could not run with. The schema
 * expresses neither "positive and finite" nor the timer bound `graceMs` has to
 * fit, so a stored value that cannot be used fails at the next command.
 * @param config - the live configuration, schema-valid by construction.
 * @throws Error naming the field that cannot be used.
 */
export function assertServiceableBashConfig(config: Config): void {
  assertPositiveFinite('timeoutMs', config.timeoutMs.get())
  assertPositiveFinite('maxTimeoutMs', config.maxTimeoutMs.get())
  assertPositiveFinite('maxOutputBytes', config.maxOutputBytes.get())
  assertPositiveFinite('maxSpillBytes', config.maxSpillBytes.get())
  assertPositiveFinite('graceMs', config.graceMs.get())
  if (config.graceMs.get() > MAX_TIMER_DELAY_MS) {
    throw new Error(`bash-local: graceMs must be no greater than ${MAX_TIMER_DELAY_MS}`)
  }
}

/**
 * Local bash executor over `ctx.subprocess`. Bounded output, spill files,
 * managed-range SIGTERM→SIGKILL escalation, and quiescence are the subprocess
 * service's mechanics; this executor supplies their configured budgets per spawn, so a
 * still-running background process stays managed (killed and joined at
 * composition teardown) even across an executor reload.
 */
export class LocalBashExecutor extends ShellExecutor {
  static inject = ['subprocess']

  static Config = z.object({
    cwd: z.string().volatile(),
    timeoutMs: z.number().default(120_000).volatile(),
    maxTimeoutMs: z.number().default(600_000).volatile(),
    maxOutputBytes: z.number().default(64_000).volatile(),
    maxSpillBytes: z.number().default(DEFAULT_MAX_SPILL_BYTES).volatile(),
    graceMs: z.number().default(DEFAULT_GRACE_MS).volatile(),
  })

  constructor(ctx: Context, readonly config: Config) {
    super(ctx)
  }

  /**
   * Resolve a request into a fully-specified spec: fill `workdir` from
   * `config.cwd` (else `process.cwd()`), and `timeoutMs` from
   * `config.timeoutMs`, capped at `config.maxTimeoutMs`. The tool layer calls
   * this before {@link execute}, so it receives explicit values and never
   * re-defaults.
   */
  resolve(request: ShellExecRequest): ShellExecSpec {
    assertServiceableBashConfig(this.config)
    const timeoutMs = clampTimeout(
      request.timeoutMs,
      this.config.timeoutMs.get(),
      this.config.maxTimeoutMs.get(),
      'bash-local: request.timeoutMs',
    )
    const stdoutMaxBytes = request.stdoutMaxBytes ?? this.config.maxOutputBytes.get()
    assertPositiveFinite('request.stdoutMaxBytes', stdoutMaxBytes)
    return {
      command: request.command,
      workdir: request.workdir ?? this.config.cwd.get() ?? process.cwd(),
      timeoutMs,
      onExpiry: request.onExpiry ?? 'kill',
      stdoutMaxBytes,
      ...request.signal ? { signal: request.signal } : {},
      // Carry stdin/ordinary env/trusted dshEnv through verbatim — optional,
      // no config default. The subprocess service owns the scrub and merge order.
      ...request.stdin !== undefined ? { stdin: request.stdin } : {},
      ...request.env !== undefined ? { env: request.env } : {},
      ...request.dshEnv !== undefined ? { dshEnv: request.dshEnv } : {},
      // Carry a sandbox policy through verbatim: this executor never
      // confines, so the field is inert here (the seam contract) — a
      // sandboxing subclass overrides resolve() to stamp its default instead.
      sandboxPolicy: request.sandboxPolicy,
      ...request.stdoutFile !== undefined ? { stdoutFile: request.stdoutFile } : {},
      ...request.stderrFile !== undefined ? { stderrFile: request.stderrFile } : {},
    }
  }

  /** Map one resolved bash spec and explicit argv onto a fully-specified subprocess spawn. */
  // XXX(stateful-shell): evaluate persistent cwd or PTY sessions when workflows require shell state.
  private spawnSpec(
    spec: ShellExecSpec,
    argv: readonly string[],
    stdoutMaxBytes: number,
    signal: AbortSignal | undefined,
  ): SubprocessSpawnSpec {
    const collect = (maxBytes: number): SubprocessCollect =>
      ({ maxBytes, spill: { maxBytes: this.config.maxSpillBytes.get() } })
    return {
      argv,
      cwd: spec.workdir,
      stdio: {
        stdin: spec.stdin !== undefined ? { data: spec.stdin } : 'ignore',
        stdout: spec.stdoutFile !== undefined ? { file: spec.stdoutFile } : collect(stdoutMaxBytes),
        stderr: spec.stderrFile !== undefined ? { file: spec.stderrFile } : collect(this.config.maxOutputBytes.get()),
      },
      graceMs: this.config.graceMs.get(),
      signal,
      // One explicit env map for the seam, layered so the trusted dshEnv
      // snapshot beats both the caller's env and the terminal overrides; the
      // subprocess service merges the whole map after its ambient scrub. The
      // parent's heap ceiling is dropped first so tool commands start from a
      // default heap unless the caller or the command itself raises one.
      env: { ...ENV_OVERRIDES, ...shellNodeOptions(), ...spec.env, ...spec.dshEnv },
    }
  }

  /** The collect-mode readers the executor itself requested (present by construction). */
  private static collected(handle: SubprocessHandle): { stdout: SubprocessOutputReader; stderr: SubprocessOutputReader } {
    const { stdout, stderr } = handle.collected
    /* v8 ignore start -- collect dispositions expose both readers by the seam contract; defensive. */
    if (stdout === undefined || stderr === undefined) {
      throw new Error('bash-local: subprocess implementation dropped a requested collect stream')
    }
    /* v8 ignore stop */
    return { stdout, stderr }
  }

  async execute(spec: ShellExecSpec): Promise<ShellExecution> {
    return this.executeArgv(spec, ['bash', '-c', spec.command])
  }

  /**
   * Execute an explicit argv with the lifecycle, environment, output,
   * deadline, and cancellation semantics of this executor. Subclasses use this
   * after replacing the public command's shell argv at an execution boundary.
   * @param spec - resolved execution settings and caller-owned command metadata.
   * @param argvOrPrepare - exact argv, or preparation using the execution cancellation signal.
   * @param onStarted - installs provider facts synchronously before the handle can settle.
   * @returns the live execution handle; spawn rejection settles the handle as
   *   killed while `result()` carries the same failure as its rejection.
   */
  protected async executeArgv(
    spec: ShellExecSpec,
    argvOrPrepare: readonly string[] | ((signal: AbortSignal) => Promise<readonly string[]>),
    onStarted?: (process: ShellExecution) => void,
  ): Promise<ShellExecution> {
    // Deadline wiring by expiry policy. Each arm supplies the spawn signal,
    // the result projection's first-cause classification, and the disarm the
    // settlement continuation runs. `ShellExpiryPolicy` has exactly these two
    // members, so the `else` arm is `'none'`.
    let spawnSignal: AbortSignal | undefined
    let classify: () => { timedOut: boolean; aborted: boolean }
    let disarm = (): void => {}
    if (spec.onExpiry === 'kill') {
      // One fused deadline combines timeout and upstream cancellation; only
      // this executor's timeout reason counts as timedOut, outer deadlines as aborts.
      const d = deadline(spec.signal, spec.timeoutMs, 'BASH_TIMEOUT')
      spawnSignal = d.signal
      classify = () => {
        const timedOut = timeoutOf(d.signal, 'BASH_TIMEOUT') !== undefined
        return { timedOut, aborted: d.signal.aborted && !timedOut }
      }
      disarm = () => { d[Symbol.dispose]() }
    } else {
      // No deadline: callers stop the process through kill() or spec.signal.
      spawnSignal = spec.signal
      classify = () => ({ timedOut: false, aborted: spec.signal?.aborted === true })
    }

    let argv: readonly string[] = []
    let preparationTimedOut = false
    if (typeof argvOrPrepare === 'function') {
      const signal = spawnSignal ?? new AbortController().signal
      const cancelled = Promise.withResolvers<never>()
      const abort = (): void => { cancelled.reject(signal.reason) }
      signal.addEventListener('abort', abort, { once: true })
      try {
        argv = await Promise.race([
          Promise.resolve().then(() => { signal.throwIfAborted(); return argvOrPrepare(signal) }),
          cancelled.promise,
        ])
        signal.throwIfAborted()
      } catch (error) {
        if (!classify().timedOut) {
          disarm()
          throw error
        }
        preparationTimedOut = true
      } finally { signal.removeEventListener('abort', abort) }
    } else { argv = argvOrPrepare }

    // A synchronous spawn throw (pre-aborted signal, alternative subprocess
    // implementations) is contained into the same settled-killed shape as an
    // asynchronous spawn rejection, so execute() itself never throws for a
    // spawn problem and result() carries the failure uniformly.
    let running: SubprocessHandle | undefined
    let syncSpawnError: { error: unknown } | undefined
    try {
      if (!preparationTimedOut) {
        running = this.ctx.subprocess.spawn(this.spawnSpec(spec, argv, spec.stdoutMaxBytes, spawnSignal))
      }
    } catch (error) {
      syncSpawnError = { error }
    }
    const emptyReader: SubprocessOutputReader = {
      readFrom: () => ({ text: '', lossy: false, nextOffset: 0 }),
    }
    const collected = running !== undefined
      ? LocalBashExecutor.collected(running)
      : { stdout: emptyReader, stderr: emptyReader }
    const spawnThrow = (): unknown => (syncSpawnError as { error: unknown }).error
    const spawned = preparationTimedOut
      ? Promise.resolve({ exitCode: null, signal: null })
      : running !== undefined ? running.done
      // The original throw is preserved for callers even when it was not an Error.
      // eslint-disable-next-line prefer-promise-reject-errors
        : Promise.reject(spawnThrow())

    // A provider rejection produces no process output, so the subprocess
    // service has nothing to buffer: once the provider rejected, its
    // stage-neutral note is the whole stderr stream for every reader. The
    // observed reader serves it at offset 0, the consuming read folds it in
    // exactly once, and the retained error is the result() projection's
    // rejection.
    let providerFailure: { error: unknown; note: string } | undefined
    let providerFailureReported = false
    const consumeProviderFailure = (): string => {
      if (providerFailure === undefined || providerFailureReported) return ''
      providerFailureReported = true
      return providerFailure.note
    }
    const observedStderr: SubprocessOutputReader = {
      readFrom: (fromByte) => {
        if (providerFailure === undefined) return collected.stderr.readFrom(fromByte)
        const note = Buffer.from(providerFailure.note, 'utf8')
        return { text: note.subarray(Math.min(fromByte, note.length)).toString('utf8'), nextOffset: note.length, lossy: false }
      },
    }

    /**
     * The stderr text settlement classification may inspect. Normal collection
     * is already bounded by the executor's output cap; a whole-stream file is
     * read as a tail of the same cap so a long-running command's log never
     * has to be loaded whole just to classify it.
     */
    const stderrForClassification = (): string => {
      if (spec.stderrFile === undefined) return collected.stderr.readFrom(0).text
      return readFileTail(spec.stderrFile, this.config.maxOutputBytes.get())
    }

    let stdoutOffset = 0
    let stderrOffset = 0
    let resultPromise: Promise<ShellRunResult> | undefined
    const proc: ShellExecution = {
      status: 'running',
      exitCode: null,
      signal: null,
      ...running?.pid !== undefined ? { pid: running.pid } : {},
      observed: { stdout: collected.stdout, stderr: observedStderr },
      done: spawned.then((outcome) => {
        // Any signal termination is killed, including a command signaling itself.
        if (proc.status === 'running') {
          proc.status = spawnSignal?.aborted === true || outcome.signal !== null ? 'killed' : 'completed'
        }
        proc.exitCode = outcome.exitCode
        proc.signal = outcome.signal
        this.onProcessDone(proc, stderrForClassification(), false)
        disarm()
      }, (error: unknown) => {
        // A live handle whose rejection follows this execution's own
        // termination — kill() or the spawn signal's abort — reports its
        // terminal outcome: a provider that terminated the range before the
        // target started has no exit to report and rejects with the
        // cancellation reason instead. The result projection classifies it
        // from the deadline wiring; nothing is a provider failure. A
        // synchronous spawn throw never produced a handle and stays a failure.
        if (running !== undefined && (proc.status === 'killed' || spawnSignal?.aborted === true)) {
          proc.status = 'killed'
          this.onProcessDone(proc, stderrForClassification(), false)
          disarm()
          return
        }
        // Provider failures settle the handle as killed and surface on stderr for every reader.
        proc.status = 'killed'
        let detail = 'unprintable provider failure'
        try {
          detail = String(error)
        } catch {
          // Provider-owned rejection values cannot make ShellProcess.done reject.
        }
        providerFailure = { error, note: `subprocess failed before reporting an outcome: ${detail}` }
        this.onProcessDone(proc, providerFailure.note, true, error)
        disarm()
      }),
      readOutput: (): ShellProcessRead => {
        const out = collected.stdout.readFrom(stdoutOffset)
        const err = collected.stderr.readFrom(stderrOffset)
        stdoutOffset = out.nextOffset
        stderrOffset = err.nextOffset

        const providerFailure = consumeProviderFailure()
        const failureSeparator = err.text.length > 0 && !err.text.endsWith('\n') ? '\n' : ''
        const errText = err.text
          + (providerFailure.length > 0 ? `${failureSeparator}${providerFailure}` : '')
        // Single newline between sections: stdout chunks usually end with one
        // already; add it only when missing.
        const separator = out.text.length > 0 && !out.text.endsWith('\n') ? '\n' : ''
        const delta = out.text
          + (errText.length > 0 ? `${separator}[stderr]\n${errText}` : '')
        return {
          delta,
          lossy: out.lossy || err.lossy,
          ...out.spillPath !== undefined ? { stdoutSpillPath: out.spillPath } : {},
          ...err.spillPath !== undefined ? { stderrSpillPath: err.spillPath } : {},
        }
      },
      kill: (): boolean => {
        if (proc.status !== 'running') return false
        proc.status = 'killed'
        running?.terminate()
        return true
      },
      detach: (): void => {
        running?.release?.()
      },
      result: (): Promise<ShellRunResult> => {
        resultPromise ??= proc.done.then(() => {
          // Infrastructure-failure parity with the historical foreground path:
          // a spawn that never produced a process rejects the projection.
          if (providerFailure !== undefined) throw providerFailure.error
          return {
            exitCode: proc.exitCode,
            signal: proc.signal,
            ...classify(),
            timeoutMs: spec.timeoutMs,
            stdout: finalOutput(collected.stdout),
            stderr: finalOutput(collected.stderr),
          }
        })
        return resultPromise
      },
    }
    if (!preparationTimedOut) onStarted?.(proc)
    return proc
  }

  /**
   * Settlement hook for subclasses that attach execution facts to a process.
   * Called after exit facts or provider-failure output are stamped and before
   * {@link ShellProcess.done} resolves. The base implementation is intentionally
   * empty.
   * @param _proc - the settled process handle.
   * @param _stderr - the process's retained stderr tail used by subclasses for settlement classification.
   * @param _providerRejected - whether the subprocess promise rejected without a direct outcome.
   * @param _providerError - the provider rejection reason, which may itself be undefined.
   */
  protected onProcessDone(_proc: ShellProcess, _stderr: string, _providerRejected: boolean, _providerError?: unknown): void {}
}

export default LocalBashExecutor
