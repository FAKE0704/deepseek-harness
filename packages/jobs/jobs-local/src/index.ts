/**
 * Process-local provider for the background-job capability seam
 * (`ctx.jobs`). It keeps every job — lifecycle state, the bounded output
 * ring, and the model cursor — in memory and hands out fresh projections and
 * chunk copies, never live state.
 *
 * Registrations outlive producer and controller fibers. Agent or service
 * disposal cancels live work and awaits compliant producers; a throwing
 * teardown cancel force-fails only the record and reports a possible orphan.
 * @module @deepseek-ai/dsh-jobs-local
 */

import { randomUUID } from 'node:crypto'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import z from '@deepseek-ai/schemastery'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { ScopedLayers, scopeOf } from '@deepseek-ai/dsh-scope'
import type { SessionId } from '@deepseek-ai/dsh-session'
import { deadline, timeoutOf } from '@deepseek-ai/dsh-timeout'
import { JobError, JobRegistry, JobId } from '@deepseek-ai/dsh-jobs'
import type {
  JobAppendOptions, JobColdHandle, JobColdSweepEntry, JobColdSweepOptions, JobColdSweepResult, JobEvent,
  JobEvents, JobHandle, JobKind, JobOutcome, JobOutputRead, JobOutputSource, JobRead, JobRegisteredData,
  JobSettleCause, JobSettledData, JobSpec, JobStatus, JobToolCall, JobView,
} from '@deepseek-ai/dsh-jobs'
import {
  coldDirOf, coldFileSource, coldMetaPath, createColdPaths, ensureColdRoot, findColdRecord, listColdRecords,
  outcomeFromAnchor, planColdSweep, processAlive, processStartTime, pruneEmptyBuckets, readColdFileTail,
  readExitAnchor, removeColdPaths, signalColdProcess, startExitWatcher, writeColdRecord,
  COLD_RECORD_VERSION,
} from './cold.ts'
import type { ColdPaths, ColdRecord } from './cold.ts'
import { JobEventHub, JobLayer } from './events.ts'
import { startPump } from './pump.ts'
import type { PumpHandle } from './pump.ts'
import { OutputRing } from './ring.ts'

/** Timeout code that distinguishes a bounded wait from caller cancellation. */
export const TASK_WAIT_TIMEOUT = 'TASK_WAIT_TIMEOUT'

/** Default maximum number of active jobs in one exact-owner bucket. */
const DEFAULT_MAX_CONCURRENT_JOBS_PER_OWNER = 10

/** Default live ring retention per job, in UTF-8 bytes. */
const DEFAULT_RETAIN_BYTES = 256 * 1024

/** Default ring retention kept after settlement, in UTF-8 bytes. */
const DEFAULT_SETTLED_RETAIN_BYTES = 16 * 1024

/** Default poll interval for pull sources, in milliseconds. */
const DEFAULT_PUMP_POLL_MS = 150

/** Configuration for the process-local job registry. */
export interface Config {
  /**
   * Maximum `running` plus `stopping` jobs per exact owner or in the shared unowned bucket;
   * omission defaults to 10.
   */
  maxConcurrentJobsPerOwner?: number
  /** Live ring retention per job in UTF-8 bytes; omission defaults to 262144. */
  retainBytes?: number
  /**
   * Ring retention kept after a job settles, in UTF-8 bytes; omission defaults to 16384.
   * Settlement keeps every byte the model cursor has not consumed on top of
   * this cap; the first terminal model read then trims to it.
   */
  settledRetainBytes?: number
  /** Poll interval for a job's pull sources, in milliseconds; omission defaults to 150. */
  pumpPollMs?: number
  /**
   * Durable state root for cold-separated jobs (`DSH_JOBS_DIR` >
   * `$DSH_HOME/jobs` > `~/.dsh/jobs` when omitted).
   */
  coldRoot?: string
  /**
   * Age cap for a running detached job whose owning generation is gone, in
   * milliseconds; omission defaults to one hour. A sweep kills such orphans.
   */
  coldOrphanMaxAgeMs?: number
  /** Retention for settled cold records before pruning, in milliseconds; omission defaults to seven days. */
  coldRetentionMs?: number
  /**
   * Run one orphan/retention sweep when the registry loads (default false).
   * Off by default so a registry created in a test or a second composition
   * never touches a shared state root unless the deployment opted in; the
   * `jobs/sweep` RPC remains the host-driven surface.
   */
  coldStartupSweep?: boolean
}

/**
 * Producer-written state shared between the {@link JobHandle} and the
 * registered record: the starter call writes through it before the commit,
 * the same object serves the job for its whole life afterwards.
 */
interface ProducerState {
  /** Live progress line until settlement clears it. */
  progress: string | undefined
  /** The committed registry record; undefined exactly during the starter call. */
  job: TrackedJob | undefined
}

/** The registry's mutable per-job record (never handed out — see {@link LocalJobRegistry.view}). */
interface TrackedJob {
  id: JobId
  toolCall: JobToolCall | undefined
  kind: JobKind
  label: string
  outputLimitBytes: number | undefined
  /** Exact lifecycle owner; session-id authorization is derived from it. */
  owner: Agent | undefined
  cancel: (reason?: string) => void
  status: JobStatus
  ring: OutputRing
  /** The model's consuming cursor; {@link JobRegistry.readAt} never moves it. */
  modelCursor: number
  /** Whether the first post-settlement read already handed out `result`. */
  resultDelivered: boolean
  /** Producer-shared progress line and commit binding. */
  state: ProducerState
  /** Terminal reason; a recorded kill reason is merged in at settlement. */
  detail: string | undefined
  result: string | undefined
  startedAt: number
  finishedAt: number | undefined
  /** Reason recorded by {@link JobRegistry.kill}, merged into a `killed` settlement's detail. */
  killReason: string | undefined
  /** Set once a kill or teardown cancel ran; settlement reports it as the cause. */
  settleCause: JobSettleCause | undefined
  /** Resolves once the terminal record is committed and announced. */
  settled: Promise<void>
  /** Resolver for {@link settled}, called by the first effective settlement. */
  markSettled: () => void
  /** Removable resolvers for live waits; timeout/abort unregister before the job settles. */
  waitResolvers: Set<() => void>
  /** The registry-owned pump over the spec's pull sources, when it named any. */
  pump: PumpHandle | undefined
  /** Durable cold-job state; present iff the spec requested cold separation. */
  cold: ColdJobState | undefined
  /** Producer hook that releases detached resources without terminating them. */
  detachHook: (() => void) | undefined
  /**
   * The spill file each pull source reported on its latest read, by source
   * index; an entry is undefined while that source keeps none. Source
   * metadata rather than per-chunk metadata, so it survives ring eviction and
   * follows a source that withdraws its file.
   */
  spillPaths: (string | undefined)[]
}

/** Registry-side durable state of one cold-separated job. */
interface ColdJobState extends ColdPaths {
  /** State root this record lives under. */
  root: string
  /** The durable record, kept in memory for atomic updates. */
  record: ColdRecord
  /** Detached process group leader, once the producer published it. */
  pid: number | undefined
  pidStartTime: number | undefined
  /** True when this generation adopted a record instead of starting the producer. */
  adopted: boolean
  /** True after owner/service teardown released the process to a later generation. */
  detached: boolean
  /** Exit poll over a detached process (adopted records only). */
  watcher: ReturnType<typeof setInterval> | undefined
  /** When the pid first read as gone without an anchor (the watcher may still be promoting one). */
  missingSince: number | undefined
  /** Resolves the adopted pump's final drain without settling the job. */
  pumpStop: Promise<void> | undefined
  resolvePumpStop: (() => void) | undefined
}

/** The cancellation a wait reports when its caller's signal aborts; the name lets the tool registry classify it. */
function waitAborted(): Error {
  const error = new Error('wait aborted')
  error.name = 'AbortError'
  return error
}

/** True for the three terminal {@link JobStatus} values. */
function isTerminal(status: JobStatus): boolean {
  return status === 'completed' || status === 'killed' || status === 'failed'
}

/**
 * The in-memory `jobs` registry. See the Service Definition contract in
 * `@deepseek-ai/dsh-jobs` for the ownership, isolation, and lifecycle
 * semantics this implementation honors.
 */
export class LocalJobRegistry extends JobRegistry {
  static Config: z<Config> = z.object({
    maxConcurrentJobsPerOwner: z.number()
      .step(1)
      .min(1)
      .max(Number.MAX_SAFE_INTEGER)
      .default(DEFAULT_MAX_CONCURRENT_JOBS_PER_OWNER),
    retainBytes: z.number()
      .step(1)
      .min(1)
      .max(Number.MAX_SAFE_INTEGER)
      .default(DEFAULT_RETAIN_BYTES),
    settledRetainBytes: z.number()
      .step(1)
      .min(1)
      .max(Number.MAX_SAFE_INTEGER)
      .default(DEFAULT_SETTLED_RETAIN_BYTES),
    pumpPollMs: z.number()
      .step(1)
      .min(1)
      .max(Number.MAX_SAFE_INTEGER)
      .default(DEFAULT_PUMP_POLL_MS),
    // Opt-in: an empty root disables durable cold separation. The base bundle
    // supplies `dshHomePath('jobs')`; a composition that omits it keeps the
    // historical in-process job behaviour (and never touches a home directory).
    coldRoot: z.string().default(''),
    coldOrphanMaxAgeMs: z.number()
      .step(1)
      .min(1)
      .max(Number.MAX_SAFE_INTEGER)
      .default(3_600_000),
    coldRetentionMs: z.number()
      .step(1)
      .min(1)
      .max(Number.MAX_SAFE_INTEGER)
      .default(7 * 24 * 3_600_000),
    coldStartupSweep: z.boolean().default(false),
  })

  /** Schemastery-defaulted active-job limit. */
  private readonly maxConcurrentJobsPerOwner: number
  /** Schemastery-defaulted live ring retention cap. */
  private readonly retainBytes: number
  /** Schemastery-defaulted settled ring retention cap. */
  private readonly settledRetainBytes: number
  /** Schemastery-defaulted pull-source poll interval. */
  private readonly pumpPollMs: number
  /** Durable state root for cold-separated jobs; empty disables the feature. */
  private readonly coldRoot: string
  /** Whether durable cold separation is configured. */
  private readonly coldEnabled: boolean
  /** Age cap for running detached orphans. */
  private readonly coldOrphanMaxAgeMs: number
  /** Retention for settled cold records. */
  private readonly coldRetentionMs: number
  /** Whether one sweep runs at registry load. */
  private readonly coldStartupSweep: boolean
  private store = new Map<JobId, TrackedJob>()
  /**
   * Controllers and scoped subscriptions layered by the scope that registered
   * them, in the tools-registry shape: a contribution files into its
   * registering context's scope, and a read unions the global layer with the
   * owner's scope chain.
   *
   * The registry is one process-wide instance serving every composition, so a
   * flat table would answer a per-owner question process-wide: one preset's
   * job controls would hold `start()` open for an agent whose own composition
   * loads none, and one settlement would reach every preset's notice listener.
   * Layers make both reads owner-relative. Nothing derives a cache from a
   * layer, so change notification is a no-op.
   */
  private readonly layers = new ScopedLayers<JobLayer>(() => new JobLayer(), () => {})
  private readonly hub: JobEventHub
  /** Owner agents with attached scope cleanup, mapped to the exact disposer. */
  private ownerCleanups = new Map<Agent, () => Promise<void> | void>()
  /** Service context used by detached settlement continuations and teardown. */
  private readonly selfCtx: Context

  constructor(ctx: Context, config: Config) {
    super(ctx)
    // Schemastery validates and fills the defaults before constructing the service.
    const resolved = config as Required<Config>
    this.maxConcurrentJobsPerOwner = resolved.maxConcurrentJobsPerOwner
    this.retainBytes = resolved.retainBytes
    this.settledRetainBytes = resolved.settledRetainBytes
    this.pumpPollMs = resolved.pumpPollMs
    this.coldRoot = resolved.coldRoot
    this.coldEnabled = resolved.coldRoot.length > 0
    this.coldOrphanMaxAgeMs = resolved.coldOrphanMaxAgeMs
    this.coldRetentionMs = resolved.coldRetentionMs
    this.coldStartupSweep = resolved.coldStartupSweep
    this.selfCtx = ctx
    this.hub = new JobEventHub(this.layers, (message) => { ctx.logger.warn(message) })
    ctx.effect(() => () => this.disposeAll(), 'jobs teardown')
    // Opt-in startup pass: it never touches a job a live generation owns and
    // never runs on a timer (no periodic kill scanning).
    if (this.coldStartupSweep) {
      void this.sweepColdJobs().catch((error: unknown) => {
        this.ctx.logger.warn(`jobs: cold-job startup sweep failed: ${String(error)}`)
      })
    }
  }

  /**
   * The event stream bound to the accessing context: a subscription is an
   * effect of that context, and `{ owners: 'scope' }` names its scope.
   */
  get events(): JobEvents {
    const registrar = this.ctx
    return {
      subscribe: (filter, listener) => this.hub.subscribe(registrar, filter, listener),
    }
  }

  start(spec: JobSpec): JobId {
    const owner = this.resolveOwner(spec.owner)
    if (!this.servesOwner(owner)) {
      throw new JobError(
        'background jobs unavailable: no job controller serves this agent (load @deepseek-ai/dsh-tool-jobs in its composition)',
        'JOB_CONTROLLER_UNAVAILABLE',
      )
    }
    if (spec.kind.length === 0) throw new Error('invalid job kind: expected a non-empty string')
    if (spec.label.length === 0) throw new Error('invalid job label: expected a non-empty string')
    if (spec.outputLimitBytes !== undefined
      && (!Number.isSafeInteger(spec.outputLimitBytes) || spec.outputLimitBytes <= 0)) {
      throw new Error(`invalid outputLimitBytes: expected a positive safe integer, got ${JSON.stringify(spec.outputLimitBytes)}`)
    }
    if (owner !== undefined) this.ensureOwnerCleanup(owner)

    const active = this.activeJobCount(owner)
    if (active >= this.maxConcurrentJobsPerOwner) {
      throw new JobError(
        `background job limit reached for this owner (limit: ${this.maxConcurrentJobsPerOwner}); use job_kill to stop an unneeded job, wait for it to finish, then retry`,
        'JOB_LIMIT_REACHED',
      )
    }

    // The producer uses the same short UUID identity as controls and durable lifecycle records.
    // Retry a collision while this registry still holds an earlier id.
    let id: JobId
    do {
      id = JobId(`${spec.kind}-${randomUUID().replaceAll('-', '').slice(0, 16)}`)
    } while (this.store.has(id))
    const toolCall = spec.toolCall === undefined ? undefined : { ...spec.toolCall }
    const ring = new OutputRing()
    const state: ProducerState = { progress: undefined, job: undefined }
    const cold = spec.cold === undefined || !this.coldEnabled
      ? undefined
      : this.createColdState(id, owner, spec)
    const handle: JobHandle = {
      id,
      append: (text, options) => { this.appendRing(state, ring, text, options, 'producer') },
      updateProgress: (line) => { this.updateProgress(state, line) },
      ...cold === undefined ? {} : { cold: this.coldFace(cold) },
    }
    let hooks
    try {
      hooks = spec.run(handle)
    } catch (error) {
      if (cold !== undefined) removeColdPaths(cold.root, owner?.id, id)
      throw error
    }

    let markSettled!: () => void
    const settled = new Promise<void>((resolve) => { markSettled = resolve })
    const job: TrackedJob = {
      id,
      toolCall,
      kind: spec.kind,
      label: spec.label,
      outputLimitBytes: spec.outputLimitBytes,
      owner,
      cancel: hooks.cancel.bind(hooks),
      status: 'running',
      ring,
      modelCursor: 0,
      resultDelivered: false,
      state,
      detail: undefined,
      result: undefined,
      startedAt: Date.now(),
      finishedAt: undefined,
      killReason: undefined,
      settleCause: undefined,
      settled,
      markSettled,
      waitResolvers: new Set(),
      pump: undefined,
      spillPaths: cold === undefined ? [] : [cold.stdoutPath, cold.stderrPath],
      cold,
      detachHook: hooks.detach?.bind(hooks),
    }
    // Binding the shared producer state is the commit: writes staged inside
    // the starter are already in the ring and `state`, and every later handle
    // call reaches the registered record for its terminal checks and signals.
    state.job = job
    this.store.set(id, job)
    this.recordSessionEvent(job)
    // Registration is complete and cannot fail from here, so the visible set
    // has genuinely changed. The announcement precedes the pump because the
    // pump drains its sources once synchronously, and that drain may append
    // and announce output: a job's first event is always `registered`.
    this.emit({ type: 'registered', job: this.view(job) }, owner)

    // The producer's settlement or a registry-forced one ends the pump; the
    // pump's final drain then lands before this registry trims the ring.
    const producerDone = hooks.done.then(
      outcome => ({ outcome, producerReported: true }),
      (error: unknown): { outcome: JobOutcome; producerReported: boolean } => {
        // Contain a producer contract violation (`done` rejected) so cleanup and waiters cannot hang.
        this.selfCtx.logger.warn(`jobs: job ${job.id} producer done promise rejected (producer contract violation): ${String(error)}`)
        return { outcome: { status: 'failed', detail: String(error) }, producerReported: false }
      },
    )
    if (spec.output !== undefined && spec.output.length > 0) {
      job.pump = startPump(
        spec.output.map(source => this.guardSource(job, source)),
        {
          append: (text, options) => { this.appendRing(state, ring, text, options, 'pump') },
          spill: (index, path) => { job.spillPaths[index] = path },
        },
        this.pumpPollMs,
        Promise.race([producerDone, settled]),
      )
    }
    void producerDone.then(async ({ outcome, producerReported }) => {
      if (job.pump !== undefined) await job.pump.done
      this.settle(job, outcome, job.settleCause ?? 'producer', producerReported)
    })
    return id
  }

  list(caller?: SessionId): JobView[] {
    const jobs = [...this.store.values()]
      .filter(job => job.owner === undefined || job.owner.id === caller)
    if (caller !== undefined && this.coldEnabled) {
      // Adopt durable cold records this generation has not touched yet, so a
      // roster or the host's inventory RPC sees the detached jobs it could
      // collect. Adoption is idempotent and never kills by itself.
      for (const record of listColdRecords(this.coldRoot, caller)) {
        if (this.store.has(JobId(record.jobId))) continue
        try {
          const adopted = this.adoptColdJob(JobId(record.jobId), caller)
          if (adopted !== undefined) jobs.push(adopted)
        } catch (error: unknown) {
          this.ctx.logger.warn(`jobs: could not adopt cold job ${record.jobId}: ${String(error)}`)
        }
      }
    }
    return jobs.map(job => this.view(job))
  }

  get(id: JobId, caller?: SessionId): JobView {
    return this.view(this.expect(id, caller))
  }

  read(id: JobId, caller?: SessionId): JobRead {
    return this.readJob(this.expect(id, caller))
  }

  readAt(id: JobId, from: number, caller?: SessionId): JobOutputRead {
    const job = this.expect(id, caller)
    if (!Number.isSafeInteger(from) || from < 0) {
      throw new Error(`invalid output read offset: expected a non-negative safe integer, got ${JSON.stringify(from)}`)
    }
    return job.ring.readFrom(from)
  }

  kill(id: JobId, caller?: SessionId, reason?: string): 'requested' | 'already-finished' {
    return this.killJob(this.expect(id, caller), reason)
  }

  async wait(id: JobId, timeoutMs: number, caller?: SessionId, signal?: AbortSignal): Promise<JobView> {
    return this.waitJob(this.expect(id, caller), timeoutMs, signal)
  }

  remove(id: JobId, caller?: SessionId): void {
    const job = this.expect(id, caller)
    if (!isTerminal(job.status)) throw new Error(`job ${id} is still ${job.status}; kill it and wait for settlement before removing it`)
    this.drop([job])
    // An explicit removal is the one place durable state is deleted eagerly:
    // the caller collected the terminal projection it needed.
    if (job.cold !== undefined) removeColdPaths(job.cold.root, job.owner?.id, job.id)
  }

  attachController(name: string): () => void {
    // One token per call keeps duplicate labels independently disposable.
    const token = Symbol(name)
    return this.layers.effect(
      this.ctx,
      layer => layer.controllers.append(token),
      { label: 'jobs.attachController()' },
    )
  }

  /**
   * Resolve a spec's owner session to its live Agent. An owned registration
   * needs the agent registry, and the session must currently have a live
   * instance: that instance's disposal is what cancels and drops the job.
   */
  private resolveOwner(session: SessionId | undefined): Agent | undefined {
    if (session === undefined) return undefined
    const agents = this.selfCtx.get('agents')
    if (agents === undefined) {
      throw new JobError('background job ownership requires the agent registry (load @deepseek-ai/dsh-agent)', 'JOB_OWNER_REGISTRY_UNAVAILABLE')
    }
    const owner = agents.get(session)
    if (owner === undefined) {
      throw new JobError(`session "${session}" has no live agent (background job owner must be live)`, 'JOB_OWNER_NOT_LIVE')
    }
    return owner
  }

  /**
   * Whether an attached job controller can collect and stop work owned by
   * `owner`. The global layer holds every controller attached from an unscoped
   * context — a host composition's own controls — and therefore serves every
   * owner; a scoped controller serves exactly the agents composed under it.
   * @param owner - the job's owner, or undefined for unowned work.
   * @returns whether some reachable controller serves the owner.
   */
  private servesOwner(owner?: Agent): boolean {
    if (!this.layers.global.controllers.isEmpty()) return true
    return this.layers.chainLayers(owner === undefined ? undefined : scopeOf(owner.ctx))
      .some(layer => !layer.controllers.isEmpty())
  }

  /** Count authoritative active records for one exact owner or the shared unowned bucket. */
  private activeJobCount(owner: Agent | undefined): number {
    let count = 0
    for (const job of this.store.values()) {
      if (job.owner === owner && (job.status === 'running' || job.status === 'stopping')) count += 1
    }
    return count
  }

  /** Look up a job and enforce caller access, adopting a durable cold record on a miss. */
  private expect(id: JobId, caller?: SessionId): TrackedJob {
    let job = this.store.get(id)
    if (job === undefined) {
      const adopted = this.adoptColdJob(id, caller)
      if (adopted !== undefined) job = adopted
    }
    if (job === undefined) throw new JobError(`unknown job ${id}`, 'JOB_NOT_FOUND')
    this.assertAccess(job, caller)
    return job
  }

  /**
   * The isolation fence: a job with an owner is reachable only by callers
   * whose session id matches (`!== undefined` semantics — an unowned job is
   * open, and a caller-less view can never match an owned one).
   */
  private assertAccess(job: TrackedJob, caller: SessionId | undefined): void {
    if (job.owner !== undefined && job.owner.id !== caller) {
      throw new JobError(`job ${job.id} belongs to another session`, 'JOB_FOREIGN_SESSION')
    }
  }

  /** Project a fresh read-only view from the mutable record. */
  private view(job: TrackedJob): JobView {
    const owner = job.owner?.id
    const spillPaths = [...new Set(job.spillPaths.filter((path): path is string => path !== undefined))]
    return {
      id: job.id,
      kind: job.kind,
      label: job.label,
      ...owner !== undefined ? { owner } : {},
      ...job.outputLimitBytes !== undefined ? { outputLimitBytes: job.outputLimitBytes } : {},
      status: job.status,
      ...job.state.progress !== undefined ? { progress: job.state.progress } : {},
      ...job.detail !== undefined ? { detail: job.detail } : {},
      ...job.cold?.adopted === true ? { detached: true } : {},
      startedAt: job.startedAt,
      ...job.finishedAt !== undefined ? { finishedAt: job.finishedAt } : {},
      output: {
        total: job.ring.total,
        earliest: job.ring.earliest,
        ...spillPaths.length > 0 ? { spillPaths } : {},
      },
    }
  }

  private emit(event: JobEvent, owner: Agent | undefined): void {
    this.hub.emit(event, owner)
  }

  /** Publish committed facts before live subscribers or completion waiters react. */
  private recordSessionEvent(
    job: TrackedJob,
    settlement?: Pick<JobSettledData, 'finishedAt' | 'status' | 'cause' | 'producerReported' | 'detail'>,
  ): void {
    const owner = job.owner
    if (owner === undefined) return
    const session = owner.session
    const data: JobRegisteredData = {
      jobId: job.id, owner: owner.id,
      kind: job.kind, label: job.label, startedAt: job.startedAt,
      ...job.toolCall !== undefined ? { toolCall: job.toolCall } : {},
    }
    try {
      if (settlement === undefined) session.append('job/registered', data)
      else session.append('job/settled', { ...data, ...settlement })
    } catch (error: unknown) {
      // Recording cannot orphan already-started work or prevent waiter release.
      this.selfCtx.logger.warn(`jobs: failed to record lifecycle for ${job.id}: ${String(error)}`)
    }
  }

  /**
   * Consume the ring from the model cursor; the result rides the first read
   * after settlement. A terminal read is the point the settled stream drops
   * to the settled cap: settlement kept every unconsumed byte for it.
   */
  private readJob(job: TrackedJob): JobRead {
    const read = job.ring.readFrom(job.modelCursor)
    job.modelCursor = job.ring.total
    const result = isTerminal(job.status) && !job.resultDelivered ? job.result : undefined
    if (result !== undefined) job.resultDelivered = true
    if (isTerminal(job.status)) job.ring.trim(this.settledRetainBytes)
    return {
      chunks: read.chunks,
      lossy: read.lossy,
      ...result !== undefined ? { result } : {},
      job: this.view(job),
    }
  }

  private killJob(job: TrackedJob, reason?: string): 'requested' | 'already-finished' {
    if (isTerminal(job.status)) return 'already-finished'
    // Cancel first so a throw leaves lifecycle state unchanged.
    job.cancel(reason)
    job.status = 'stopping'
    // Last writer wins on purpose: the detail reports the latest kill intent.
    if (reason !== undefined) job.killReason = reason
    job.settleCause = 'kill'
    this.emit({ type: 'stopping', job: this.view(job) }, job.owner)
    return 'requested'
  }

  private async waitJob(job: TrackedJob, timeoutMs: number, signal?: AbortSignal): Promise<JobView> {
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new Error(`invalid wait timeout: expected a positive number of milliseconds, got ${JSON.stringify(timeoutMs)}`)
    }
    if (!isTerminal(job.status)) {
      if (signal?.aborted) throw waitAborted()
      // The scoped deadline distinguishes a successful wait timeout from
      // caller cancellation and clears its timer on every exit.
      using d = deadline(signal, timeoutMs, TASK_WAIT_TIMEOUT)
      await new Promise<void>((resolve, reject) => {
        const onSettled = (): void => {
          job.waitResolvers.delete(onSettled)
          d.signal.removeEventListener('abort', onAbort)
          resolve()
        }
        const onAbort = (): void => {
          job.waitResolvers.delete(onSettled)
          // A settled job cannot reach here: settlement releases every waiter
          // before it announces, and each released waiter detaches this
          // listener in the same synchronous span, so nothing that reacts to a
          // settlement can abort a wait the settlement already owed.
          if (timeoutOf(d.signal, TASK_WAIT_TIMEOUT) !== undefined) {
            resolve()
          } else {
            reject(waitAborted())
          }
        }
        job.waitResolvers.add(onSettled)
        d.signal.addEventListener('abort', onAbort, { once: true })
      })
    }
    return this.view(job)
  }

  /**
   * Append one chunk to the ring. A producer chunk against a settled job is
   * logged and dropped; the registry's own pump drains silently after
   * settlement (a forced settlement may precede the producer's). A chunk
   * staged inside the starter call is retained and signals no observer — the
   * registration commit publishes it.
   */
  private appendRing(
    state: ProducerState,
    ring: OutputRing,
    text: string,
    options: JobAppendOptions | undefined,
    writer: 'producer' | 'pump',
  ): void {
    const job = state.job
    if (job !== undefined && isTerminal(job.status)) {
      if (writer === 'producer') this.selfCtx.logger.warn(`jobs: append to settled job ${job.id} dropped`)
      return
    }
    if (!ring.append(text, options, this.retainBytes)) return
    if (job !== undefined) this.emitOutput(job)
  }

  /**
   * Contain a failing pull source: the first throw is logged, and the source
   * reads as exhausted from then on, so the job runs to its own settlement
   * with whatever the ring holds instead of freezing on a pump failure.
   */
  private guardSource(job: TrackedJob, source: JobOutputSource): JobOutputSource {
    let failed = false
    return {
      ...source.channel !== undefined ? { channel: source.channel } : {},
      read: (fromByte) => {
        if (failed) return { text: '', nextOffset: fromByte, lossy: false }
        try {
          return source.read(fromByte)
        } catch (error: unknown) {
          failed = true
          this.selfCtx.logger.warn(`jobs: output source for ${job.id} failed; its stream stops here: ${String(error)}`)
          return { text: '', nextOffset: fromByte, lossy: false }
        }
      },
    }
  }

  /** Announce that one job's ring advanced (append or settlement). */
  private emitOutput(job: TrackedJob): void {
    const owner = job.owner?.id
    this.emit({ type: 'output', id: job.id, ...owner !== undefined ? { owner } : {}, total: job.ring.total }, job.owner)
  }

  /**
   * Replace the live progress line through a producer face; a write against a
   * settled job is logged and dropped. A write staged inside the starter call
   * seeds the registered projection and signals no observer.
   */
  private updateProgress(state: ProducerState, line: string): void {
    const job = state.job
    if (job !== undefined && isTerminal(job.status)) {
      this.selfCtx.logger.warn(`jobs: progress update on settled job ${job.id} dropped`)
      return
    }
    state.progress = line
    if (job !== undefined) this.emit({ type: 'progress', job: this.view(job) }, job.owner)
  }

  /**
   * Record the first terminal outcome, release waiters, then announce the
   * settlement. First-wins preserves a teardown force-failure against late
   * producer settlement. The settled event follows every released waiter and
   * reports whether it released one: a timed-out or aborted wait has already
   * left the set, so only a wait still owed the projection counts.
   */
  private settle(job: TrackedJob, outcome: JobOutcome, cause: JobSettleCause, producerReported: boolean): void {
    if (isTerminal(job.status)) return
    // A detached record belongs to a later generation now: this registry must
    // not settle/emit/write for it after releasing the process (the watcher
    // owns the terminal anchor; the next adopter commits the record).
    if (job.cold?.detached === true) return
    job.status = outcome.status
    // A killed settlement carries the recorded kill reason in its detail:
    // producer facts first (`signal: SIGTERM; cancelled by the user`). A job
    // that outran its kill request (settled `completed`/`failed`) keeps the
    // producer detail alone — the reason describes a kill that never landed.
    if (outcome.status === 'killed' && job.killReason !== undefined) {
      job.detail = outcome.detail !== undefined
        ? `${outcome.detail}; ${job.killReason}`
        : job.killReason
    } else if (outcome.detail !== undefined) {
      job.detail = outcome.detail
    }
    job.state.progress = undefined
    job.result = outcome.result
    job.finishedAt = Date.now()
    this.recordSessionEvent(job, {
      finishedAt: job.finishedAt, status: outcome.status, cause, producerReported,
      ...job.detail !== undefined ? { detail: job.detail } : {},
    })
    // Settlement ends the stream: trim to the settled cap before any observer
    // reads the terminal projection, but never below the bytes the model
    // cursor has not consumed. A job that finishes before its first model
    // read keeps everything the live cap retained until that read.
    job.ring.trim(Math.max(this.settledRetainBytes, job.ring.total - job.modelCursor))
    const waitResolvers = [...job.waitResolvers]
    job.waitResolvers.clear()
    for (const resolveWait of waitResolvers) resolveWait()
    job.markSettled()
    this.stopColdWatch(job)
    this.persistColdSettlement(job, outcome, cause)
    this.emit({ type: 'settled', job: this.view(job), cause, awaited: waitResolvers.length > 0 }, job.owner)
    // The ring's stream ends with settlement; the signal follows the committed
    // settlement so an observer that wakes on it reads the terminal state.
    this.emitOutput(job)
  }

  /**
   * Attach one awaited cleanup through the exact owner's scope. This survives
   * producer reloads and joins agent quiescence; the retained disposer lets
   * service teardown detach the cross-fiber effect.
   */
  private ensureOwnerCleanup(owner: Agent): void {
    if (this.ownerCleanups.has(owner)) return
    // Record only after attach succeeds; a disposing scope rejects new effects.
    const detach = owner.ctx.effect(() => async () => {
      this.ownerCleanups.delete(owner)
      await this.disposeOwned(owner)
    }, 'jobs.ownerCleanup()')
    this.ownerCleanups.set(owner, detach)
  }

  /**
   * Release live cold jobs to a later generation, then cancel, await, and drop
   * every remaining job owned by one exact agent lifecycle.
   */
  private async disposeOwned(owner: Agent): Promise<void> {
    const owned = [...this.store.values()].filter(job => job.owner === owner)
    const { detached, cancelling } = this.splitColdDetach(owned)
    this.cancelForTeardown(cancelling, 'owner disposed')
    await Promise.all(cancelling.map(job => job.settled))
    this.drop([...cancelling, ...detached])
  }

  /** Drop settled records and announce each removal, the one visible-set change no per-job record carries. */
  private drop(jobs: readonly TrackedJob[]): void {
    for (const job of jobs) {
      this.store.delete(job.id)
      this.emit({ type: 'removed', job: this.view(job) }, job.owner)
    }
  }

  /**
   * Cancel live jobs, await settlement, drop every record, and detach owner
   * effects. Throwing cancels are force-failed to avoid teardown deadlock.
   */
  private async disposeAll(): Promise<void> {
    const all = [...this.store.values()]
    const { detached, cancelling } = this.splitColdDetach(all)
    this.cancelForTeardown(cancelling, 'jobs service disposed')
    await Promise.all(cancelling.map(job => job.settled))
    // A subscriber mounted outside this service — the job controller's rows
    // stream registers from its own context — is still reachable here.
    // Without the removals it keeps the rows it last received after a
    // registry reload.
    this.drop([...cancelling, ...detached])
    // Detach cross-fiber owner effects after the shared store is quiescent.
    const ownerCleanups = [...this.ownerCleanups.values()]
    this.ownerCleanups.clear()
    await Promise.all(ownerCleanups.map(cleanup => Promise.resolve(cleanup())))
  }

  /**
   * Cancel jobs during teardown with per-job containment. A throwing cancel
   * force-fails the record and reports a possible orphan; a cancel that returns
   * without settling remains indistinguishable from a slow stop and may stall.
   */
  private cancelForTeardown(jobs: TrackedJob[], reason: string): void {
    for (const job of jobs) {
      if (isTerminal(job.status)) continue
      // Whatever settles this job from here on, its owner or the service is
      // being destroyed: the settlement announces `teardown` so a completion
      // reporter does not address a reader that no longer exists.
      job.settleCause = 'teardown'
      try {
        job.cancel(reason)
        job.status = 'stopping'
        // Teardown reaches settlement only after the producer releases, which a
        // slow stop can defer; announcing the transition here is what keeps an
        // observer from showing `running` for that whole window.
        this.emit({ type: 'stopping', job: this.view(job) }, job.owner)
      } catch (error: unknown) {
        const detail = `cancel threw during teardown; work may be orphaned: ${String(error)}`
        this.selfCtx.logger.warn(`jobs: cancel of ${job.id} threw during teardown; job record forced failed and work may be orphaned: ${String(error)}`)
        this.settle(job, { status: 'failed', detail }, 'teardown', false)
      }
    }
  }

  /** Sweep durable cold-job state: infer vanished settlements, collect orphans, prune retention. */
  override sweepColdJobs(options: JobColdSweepOptions = {}): Promise<JobColdSweepResult> {
    if (!this.coldEnabled) return Promise.resolve({ swept: [] })
    const now = Date.now()
    const decisions = planColdSweep(this.coldRoot, {
      now,
      maxAgeMs: options.maxAgeMs ?? this.coldOrphanMaxAgeMs,
      retentionMs: options.retentionMs ?? this.coldRetentionMs,
    })
    const swept: JobColdSweepEntry[] = []
    for (const decision of decisions) {
      // A job this generation still holds is alive by definition; never sweep
      // state another live registry is actively presenting.
      if (this.store.has(JobId(decision.record.jobId))) continue
      try {
        if (decision.action === 'pruned') {
          removeColdPaths(this.coldRoot, decision.record.owner, decision.record.jobId)
          swept.push({
            jobId: decision.record.jobId, action: 'pruned',
            ...decision.detail !== undefined ? { detail: decision.detail } : {},
          })
          continue
        }
        if (decision.killPid !== undefined) {
          const pid = decision.killPid
          signalColdProcess(pid, 'SIGTERM')
          const escalation = setTimeout(() => {
            if (processAlive(pid, decision.record.pidStartTime)) signalColdProcess(pid, 'SIGKILL')
          }, 3_000)
          escalation.unref()
        }
        if (decision.settled !== undefined) decision.record.settled = decision.settled
        decision.record.detachedAt ??= now
        writeColdRecord({ metaPath: coldMetaPath(decision.record) }, decision.record)
        swept.push({
          jobId: decision.record.jobId, action: decision.action,
          ...decision.detail !== undefined ? { detail: decision.detail } : {},
        })
      } catch (error: unknown) {
        this.ctx.logger.warn(`jobs: could not sweep cold job ${decision.record.jobId}: ${String(error)}`)
      }
    }
    pruneEmptyBuckets(this.coldRoot)
    return Promise.resolve({ swept })
  }

  /** Issue durable state for one requested cold job before its producer spawns. */
  private createColdState(id: JobId, owner: Agent | undefined, spec: JobSpec): ColdJobState {
    const root = spec.cold?.root ?? this.coldRoot
    ensureColdRoot(root)
    const paths = createColdPaths(root, owner?.id, id)
    const now = Date.now()
    const genStart = processStartTime(process.pid)
    const record: ColdRecord = {
      version: COLD_RECORD_VERSION,
      jobId: id,
      ...owner !== undefined ? { owner: owner.id } : {},
      kind: spec.kind,
      label: spec.label,
      startedAt: now,
      updatedAt: now,
      stdoutPath: paths.stdoutPath,
      stderrPath: paths.stderrPath,
      exitPath: paths.exitPath,
      gen: { pid: process.pid, ...genStart !== undefined ? { pidStartTime: genStart } : {}, startedAt: now },
    }
    writeColdRecord(paths, record)
    return {
      ...paths,
      root,
      record,
      pid: undefined,
      pidStartTime: undefined,
      adopted: false,
      detached: false,
      watcher: undefined,
      missingSince: undefined,
      pumpStop: undefined,
      resolvePumpStop: undefined,
    }
  }

  /** The producer face of one cold job: paths plus the identity-recording commit. */
  private coldFace(state: ColdJobState): JobColdHandle {
    return {
      dir: state.dir,
      stdoutPath: state.stdoutPath,
      stderrPath: state.stderrPath,
      exitPath: state.exitPath,
      exitStagePath: state.exitStagePath,
      started: (identity) => {
        state.pid = identity.pid
        state.pidStartTime = identity.pidStartTime
        state.record.pid = identity.pid
        if (identity.pidStartTime !== undefined) state.record.pidStartTime = identity.pidStartTime
        this.writeColdState(state)
        // The watcher promotes the wrapper's exit-stage file (or an inferred
        // exit) into the durable anchor after the command is gone, so the
        // anchor is written even when no generation is alive to observe it.
        startExitWatcher({
          pid: identity.pid,
          ...identity.pidStartTime !== undefined ? { pidStartTime: identity.pidStartTime } : {},
          stagePath: state.exitStagePath,
          exitPath: state.exitPath,
        })
      },
    }
  }

  /**
   * Adopt one durable record into this registry. The caller's session must
   * match the record's owner; a settled record projects its terminal facts and
   * seeds the ring from the files, a running record starts the file pump and
   * the exit poll. Returns undefined when no record exists.
   */
  private adoptColdJob(id: JobId, caller?: SessionId): TrackedJob | undefined {
    if (caller === undefined || !this.coldEnabled) return undefined
    const record = findColdRecord(this.coldRoot, caller, id)
    if (record === undefined) return undefined
    const owner = this.resolveOwner(caller)
    if (owner === undefined) return undefined
    if (record.owner !== undefined && record.owner !== owner.id) {
      throw new JobError(`job ${id} belongs to another session`, 'JOB_FOREIGN_SESSION')
    }
    const cold: ColdJobState = {
      root: this.coldRoot,
      dir: coldDirOf(coldMetaPath(record)),
      stdoutPath: record.stdoutPath,
      stderrPath: record.stderrPath,
      exitPath: record.exitPath,
      exitStagePath: join(tmpdir(), `dsh-job-exit-${id}.json`),
      metaPath: coldMetaPath(record),
      record,
      pid: record.pid,
      pidStartTime: record.pidStartTime,
      adopted: true,
      detached: false,
      watcher: undefined,
      missingSince: undefined,
      pumpStop: undefined,
      resolvePumpStop: undefined,
    }
    const state: ProducerState = { progress: undefined, job: undefined }
    const { promise: settled, resolve: markSettled } = Promise.withResolvers<void>()
    const job: TrackedJob = {
      id,
      toolCall: undefined,
      kind: record.kind as JobKind,
      label: record.label,
      outputLimitBytes: undefined,
      owner,
      cancel: (reason) => { this.killDetached(job, reason) },
      status: 'running',
      ring: new OutputRing(),
      modelCursor: 0,
      resultDelivered: false,
      state,
      detail: undefined,
      result: undefined,
      startedAt: record.startedAt,
      finishedAt: undefined,
      killReason: undefined,
      settleCause: undefined,
      settled,
      markSettled,
      waitResolvers: new Set(),
      pump: undefined,
      spillPaths: [record.stdoutPath, record.stderrPath],
      cold,
      detachHook: undefined,
    }
    state.job = job
    this.store.set(id, job)
    this.ensureOwnerCleanup(owner)
    record.gen = {
      pid: process.pid,
      ...processStartTime(process.pid) !== undefined ? { pidStartTime: processStartTime(process.pid) as number } : {},
      startedAt: Date.now(),
    }
    record.adoptedAt = Date.now()
    this.writeColdState(cold)

    if (record.settled !== undefined) {
      job.status = record.settled.status
      if (record.settled.detail !== undefined) job.detail = record.settled.detail
      job.finishedAt = record.settled.finishedAt
      this.seedColdRing(job)
      job.markSettled()
      this.emit({ type: 'registered', job: this.view(job) }, owner)
      return job
    }

    if (!processAlive(record.pid, record.pidStartTime)) {
      const anchor = readExitAnchor(record.exitPath)
      const outcome: JobOutcome = anchor !== undefined
        ? outcomeFromAnchor(anchor, 'producer')
        : { status: 'failed', detail: 'detached process vanished before reporting a terminal record' }
      // The process is already gone, so no pump will run: seed the ring from
      // the whole-stream files now, keeping the live retention cap until the
      // model's first terminal read trims it.
      this.seedColdRing(job)
      this.emit({ type: 'registered', job: this.view(job) }, owner)
      this.settle(job, outcome, 'producer', false)
      return job
    }

    this.emit({ type: 'registered', job: this.view(job) }, owner)
    const pumpStop = Promise.withResolvers<void>()
    cold.pumpStop = pumpStop.promise
    cold.resolvePumpStop = pumpStop.resolve
    job.pump = startPump(
      [coldFileSource('stdout', record.stdoutPath), coldFileSource('stderr', record.stderrPath)],
      {
        append: (text, options) => { this.appendRing(state, job.ring, text, options, 'pump') },
        spill: (index, path) => { job.spillPaths[index] = path },
      },
      this.pumpPollMs,
      cold.pumpStop,
    )
    cold.watcher = setInterval(() => { void this.pollDetached(job) }, Math.max(100, this.pumpPollMs))
    cold.watcher.unref()
    return job
  }

  /** Seed an adopted settled record's ring from its whole-stream files (bounded tail). */
  private seedColdRing(job: TrackedJob): void {
    const cold = job.cold
    if (cold === undefined) return
    for (const [channel, path] of [['stdout', cold.stdoutPath], ['stderr', cold.stderrPath]] as const) {
      const tail = readColdFileTail(path, this.retainBytes)
      if (tail.text.length === 0) continue
      job.ring.append(tail.text, { channel, ...tail.truncated ? { gapBefore: true } : {} }, this.retainBytes)
    }
    // Keep the live cap until the first terminal model read (readJob trims to
    // the settled cap); an adopter cannot know whether an earlier generation
    // already consumed the stream, and losing bytes here would be silent.
    job.ring.trim(this.retainBytes)
  }

  /** Poll one adopted detached process for its exit anchor or disappearance. */
  private async pollDetached(job: TrackedJob): Promise<void> {
    const cold = job.cold
    if (cold === undefined || isTerminal(job.status)) return
    const anchor = readExitAnchor(cold.exitPath)
    if (anchor !== undefined) {
      await this.finishAdopted(job, outcomeFromAnchor(anchor, job.settleCause ?? 'producer'), job.settleCause ?? 'producer')
      return
    }
    if (processAlive(cold.pid, cold.pidStartTime)) {
      cold.missingSince = undefined
      return
    }
    // The process is gone but its detached watcher may still be promoting the
    // wrapper's exit-stage file (it polls every couple of seconds). Give that
    // promotion a bounded grace before inferring an unobserved exit.
    cold.missingSince ??= Date.now()
    if (Date.now() - cold.missingSince < 5_000) return
    const outcome: JobOutcome = job.settleCause === 'kill'
      ? { status: 'killed', detail: job.killReason ?? 'killed by request' }
      : { status: 'failed', detail: 'detached process vanished before reporting an exit anchor' }
    await this.finishAdopted(job, outcome, job.settleCause ?? 'producer')
  }

  /** Drain the adopted pump once more, then commit the terminal record. */
  private async finishAdopted(job: TrackedJob, outcome: JobOutcome, cause: JobSettleCause): Promise<void> {
    if (isTerminal(job.status)) return
    this.stopColdPump(job)
    if (job.pump !== undefined) {
      try {
        await job.pump.done
      } catch {
        // A pump never rejects; this keeps a provider defect from blocking settlement.
      }
    }
    this.settle(job, outcome, cause, false)
  }

  /** Kill one adopted detached process group (TERM, then KILL after the grace window). */
  private killDetached(job: TrackedJob, reason?: string): void {
    const cold = job.cold
    if (cold === undefined) return
    if (cold.pid === undefined || !processAlive(cold.pid, cold.pidStartTime)) {
      queueMicrotask(() => {
        void this.finishAdopted(job, { status: 'killed', detail: reason ?? 'process was already gone' }, 'kill')
      })
      return
    }
    const pid = cold.pid
    const pidStartTime = cold.pidStartTime
    signalColdProcess(pid, 'SIGTERM')
    const escalation = setTimeout(() => {
      if (processAlive(pid, pidStartTime)) signalColdProcess(pid, 'SIGKILL')
    }, 3_000)
    escalation.unref()
  }

  /** Persist the terminal anchor for a cold job; contained because settlement must not throw. */
  private persistColdSettlement(job: TrackedJob, outcome: JobOutcome, cause: JobSettleCause): void {
    const cold = job.cold
    if (cold === undefined) return
    const detail = job.detail
    const exitMatch = detail === undefined ? null : /exit code:\s*(-?\d+)/u.exec(detail)
    const signalMatch = detail === undefined ? null : /signal:\s*(\S+)/u.exec(detail)
    cold.record.settled = {
      status: outcome.status,
      ...detail !== undefined ? { detail } : {},
      finishedAt: job.finishedAt ?? Date.now(),
      cause,
      ...exitMatch !== null ? { exitCode: Number(exitMatch[1]) } : {},
      ...signalMatch !== null ? { signal: signalMatch[1] } : {},
    }
    this.writeColdState(cold)
  }

  /** Write one cold record, containing filesystem failures (they must not break lifecycle commits). */
  private writeColdState(state: ColdJobState): void {
    try {
      writeColdRecord(state, state.record)
    } catch (error: unknown) {
      this.ctx.logger.warn(`jobs: could not persist cold state for ${state.record.jobId}: ${String(error)}`)
    }
  }

  /** Stop the adopted exit poll, if any. */
  private stopColdWatch(job: TrackedJob): void {
    const cold = job.cold
    if (cold?.watcher === undefined) return
    clearInterval(cold.watcher)
    cold.watcher = undefined
  }

  /** Release the adopted pump's wait so it drains once and stops. */
  private stopColdPump(job: TrackedJob): void {
    const cold = job.cold
    if (cold?.resolvePumpStop === undefined) return
    const resolve = cold.resolvePumpStop
    cold.resolvePumpStop = undefined
    resolve()
  }

  /**
   * Split teardown targets into cold jobs that detach (process survives) and
   * jobs whose producer must be cancelled. A cold job without a producer
   * detach hook cannot survive, so it stays on the cancel path.
   */
  private splitColdDetach(jobs: readonly TrackedJob[]): { detached: TrackedJob[]; cancelling: TrackedJob[] } {
    const detached: TrackedJob[] = []
    const cancelling: TrackedJob[] = []
    for (const job of jobs) {
      if (!isTerminal(job.status) && this.detachCold(job)) detached.push(job)
      else cancelling.push(job)
    }
    return { detached, cancelling }
  }

  /** Release one live cold job to a later generation (never terminates it). */
  private detachCold(job: TrackedJob): boolean {
    const cold = job.cold
    if (cold === undefined || job.detachHook === undefined) return false
    this.stopColdWatch(job)
    this.stopColdPump(job)
    cold.detached = true
    cold.record.detachedAt ??= Date.now()
    this.writeColdState(cold)
    try {
      job.detachHook()
    } catch (error: unknown) {
      this.ctx.logger.warn(`jobs: cold detach hook for ${job.id} threw: ${String(error)}`)
    }
    return true
  }
}

export default LocalJobRegistry
