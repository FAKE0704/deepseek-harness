/**
 * Durable state for cold-separated background jobs: the on-disk record, the
 * whole-stream files, the exit anchor, process-identity verification, and the
 * orphan/retention sweep. One directory per job keeps a command's output and
 * terminal facts readable after the harness generation that spawned it exits.
 *
 * The layout is deliberately plain files rather than a database: a new
 * generation (or a human) can inspect and adopt a job without this process
 * having ever seen it. Every mutation is an atomic rename of a complete JSON
 * document, so a generation killed mid-write leaves either the old or the new
 * record, never a torn one.
 * @module @deepseek-ai/jobs-local/cold
 */

import {
  closeSync, existsSync, fstatSync, mkdirSync, openSync, readFileSync, readdirSync, readSync, renameSync,
  rmSync, statSync, writeFileSync,
} from 'node:fs'
import { spawn } from 'node:child_process'
import { homedir, tmpdir } from 'node:os'
import { dirname, join } from 'node:path'

/** Current durable record version; a later shape must migrate rather than guess. */
export const COLD_RECORD_VERSION = 1

/** Kind of a cold job's terminal settlement source, for audit and adoption cause mapping. */
export type ColdSettleCause = 'producer' | 'kill' | 'teardown' | 'sweep'

/** Terminal facts written once per job, by whichever generation observed them. */
export interface ColdSettled {
  status: 'completed' | 'killed' | 'failed'
  detail?: string
  finishedAt: number
  cause: ColdSettleCause
  exitCode?: number | null
  signal?: string | null
}

/** The opaque identity of one harness generation (pid + start time defeats pid reuse). */
export interface ColdGeneration {
  pid: number
  pidStartTime?: number
  startedAt: number
}

/** One job's durable record. Paths are absolute and stored so adoption needs no root guess. */
export interface ColdRecord {
  version: typeof COLD_RECORD_VERSION
  jobId: string
  owner?: string
  kind: string
  label: string
  startedAt: number
  updatedAt: number
  stdoutPath: string
  stderrPath: string
  exitPath: string
  pid?: number
  pidStartTime?: number | undefined
  /** The generation that last registered or adopted this job. */
  gen?: ColdGeneration
  detachedAt?: number
  adoptedAt?: number
  settled?: ColdSettled
}

/** Paths issued for one cold job before its producer spawns. */
export interface ColdPaths {
  dir: string
  stdoutPath: string
  stderrPath: string
  exitPath: string
  /** Writable temp staging path for the exit anchor (watcher promotes it). */
  exitStagePath: string
  metaPath: string
}

/** One file-backed pull source exposed to the registry pump. */
export interface ColdFileSource {
  channel: 'stdout' | 'stderr'
  read(fromByte: number): { text: string; nextOffset: number; lossy: boolean; spillPath: string }
}

/** One sweep decision about an existing record. */
export interface ColdSweepDecision {
  record: ColdRecord
  action: 'settled' | 'killed' | 'pruned'
  detail?: string
  /** Terminal facts to persist (absent for `pruned`). */
  settled?: ColdSettled
  /** Process group to signal for a killed orphan. */
  killPid?: number
}

/**
 * Resolve the durable cold-job root: `DSH_JOBS_DIR` > `$DSH_HOME/jobs` >
 * `~/.dsh/jobs`. The same resolution runs in every generation so adoption
 * finds the same tree.
 * @param env - environment to consult; defaults to `process.env`.
 * @param home - home directory fallback; defaults to `os.homedir()`.
 * @returns absolute state root.
 */
export function resolveColdRoot(env: NodeJS.ProcessEnv = process.env, home: string = homedir()): string {
  const explicit = env.DSH_JOBS_DIR?.trim()
  if (explicit !== undefined && explicit.length > 0) return explicit
  const dshHome = env.DSH_HOME?.trim()
  if (dshHome !== undefined && dshHome.length > 0) return join(dshHome, 'jobs')
  return join(home, '.dsh', 'jobs')
}

/** Filesystem-safe owner bucket; session ids are opaque strings. */
export function ownerBucket(owner: string | undefined): string {
  const raw = owner ?? '_unowned'
  return raw.replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 120) || '_unowned'
}

/**
 * Issue the durable paths for one job, creating its directory.
 * @param root - cold-job state root.
 * @param owner - owning session id, when any.
 * @param jobId - registry-issued job id.
 * @returns absolute paths, with the directory materialized owner-only.
 */
export function createColdPaths(root: string, owner: string | undefined, jobId: string): ColdPaths {
  const dir = join(root, ownerBucket(owner), jobId)
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  return {
    dir,
    stdoutPath: join(dir, 'stdout.log'),
    stderrPath: join(dir, 'stderr.log'),
    exitPath: join(dir, 'exit.json'),
    exitStagePath: join(tmpdir(), `dsh-job-exit-${jobId}.json`),
    metaPath: join(dir, 'meta.json'),
  }
}

/** The watcher script: wait for the exact process to exit, then promote its anchor. */
const EXIT_WATCHER_SCRIPT = String.raw`
pid="$1"; start="$2"; stage="$3"; anchor="$4"
alive() {
  if [ -n "$start" ]; then
    if [ ! -r "/proc/$pid/stat" ]; then return 1; fi
    current=$(sed 's/^.*) //' "/proc/$pid/stat" 2>/dev/null | cut -d' ' -f20)
    if [ -n "$current" ] && [ "$current" != "$start" ]; then return 1; fi
    return 0
  fi
  kill -0 "$pid" 2>/dev/null
}
while alive; do
  if [ -e "$anchor" ]; then exit 0; fi
  sleep 2
done
if [ -e "$anchor" ]; then exit 0; fi
if [ -r "$stage" ]; then
  mv -f "$stage" "$anchor" 2>/dev/null || { cp -f "$stage" "$anchor" 2>/dev/null && rm -f "$stage"; }
else
  printf '{"exitCode":null,"observedExit":true,"finishedAt":%s}\n' "$(date +%s%3N)" > "$anchor.tmp" 2>/dev/null && mv -f "$anchor.tmp" "$anchor" 2>/dev/null
fi
`

/**
 * Spawn the detached exit watcher for one cold job. It is a plain POSIX shell
 * loop outside every harness-managed process range: it survives the owning
 * generation, exits as soon as the command is gone (or the registry already
 * wrote the anchor), and promotes the wrapper's exit-stage file into the
 * durable anchor. Failures are silent by design: adoption also infers from a
 * dead pid, so a missing watcher degrades the exit detail, not the mechanism.
 * @param options - process identity, stage file, and durable anchor path.
 */
export function startExitWatcher(options: {
  pid: number
  pidStartTime?: number
  stagePath: string
  exitPath: string
}): void {
  try {
    const child = spawn('sh', [
      '-c', EXIT_WATCHER_SCRIPT, 'dsh-job-exit-watcher',
      String(options.pid), options.pidStartTime === undefined ? '' : String(options.pidStartTime),
      options.stagePath, options.exitPath,
    ], { detached: true, stdio: 'ignore' })
    child.unref()
    child.once('error', () => { /* adoption infers from pid death when the watcher cannot start. */ })
  } catch {
    // Same degradation as a failed spawn: the pid liveness inference still works.
  }
}

/** Write one record atomically (temp file + rename in the same directory). */
export function writeColdRecord(paths: Pick<ColdPaths, 'metaPath'>, record: ColdRecord): void {
  record.updatedAt = Date.now()
  const temp = `${paths.metaPath}.${process.pid}.tmp`
  writeFileSync(temp, `${JSON.stringify(record)}\n`, { encoding: 'utf8', mode: 0o600 })
  renameSync(temp, paths.metaPath)
}

/**
 * Read one record; malformed or foreign-version documents read as absent so
 * adoption never trusts a half-written or future shape.
 * @param metaPath - record path.
 * @returns the record, or undefined when absent/invalid.
 */
export function readColdRecord(metaPath: string): ColdRecord | undefined {
  try {
    const parsed: unknown = JSON.parse(readFileSync(metaPath, 'utf8'))
    if (parsed === null || typeof parsed !== 'object') return undefined
    const raw = parsed as Record<string, unknown>
    if (raw.version !== COLD_RECORD_VERSION || typeof raw.jobId !== 'string') return undefined
    return raw as unknown as ColdRecord
  } catch {
    return undefined
  }
}

/**
 * List every record under one owner bucket (running and settled).
 * @param root - cold-job state root.
 * @param owner - owning session id.
 * @returns existing records in directory order.
 */
export function listColdRecords(root: string, owner: string): ColdRecord[] {
  const bucket = join(root, ownerBucket(owner))
  let entries: string[]
  try {
    entries = readdirSync(bucket)
  } catch {
    return []
  }
  const records: ColdRecord[] = []
  for (const entry of entries) {
    const record = readColdRecord(join(bucket, entry, 'meta.json'))
    if (record !== undefined) records.push(record)
  }
  return records
}

/** Remove one job's whole durable directory (explicit removal or retention prune). */
export function removeColdPaths(root: string, owner: string | undefined, jobId: string): void {
  const dir = join(root, ownerBucket(owner), jobId)
  try {
    rmSync(dir, { recursive: true, force: true })
  } catch {
    // Deletion is best-effort: a retry on the next sweep converges.
  }
}

/**
 * Read the terminal exit anchor a detached wrapper writes.
 * @param exitPath - anchor path.
 * @returns parsed anchor facts, or undefined while the command runs.
 */
export function readExitAnchor(exitPath: string): {
  exitCode: number | null
  signal?: string | null
  finishedAt?: number
  observedExit?: true
} | undefined {
  try {
    const parsed: unknown = JSON.parse(readFileSync(exitPath, 'utf8'))
    if (parsed === null || typeof parsed !== 'object') return undefined
    const anchor = parsed as { exitCode?: unknown; signal?: unknown; finishedAt?: unknown; observedExit?: unknown }
    if (anchor.exitCode !== null && typeof anchor.exitCode !== 'number') return undefined
    return {
      exitCode: anchor.exitCode,
      ...typeof anchor.signal === 'string' || anchor.signal === null ? { signal: anchor.signal } : {},
      ...typeof anchor.finishedAt === 'number' ? { finishedAt: anchor.finishedAt } : {},
      ...anchor.observedExit === true ? { observedExit: true as const } : {},
    }
  } catch {
    return undefined
  }
}

/** Map an exit anchor onto the terminal vocabulary (a signal death is `killed`). */
export function outcomeFromAnchor(
  anchor: { exitCode: number | null; signal?: string | null; finishedAt?: number; observedExit?: true },
  settleCause: ColdSettleCause,
): { status: 'completed' | 'killed'; detail: string; exitCode: number | null; signal?: string | null } {
  const signal = anchor.signal ?? null
  if (signal !== null || settleCause === 'kill' || settleCause === 'sweep') {
    return {
      status: 'killed',
      detail: signal !== null ? `signal: ${signal}` : 'killed by request',
      exitCode: anchor.exitCode,
      signal,
    }
  }
  if (anchor.exitCode === null && anchor.observedExit === true) {
    return {
      status: 'completed',
      detail: 'exit status unavailable (detached process ended while no generation observed it)',
      exitCode: null,
    }
  }
  return { status: 'completed', detail: `exit code: ${anchor.exitCode ?? 0}`, exitCode: anchor.exitCode }
}

/**
 * The process start time from `/proc/<pid>/stat` (field 22), in clock ticks.
 * Linux only; other platforms report undefined and adoption falls back to a
 * bare liveness check.
 * @param pid - process id.
 * @returns the start time, or undefined.
 */
export function processStartTime(pid: number): number | undefined {
  try {
    const stat = readFileSync(`/proc/${String(pid)}/stat`, 'utf8')
    // The comm field may contain spaces and parentheses; the start time is the
    // 22nd field after the final ')', so split there.
    const tail = stat.slice(stat.lastIndexOf(')') + 2).split(' ')
    const start = Number(tail[19])
    return Number.isSafeInteger(start) && start > 0 ? start : undefined
  } catch {
    return undefined
  }
}

/**
 * Whether a process is still the exact process the record names. A pid that is
 * gone reads dead; a pid whose start time differs was reused and reads dead.
 * @param pid - recorded pid.
 * @param pidStartTime - recorded start time, when the spawning platform had one.
 * @returns whether the recorded process is alive.
 */
export function processAlive(pid: number | undefined, pidStartTime?: number): boolean {
  if (pid === undefined || !Number.isSafeInteger(pid) || pid <= 0) return false
  try {
    process.kill(pid, 0)
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'EPERM') return false
  }
  const current = processStartTime(pid)
  if (pidStartTime !== undefined && current !== undefined && current !== pidStartTime) return false
  return true
}

/** Signal one detached process group, containing the race with its exit. */
export function signalColdProcess(pid: number, signal: NodeJS.Signals): void {
  try {
    process.kill(-pid, signal)
  } catch {
    try {
      process.kill(pid, signal)
    } catch {
      // Already gone; idempotent teardown.
    }
  }
}

/**
 * The complete UTF-8 prefix length of a byte buffer (a trailing partial code
 * point is withheld so a chunk never ends mid-character).
 * @param buffer - tail bytes.
 * @returns complete prefix length.
 */
export function completeUtf8Length(buffer: Buffer): number {
  if (buffer.length === 0) return 0
  const end = buffer.length
  for (let back = 1; back <= 3 && end - back >= 0; back += 1) {
    const byte = buffer[end - back] as number
    if ((byte & 0xC0) === 0x80) continue
    const needed = byte >= 0xF0 ? 4 : byte >= 0xE0 ? 3 : byte >= 0xC0 ? 2 : 1
    return needed > back ? end - back : end
  }
  return end
}

/**
 * Read one live whole-stream file from an absolute byte offset, without
 * consuming it.
 * @param path - whole-stream file.
 * @param fromByte - byte offset to resume from.
 * @returns the delta, the next offset, and whether the offset slid below the file head.
 */
export function readColdFile(
  path: string,
  fromByte: number,
): { text: string; nextOffset: number; lossy: boolean; spillPath: string } {
  let fd: number
  try {
    fd = openSync(path, 'r')
  } catch {
    return { text: '', nextOffset: fromByte, lossy: false, spillPath: path }
  }
  try {
    const size = fstatSync(fd).size
    const start = Math.min(fromByte, size)
    const length = size - start
    const buffer = Buffer.alloc(length)
    if (length > 0) readSync(fd, buffer, 0, length, start)
    const complete = completeUtf8Length(buffer)
    return {
      text: buffer.subarray(0, complete).toString('utf8'),
      nextOffset: start + complete,
      lossy: fromByte > size,
      spillPath: path,
    }
  } finally {
    closeSync(fd)
  }
}

/**
 * Read at most the last `maxBytes` of one file. Used to seed an adopted ring
 * within its retention cap without loading a whole log.
 * @param path - whole-stream file.
 * @param maxBytes - retention budget.
 * @returns the tail text and whether the head was dropped.
 */
export function readColdFileTail(path: string, maxBytes: number): { text: string; truncated: boolean } {
  let fd: number
  try {
    fd = openSync(path, 'r')
  } catch {
    return { text: '', truncated: false }
  }
  try {
    const size = fstatSync(fd).size
    const length = Math.min(size, Math.max(0, maxBytes))
    const buffer = Buffer.alloc(length)
    if (length > 0) readSync(fd, buffer, 0, length, size - length)
    const complete = completeUtf8Length(buffer)
    return { text: buffer.subarray(0, complete).toString('utf8'), truncated: size > length }
  } finally {
    closeSync(fd)
  }
}

/** Turn a cold file into the registry's pull-source shape. */
export function coldFileSource(channel: 'stdout' | 'stderr', path: string): ColdFileSource {
  return { channel, read: (fromByte: number) => readColdFile(path, fromByte) }
}

/**
 * Plan one sweep over every owner bucket: infer settlements for vanished
 * processes, collect running orphans whose owning generation is gone and
 * whose age exceeds the cap, and prune settled records past retention.
 * The caller performs the returned actions (record writes and kills) so this
 * planner stays pure and testable.
 * @param root - cold-job state root.
 * @param options - now, orphan age cap, and settled retention.
 * @returns decisions in directory order; running jobs owned by a live generation are omitted.
 */
export function planColdSweep(
  root: string,
  options: { now: number; maxAgeMs: number; retentionMs: number },
): ColdSweepDecision[] {
  const decisions: ColdSweepDecision[] = []
  let buckets: string[]
  try {
    buckets = readdirSync(root)
  } catch {
    return decisions
  }
  for (const bucket of buckets) {
    let entries: string[]
    try {
      entries = readdirSync(join(root, bucket))
    } catch {
      continue
    }
    for (const jobId of entries) {
      const metaPath = join(root, bucket, jobId, 'meta.json')
      const record = readColdRecord(metaPath)
      if (record === undefined) continue
      if (record.settled !== undefined) {
        if (options.now - record.settled.finishedAt >= options.retentionMs) {
          decisions.push({ record, action: 'pruned', detail: 'settled record past retention' })
        }
        continue
      }
      if (!processAlive(record.pid, record.pidStartTime)) {
        decisions.push({
          record,
          action: 'settled',
          detail: 'detached process vanished without a terminal record (exit status unknown)',
          settled: {
            status: 'failed',
            detail: 'detached process vanished before reporting a terminal record',
            finishedAt: options.now,
            cause: 'sweep',
          },
        })
        continue
      }
      if (record.gen !== undefined && processAlive(record.gen.pid, record.gen.pidStartTime)) continue
      if (options.now - record.startedAt < options.maxAgeMs) continue
      decisions.push({
        record,
        action: 'killed',
        detail: `orphan detached job exceeded the ${String(Math.round(options.maxAgeMs / 60_000))}min cap with no live generation`,
        settled: {
          status: 'killed',
          detail: 'orphan detached job collected by cold-job sweep',
          finishedAt: options.now,
          cause: 'sweep',
        },
        ...record.pid !== undefined ? { killPid: record.pid } : {},
      })
    }
  }
  return decisions
}

/**
 * Whether a record's own finishedAt is older than retention (used by callers
 * that keep a settled record in memory).
 * @param record - cold record.
 * @param now - epoch ms.
 * @param retentionMs - retention window.
 * @returns whether the record should be pruned.
 */
export function coldRecordExpired(record: ColdRecord, now: number, retentionMs: number): boolean {
  return record.settled !== undefined && now - record.settled.finishedAt >= retentionMs
}

/**
 * Remove empty owner buckets after job directories are pruned, so a long-lived
 * state root does not accumulate one directory per historical session.
 * @param root - cold-job state root.
 */
export function pruneEmptyBuckets(root: string): void {
  let buckets: string[]
  try {
    buckets = readdirSync(root)
  } catch {
    return
  }
  for (const bucket of buckets) {
    const path = join(root, bucket)
    try {
      if (statSync(path).isDirectory() && readdirSync(path).length === 0) rmSync(path, { recursive: true, force: true })
    } catch {
      // Another generation may be writing; a later sweep converges.
    }
  }
}

/**
 * Ensure the state root exists owner-only.
 * @param root - cold-job state root.
 */
export function ensureColdRoot(root: string): void {
  mkdirSync(root, { recursive: true, mode: 0o700 })
}

/**
 * Read one record directly by job id and owner.
 * @param root - cold-job state root.
 * @param owner - owning session id, when any.
 * @param jobId - job id.
 * @returns the record, or undefined.
 */
export function findColdRecord(root: string, owner: string | undefined, jobId: string): ColdRecord | undefined {
  return readColdRecord(join(root, ownerBucket(owner), jobId, 'meta.json'))
}

/** Whether a directory entry exists (used to distinguish an absent record from an empty dir). */
export function coldRecordExists(root: string, owner: string | undefined, jobId: string): boolean {
  return existsSync(join(root, ownerBucket(owner), jobId, 'meta.json'))
}

/** Parent directory of a cold record's meta path (for pruning one job directory). */
export function coldDirOf(metaPath: string): string {
  return dirname(metaPath)
}

/** The meta path of one record already read from disk. */
export function coldMetaPath(record: ColdRecord): string {
  return join(dirname(record.stdoutPath), 'meta.json')
}
