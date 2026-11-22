import { closeSync, mkdtempSync, openSync, readFileSync, rmSync, writeSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, expect, it } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import LocalSubprocessRuntime from '@deepseek-ai/dsh-subprocess-local'
import type { SubprocessSpawnSpec } from '@deepseek-ai/dsh-subprocess'

function spec(stdoutFile: string, stderrFile: string, command: string): SubprocessSpawnSpec {
  return {
    argv: ['bash', '-c', command],
    cwd: process.cwd(),
    stdio: {
      stdin: 'ignore',
      stdout: { file: stdoutFile },
      stderr: { file: stderrFile },
    },
    graceMs: 500,
  }
}

async function waitFor(predicate: () => boolean, timeoutMs = 5_000): Promise<void> {
  const started = Date.now()
  while (!predicate()) {
    if (Date.now() - started > timeoutMs) throw new Error('condition not reached in time')
    await new Promise(resolve => setTimeout(resolve, 20))
  }
}

function fileText(path: string): string {
  try { return readFileSync(path, 'utf8') } catch { return '' }
}

describe('whole-stream file output and released ranges', () => {
  it('writes both streams to files, serves them as non-consuming readers, and survives teardown once released', async () => {
    const root = mkdtempSync(join(tmpdir(), 'dsh-file-output-'))
    const stdout = join(root, 'stdout.log')
    const stderr = join(root, 'stderr.log')
    const ctx = new Context()
    const fiber = await ctx.plugin(LocalSubprocessRuntime)
    const handle = ctx.subprocess.spawn(spec(stdout, stderr, "printf 'out-1'; printf 'err-1' 1>&2; sleep 30"))
    try {
      await waitFor(() => fileText(stdout).includes('out-1') && fileText(stderr).includes('err-1'))
      expect(handle.pid).toBeGreaterThan(0)
      expect(handle.collected.stdout?.readFrom(0)).toMatchObject({
        text: 'out-1', nextOffset: 5, lossy: false, spillPath: stdout,
      })
      expect(handle.collected.stderr?.readFrom(0)).toMatchObject({ text: 'err-1', spillPath: stderr })
      // Non-consuming: the same offset reads the same bytes again.
      expect(handle.collected.stdout?.readFrom(0).text).toBe('out-1')
      await new Promise(resolve => setTimeout(resolve, 120))
      expect(handle.collected.stdout?.readFrom(5).text).toBe('')

      handle.release?.()
      expect(handle.released).toBe(true)
      await fiber.dispose()
      // The managed range was released, so service teardown did not signal it.
      expect(() => process.kill(handle.pid as number, 0)).not.toThrow()
    } finally {
      try { process.kill(-(handle.pid as number), 'SIGKILL') } catch { /* already gone */ }
      await handle.done.catch(() => {})
      await fiber.dispose()
      rmSync(root, { recursive: true, force: true })
    }
  }, 20_000)

  it('keeps everything a command writes to the file even after the owner stops reading', async () => {
    const root = mkdtempSync(join(tmpdir(), 'dsh-file-output-'))
    const stdout = join(root, 'stdout.log')
    const stderr = join(root, 'stderr.log')
    const ctx = new Context()
    const fiber = await ctx.plugin(LocalSubprocessRuntime)
    const handle = ctx.subprocess.spawn(spec(stdout, stderr, "printf 'a'; sleep 0.2; printf 'b'"))
    try {
      expect(await handle.done).toMatchObject({ exitCode: 0 })
      expect(fileText(stdout)).toBe('ab')
      expect(handle.collected.stdout?.readFrom(0).text).toBe('ab')
    } finally {
      await fiber.dispose()
      rmSync(root, { recursive: true, force: true })
    }
  }, 20_000)

  it('reports lossy reads when the file shrank below the requested offset', async () => {
    const root = mkdtempSync(join(tmpdir(), 'dsh-file-output-'))
    const file = join(root, 'out.log')
    const ctx = new Context()
    const fiber = await ctx.plugin(LocalSubprocessRuntime)
    const handle = ctx.subprocess.spawn(spec(file, join(root, 'err.log'), "printf '0123456789'; sleep 30"))
    try {
      await waitFor(() => fileText(file).length === 10)
      expect(handle.collected.stdout?.readFrom(4).text).toBe('456789')
      // Truncate and rewrite; an offset past the new EOF is a lossy read from
      // the new head, never an error.
      const rewrite = openSync(file, 'w')
      writeSync(rewrite, 'xy')
      closeSync(rewrite)
      expect(handle.collected.stdout?.readFrom(9)).toMatchObject({ text: '', lossy: true, nextOffset: 2 })
    } finally {
      handle.terminate()
      await handle.waitForExit()
      await fiber.dispose()
      rmSync(root, { recursive: true, force: true })
    }
  }, 20_000)
})
