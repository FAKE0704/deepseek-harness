import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { spawnSync } from 'node:child_process'
import { describe, expect, it } from 'vitest'
import { coldWrapCommand } from '../src/index.ts'

function run(command: string): { status: number | null; anchor: Record<string, unknown> | undefined; root: string } {
  const root = mkdtempSync(join(tmpdir(), 'dsh-cold-wrap-'))
  const stage = join(root, 'exit.json')
  const result = spawnSync('bash', ['-c', coldWrapCommand(command, stage)], { encoding: 'utf8' })
  let anchor: Record<string, unknown> | undefined
  try {
    anchor = JSON.parse(readFileSync(stage, 'utf8')) as Record<string, unknown>
  } catch {
    anchor = undefined
  }
  return { status: result.status, anchor, root }
}

describe('cold job command wrapper', () => {
  it('writes a normal exit anchor and preserves the command exit code', () => {
    const { status, anchor, root } = run('printf ok')
    try {
      expect(status).toBe(0)
      expect(anchor).toMatchObject({ exitCode: 0, signal: null })
      expect(typeof anchor?.finishedAt).toBe('number')
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })

  it('writes a signal anchor when the wrapper is terminated', () => {
    const { status, anchor, root } = run('kill -TERM $$')
    try {
      expect(status).toBe(143)
      expect(anchor).toMatchObject({ exitCode: 143, signal: 'SIGTERM' })
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })

  it('still anchors a command that fails under set -e or exits early', () => {
    for (const command of ['set -e; false', 'exit 7']) {
      const { status, anchor, root } = run(command)
      try {
        expect(anchor).toMatchObject({ exitCode: status, signal: null })
      } finally {
        rmSync(root, { recursive: true, force: true })
      }
    }
  })
})
