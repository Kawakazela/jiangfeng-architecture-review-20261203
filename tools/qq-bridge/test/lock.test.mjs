import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'

import { acquireLock } from '../src/lock.mjs'

const lockPath = () => join(mkdtempSync(join(tmpdir(), 'qq-bridge-lock-')), 'state.json.pid')

test('a free lock file is claimed and released', () => {
  const path = lockPath()
  const release = acquireLock(path)
  assert.equal(JSON.parse(readFileSync(path, 'utf8')).pid, process.pid)
  release()
  assert.throws(() => readFileSync(path, 'utf8'), /ENOENT/)
})

test('a live bridge pid blocks the second instance', async () => {
  const path = lockPath()
  const child = spawn(process.execPath, ['-e', 'setTimeout(() => {}, 60000)'], { stdio: 'ignore' })
  try {
    writeFileSync(path, JSON.stringify({ pid: child.pid }))
    assert.throws(() => acquireLock(path), /another bridge is already running/)
  } finally {
    child.kill()
  }
})

test('a stale pid file is taken over', () => {
  const path = lockPath()
  // A pid that is almost certainly free: the platform's max pid on Windows is far below this.
  writeFileSync(path, JSON.stringify({ pid: 999999 }))
  const release = acquireLock(path)
  assert.equal(JSON.parse(readFileSync(path, 'utf8')).pid, process.pid)
  release()
})

test('a corrupt pid file does not block start-up', () => {
  const path = lockPath()
  writeFileSync(path, 'not json')
  const release = acquireLock(path)
  assert.equal(JSON.parse(readFileSync(path, 'utf8')).pid, process.pid)
  release()
})
