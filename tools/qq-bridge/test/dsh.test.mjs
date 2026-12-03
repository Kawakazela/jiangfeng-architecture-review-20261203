import assert from 'node:assert/strict'
import { copyFileSync, mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'

import { DshRuntime, SessionUnusableError, TurnTimeoutError, assistantTextOf } from '../src/dsh.mjs'

const silentLog = { debug() {}, info() {}, warn() {}, error() {} }

function fakeCommand() {
  const dir = mkdtempSync(join(tmpdir(), 'qq-bridge-dsh-'))
  const script = join(dir, 'run.cmd')
  const fixture = join(dir, 'fake-dsh.mjs')
  copyFileSync(join(import.meta.dirname, 'fixtures', 'fake-dsh.mjs'), fixture)
  writeFileSync(script, `@echo off\r\n"${process.execPath}" "${fixture}" %*\r\n`)
  return script
}

function runtime(options = {}) {
  return new DshRuntime({
    command: fakeCommand(),
    cwd: mkdtempSync(join(tmpdir(), 'qq-bridge-cwd-')),
    provider: 'deepseek-account',
    model: 'deepseek-flash',
    log: silentLog,
    bootTimeoutMs: 15000,
    turnTimeoutMs: 5000,
    ...options,
  })
}

test('assistantTextOf keeps only text blocks', () => {
  const content = [
    { type: 'reasoning', text: 'hidden' },
    { type: 'text', text: 'hello' },
    { type: 'text', text: 'world' },
  ]
  assert.equal(assistantTextOf(content), 'hello\nworld')
  assert.equal(assistantTextOf(undefined), '')
})

test('one turn returns the assistant text', async () => {
  const dsh = runtime()
  try {
    const result = await dsh.runTurn('qq-p-1234-abcd', 'ping')
    assert.equal(result.text, 'echo: ping')
  } finally {
    await dsh.stop()
  }
})

test('a missing session falls back from resume to a fresh prompt', async () => {
  const dsh = runtime()
  try {
    const resumed = await dsh.runTurn('qq-p-resume-ok-0000', 'hi')
    assert.equal(resumed.text, 'echo: hi')
    const fresh = await dsh.runTurn('qq-p-brand-new-0000', 'hi')
    assert.equal(fresh.text, 'echo: hi')
  } finally {
    await dsh.stop()
  }
})

test('a session still owned by a dead runtime is reported as unusable', async () => {
  const dsh = runtime()
  try {
    await assert.rejects(() => dsh.runTurn('qq-p-locked-0000', 'hi'), SessionUnusableError)
  } finally {
    await dsh.stop()
  }
})

test('a failed turn rejects with the runtime error', async () => {  const dsh = runtime()
  try {
    await assert.rejects(() => dsh.runTurn('qq-p-fail-0000', 'please #fail'), /FAKE: fake model failure/)
  } finally {
    await dsh.stop()
  }
})

test('a dropped transport is retried and the turn still answers', async () => {
  const warnings = []
  const log = { ...silentLog, warn: (...parts) => warnings.push(parts.join(' ')) }
  const dsh = runtime({ log })
  try {
    const result = await dsh.runTurn('qq-p-transport-0000', 'hello #transport-once')
    assert.equal(result.text, 'echo: hello #transport-once')
    assert.match(warnings.join('\n'), /transient failure, retrying turn.*attempt=1\/2.*TRANSPORT/)
  } finally {
    await dsh.stop()
  }
})

test('a non-transient failure is not retried', async () => {
  const warnings = []
  const log = { ...silentLog, warn: (...parts) => warnings.push(parts.join(' ')) }
  const dsh = runtime({ log })
  try {
    await assert.rejects(() => dsh.runTurn('qq-p-noretry-0000', 'please #fail'), /fake model failure/)
    assert.equal(warnings.filter((line) => line.includes('retrying turn')).length, 0)
  } finally {
    await dsh.stop()
  }
})

test('a never-ending turn times out', async () => {
  const dsh = runtime({ turnTimeoutMs: 400 })
  try {
    await assert.rejects(() => dsh.runTurn('qq-p-slow-0000', 'be #slow'), TurnTimeoutError)
  } finally {
    await dsh.stop()
  }
})

test('turns inside one session run in submission order', async () => {
  const dsh = runtime()
  try {
    const order = []
    const first = dsh.runTurn('qq-p-order-0000', 'first').then((r) => order.push(r.text))
    const second = dsh.runTurn('qq-p-order-0000', 'second').then((r) => order.push(r.text))
    await Promise.all([first, second])
    assert.deepEqual(order, ['echo: first', 'echo: second'])
  } finally {
    await dsh.stop()
  }
})

test('bad model fails at startup instead of on the first message', async () => {
  const dsh = runtime({ model: 'bad-model' })
  await assert.rejects(() => dsh.ensureStarted(), /bad-model/)
})

test('configured env reaches the runtime child', async () => {
  const dsh = runtime({ model: 'env-probe', env: { QQ_BRIDGE_TEST_ENV: 'from-config' } })
  await assert.rejects(() => dsh.ensureStarted(), /env=from-config/)
})
