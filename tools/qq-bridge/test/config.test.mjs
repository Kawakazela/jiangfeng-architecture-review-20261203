import assert from 'node:assert/strict'
import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'

import { DEFAULTS, loadConfig } from '../src/config.mjs'

function tempFile(name, text) {
  const dir = mkdtempSync(join(tmpdir(), 'qq-bridge-config-'))
  const path = join(dir, name)
  writeFileSync(path, text)
  return path
}

test('missing config falls back to defaults', () => {
  const dir = mkdtempSync(join(tmpdir(), 'qq-bridge-config-'))
  const config = loadConfig(join(dir, 'absent.json'))
  assert.equal(config.configExists, false)
  assert.equal(config.policy.ownerId, '')
  assert.equal(config.onebot.wsUrl, DEFAULTS.onebot.wsUrl)
  assert.deepEqual(config.policy.privateAllow, ['*'])
})

test('a UTF-8 BOM does not break parsing', () => {
  const path = tempFile('config.json', '\uFEFF' + JSON.stringify({ policy: { privateAllow: ['1000000001'] } }))
  const config = loadConfig(path)
  assert.deepEqual(config.policy.privateAllow, ['1000000001'])
})

test('nested overrides keep sibling defaults', () => {
  const path = tempFile(
    'config.json',
    JSON.stringify({ dsh: { model: 'deepseek-flash', hint: '' }, reply: { chunkChars: 1000 } }),
  )
  const config = loadConfig(path)
  assert.equal(config.dsh.model, 'deepseek-flash')
  assert.equal(config.dsh.hint, '')
  assert.equal(config.dsh.provider, DEFAULTS.dsh.provider)
  assert.equal(config.reply.chunkChars, 1000)
  assert.equal(config.policy.queueLimit, DEFAULTS.policy.queueLimit)
})

test('an empty private allowlist remains deny-all', () => {
  const path = tempFile('config.json', JSON.stringify({ policy: { privateAllow: [] } }))
  assert.deepEqual(loadConfig(path).policy.privateAllow, [])
})

test('owner identity is normalized and cannot be a wildcard', () => {
  const numeric = tempFile('config.json', JSON.stringify({policy:{ownerId:1000000001}}))
  assert.equal(loadConfig(numeric).policy.ownerId, '1000000001')
  for (const ownerId of ['*', ['1000000001','999'], '1000000001,999']) {
    assert.throws(()=>loadConfig(tempFile('config.json',JSON.stringify({policy:{ownerId}}))), /ownerId/)
  }
})
