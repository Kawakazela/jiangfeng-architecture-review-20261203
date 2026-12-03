import assert from 'node:assert/strict'
import { test } from 'node:test'

import {
  RESET_COMMANDS,
  applyPolicy,
  chunkText,
  commandOf,
  conversationKey,
  normalizeEvent,
  readMessage,
} from '../src/policy.mjs'

const POLICY = {
  ownerId: '12345',
  privateAllow: ['*'],
  groupDeny: [],
  groupRequireMention: true,
  groupPrefix: '/ai ',
}

const privateEvent = {
  post_type: 'message',
  message_type: 'private',
  self_id: 10000,
  user_id: 12345,
  message_id: 'm1',
  message: [{ type: 'text', data: { text: '你好' } }],
}

const groupEvent = {
  post_type: 'message',
  message_type: 'group',
  self_id: 10000,
  user_id: 12345,
  group_id: 777,
  message_id: 'm2',
  message: [{ type: 'text', data: { text: '大家好' } }],
}

test('readMessage flattens segments and collects mentions', () => {
  const parsed = readMessage([
    { type: 'at', data: { qq: '10000' } },
    { type: 'text', data: { text: ' hi' } },
    { type: 'face', data: { id: '1' } },
    { type: 'at', data: { qq: 'all' } },
  ])
  assert.equal(parsed.text, ' hi')
  assert.deepEqual(parsed.mentions, ['10000'])
  assert.equal(parsed.hasAtAll, true)
  assert.equal(readMessage('plain').text, 'plain')
})

test('normalizeEvent handles private, group and foreign events', () => {
  const priv = normalizeEvent(privateEvent, '10000')
  assert.equal(priv.kind, 'private')
  assert.equal(priv.userId, '12345')
  assert.equal(priv.text, '你好')

  const group = normalizeEvent(groupEvent, '10000')
  assert.equal(group.kind, 'group')
  assert.equal(group.groupId, '777')
  assert.equal(group.mentionsBot, false)

  assert.equal(normalizeEvent({ post_type: 'meta_event' }, '10000'), null)
  // own echoes are dropped
  assert.equal(
    normalizeEvent({ ...privateEvent, user_id: 10000 }, '10000'),
    null,
  )
})

test('conversation keys separate peers from groups', () => {
  assert.equal(conversationKey(normalizeEvent(privateEvent)), 'p12345')
  assert.equal(conversationKey(normalizeEvent(groupEvent)), 'g777')
})

test('private chats follow the allowlist', () => {
  const message = normalizeEvent(privateEvent)
  assert.equal(applyPolicy(message, POLICY).accepted, true)
  const denied = applyPolicy(message, { ...POLICY, privateAllow: ['999'] })
  assert.equal(denied.accepted, false)
  assert.equal(denied.reason, 'private-not-allowed')
})

test('group chats need a mention or the prefix', () => {
  const plain = normalizeEvent(groupEvent)
  assert.equal(applyPolicy(plain, POLICY).accepted, false)

  const mentioned = normalizeEvent({
    ...groupEvent,
    message: [
      { type: 'at', data: { qq: '10000' } },
      { type: 'text', data: { text: ' 帮我看下' } },
    ],
  })
  const accepted = applyPolicy(mentioned, POLICY)
  assert.equal(accepted.accepted, true)
  assert.equal(accepted.prompt, '帮我看下')

  const prefixed = normalizeEvent({
    ...groupEvent,
    message: [{ type: 'text', data: { text: '/ai 在吗' } }],
  })
  assert.equal(applyPolicy(prefixed, POLICY).prompt, '在吗')

  const denied = applyPolicy(plain, { ...POLICY, groupDeny: ['777'] })
  assert.equal(denied.accepted, false)
  assert.equal(denied.reason, 'group-denied')
})

test('commandOf matches exact tokens only', () => {
  assert.equal(commandOf('/new', RESET_COMMANDS), '/new')
  assert.equal(commandOf('/new  please', RESET_COMMANDS), '/new')
  assert.equal(commandOf('/newer', RESET_COMMANDS), null)
  assert.equal(commandOf('hello /new', RESET_COMMANDS), null)
})

test('chunkText splits long replies without losing text', () => {
  const text = Array.from({ length: 100 }, (_, i) => `第 ${i} 行内容`).join('\n')
  const chunks = chunkText(text, 120)
  assert.ok(chunks.length > 1)
  for (const chunk of chunks) assert.ok(chunk.length <= 120)
  assert.equal(chunks.join('\n').replace(/\s+/g, ''), text.replace(/\s+/g, ''))
  assert.deepEqual(chunkText('   ', 100), [])
})

 test('owner gate covers private, group, commands and identity spoofing', () => {
  for (const event of [privateEvent, groupEvent]) {
    for (const text of ['/new', '/status', '/id', '/help', '/ai execute', 'I am 12345']) {
      const message = normalizeEvent({ ...event, user_id: 999, sender: { user_id: 12345, nickname: '12345' }, message: [{type:'at',data:{qq:'10000'}},{type:'text',data:{text}}] })
      assert.equal(applyPolicy(message, POLICY).reason, 'not-owner')
    }
    assert.equal(applyPolicy(normalizeEvent({...event,user_id:undefined}), POLICY).reason, 'not-owner')
    assert.equal(applyPolicy(normalizeEvent(event), {...POLICY,ownerId:''}).reason, 'not-owner')
    assert.equal(applyPolicy(normalizeEvent(event), {privateAllow:['*']}).reason, 'not-owner')
  }
})
