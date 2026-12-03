import assert from 'node:assert/strict'
import { test } from 'node:test'

import { OneBotClient } from '../src/onebot.mjs'
import { startFakeOneBot } from './helpers/fake-ws.mjs'

const silentLog = { debug() {}, info() {}, warn() {}, error() {} }
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

test('connects with the token, dispatches events and correlates actions', async () => {
  const server = await startFakeOneBot(({ text, reply }) => {
    const payload = JSON.parse(text)
    if (payload.action === 'get_login_info') {
      reply({ status: 'ok', retcode: 0, data: { user_id: 10000, nickname: 'bot' }, echo: payload.echo })
    }
  })

  const client = new OneBotClient({
    wsUrl: `ws://127.0.0.1:${server.port}`,
    accessToken: 'secret-token',
    log: silentLog,
  })
  const events = []
  client.on('event', (event) => events.push(event))
  client.start()

  try {
    await wait(300)
    assert.match(String(server.headers.authorization ?? ''), /^Bearer secret-token$/)
    assert.match(server.query, /access_token=secret-token/)

    const who = await client.whoAmI()
    assert.deepEqual(who, { userId: '10000', nickname: 'bot' })

    server.send({ post_type: 'message', message_type: 'private', user_id: 12345, message_id: 'm1', message: [] })
    await wait(100)
    assert.equal(events.length, 1)
    assert.equal(events[0].user_id, 12345)
  } finally {
    client.stop()
    await server.stop()
  }
})

test('reconnects after the socket drops', async () => {
  const server = await startFakeOneBot(() => {})
  const client = new OneBotClient({
    wsUrl: `ws://127.0.0.1:${server.port}`,
    reconnectMinMs: 50,
    reconnectMaxMs: 100,
    log: silentLog,
  })
  let ready = 0
  client.on('ready', () => {
    ready += 1
  })
  client.start()

  try {
    await wait(250)
    assert.equal(ready, 1)
    server.closeSocket()
    await wait(500)
    assert.equal(ready, 2)
  } finally {
    client.stop()
    await server.stop()
  }
})

test('actions fail fast when disconnected', async () => {
  const client = new OneBotClient({ wsUrl: 'ws://127.0.0.1:1', log: silentLog, reconnectMinMs: 10000 })
  await assert.rejects(() => client.call('send_private_msg', {}), /not connected/)
  client.stop()
})
