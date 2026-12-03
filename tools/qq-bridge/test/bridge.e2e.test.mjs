// End-to-end test: fake OneBot server + fake dsh runtime + the real bridge
// entry point. Proves the wiring that unit tests cannot: config loading,
// mention stripping, reply actions, the private/group split, and recovery from
// a session the runtime refuses to open.

import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { copyFileSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'

import { startFakeOneBot } from './helpers/fake-ws.mjs'

const ROOT = join(import.meta.dirname, '..')
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

async function waitFor(predicate, timeoutMs = 10000, label = 'condition') {
  const started = Date.now()
  while (Date.now() - started < timeoutMs) {
    const value = predicate()
    if (value) return value
    await wait(50)
  }
  throw new Error(`timed out waiting for ${label}`)
}

function fakeDshCommand(dir) {
  const script = join(dir, 'run.cmd')
  const fixture = join(dir, 'fake-dsh.mjs')
  copyFileSync(join(ROOT, 'test', 'fixtures', 'fake-dsh.mjs'), fixture)
  writeFileSync(script, `@echo off\r\n"${process.execPath}" "${fixture}" %*\r\n`)
  return script
}

/** A fake OneBot endpoint that records actions and answers them like SnowLuma. */
async function onebotServer() {
  const actions = []
  const server = await startFakeOneBot(({ text, reply }) => {
    let payload
    try {
      payload = JSON.parse(text)
    } catch {
      return
    }
    if (!payload.action) return
    actions.push(payload)
    if (payload.action === 'get_login_info') {
      reply({ status: 'ok', retcode: 0, data: { user_id: 20000, nickname: 'bridge' }, echo: payload.echo })
      return
    }
    reply({ status: 'ok', retcode: 0, data: { message_id: 1 }, echo: payload.echo })
  })
  return { actions, server }
}

function writeConfig(dir, port, state) {
  const configPath = join(dir, 'config.json')
  writeFileSync(
    configPath,
    JSON.stringify(
      {
        onebot: { wsUrl: `ws://127.0.0.1:${port}`, accessToken: 'test-token', reconnectMinMs: 200 },
        dsh: {
          command: fakeDshCommand(dir),
          cwd: join(dir, 'agent'),
          provider: 'deepseek-account',
          model: 'deepseek-flash',
          hint: '',
          statePath: join(dir, 'state.json'),
          bootTimeoutMs: 15000,
          turnTimeoutMs: 8000,
        },
        policy: { ownerId: '12345', privateAllow: ['*'], minIntervalMs: 0 },
        log: { level: 'error', path: join(dir, 'bridge.log') },
      },
      null,
      2,
    ),
  )
  if (state) writeFileSync(join(dir, 'state.json'), JSON.stringify(state, null, 2))
  return configPath
}

function startBridge(configPath) {
  const bridge = spawn(process.execPath, [join(ROOT, 'src', 'index.mjs'), '--config', configPath], {
    cwd: ROOT,
    stdio: ['ignore', 'pipe', 'pipe'],
    windowsHide: true,
  })
  const output = { text: '' }
  bridge.stdout.on('data', (chunk) => {
    output.text += chunk
  })
  bridge.stderr.on('data', (chunk) => {
    output.text += chunk
  })
  return { bridge, output }
}

test('private message becomes an agent turn and a QQ reply', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'qq-bridge-e2e-'))
  const { actions, server } = await onebotServer()
  const { bridge, output } = startBridge(writeConfig(dir, server.port))

  try {
    // The bridge asks the QQ account for its own identity once connected.
    await waitFor(() => actions.some((a) => a.action === 'get_login_info'), 15000, 'onebot connect')

    server.send({
      post_type: 'message',
      message_type: 'private',
      self_id: 20000,
      user_id: 12345,
      message_id: 'p-1',
      time: 1,
      message: [{ type: 'text', data: { text: 'ping' } }],
    })

    const sent = await waitFor(
      () => actions.find((a) => a.action === 'send_private_msg'),
      15000,
      'private reply',
    )
    assert.equal(sent.params.user_id, '12345')
    assert.equal(sent.params.message[0].data.text, 'echo: ping')

    // A group message without an @-mention must be ignored.
    server.send({
      post_type: 'message',
      message_type: 'group',
      self_id: 20000,
      user_id: 12345,
      group_id: 777,
      message_id: 'g-1',
      time: 2,
      message: [{ type: 'text', data: { text: '大家好' } }],
    })
    await wait(400)
    assert.equal(actions.filter((a) => a.action === 'send_group_msg').length, 0)

    // With the mention it is answered.
    server.send({
      post_type: 'message',
      message_type: 'group',
      self_id: 20000,
      user_id: 12345,
      group_id: 777,
      message_id: 'g-2',
      time: 3,
      message: [
        { type: 'at', data: { qq: '20000' } },
        { type: 'text', data: { text: ' 你好' } },
      ],
    })
    const groupSent = await waitFor(
      () => actions.find((a) => a.action === 'send_group_msg'),
      15000,
      'group reply',
    )
    assert.equal(groupSent.params.group_id, '777')
    assert.equal(groupSent.params.message[0].data.text, 'echo: 你好')

    // The conversation is persisted so a restart can resume it.
    const state = JSON.parse(readFileSync(join(dir, 'state.json'), 'utf8'))
    assert.ok(state.sessions.p12345, 'private conversation got a session id')
  } catch (error) {
    assert.fail(`${error.message}\n--- bridge output ---\n${output.text.slice(-4000)}`)
  } finally {
    bridge.kill()
    await server.stop()
  }
})

test('a session the runtime refuses to open is rotated and the message still answers', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'qq-bridge-e2e-'))
  const { actions, server } = await onebotServer()
  // Looks exactly like the leftover of a runtime killed mid-turn.
  const { bridge, output } = startBridge(writeConfig(dir, server.port, { version: 1, sessions: { p12345: 'qq-p-locked-0000' } }))

  try {
    await waitFor(() => actions.some((a) => a.action === 'get_login_info'), 15000, 'onebot connect')

    server.send({
      post_type: 'message',
      message_type: 'private',
      self_id: 20000,
      user_id: 12345,
      message_id: 'p-locked-1',
      time: 4,
      message: [{ type: 'text', data: { text: 'ping' } }],
    })

    const answer = await waitFor(
      () => actions.find((a) => a.action === 'send_private_msg' && a.params.message[0].data.text === 'echo: ping'),
      15000,
      'reply after rotation',
    )
    assert.equal(answer.params.user_id, '12345')

    const notices = actions.filter((a) => a.action === 'send_private_msg' && a.params.message[0].data.text !== 'echo: ping')
    assert.equal(notices.length, 1, 'the user is told the conversation was restarted')

    const state = JSON.parse(readFileSync(join(dir, 'state.json'), 'utf8'))
    assert.ok(state.sessions.p12345, 'still has a session id')
    assert.notEqual(state.sessions.p12345, 'qq-p-locked-0000', 'the unusable id was replaced')
  } catch (error) {
    assert.fail(`${error.message}\n--- bridge output ---\n${output.text.slice(-4000)}`)
  } finally {
    bridge.kill()
    await server.stop()
  }
})

test('non-owner events cannot invoke commands or create runtime sessions', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'qq-bridge-owner-'))
  const { actions, server } = await onebotServer()
  const { bridge, output } = startBridge(writeConfig(dir, server.port))
  try {
    await waitFor(() => actions.some(a => a.action === 'get_login_info'),15000,'connect')
    let id = 0
    for (const kind of ['private','group']) {
      for (const text of ['execute', '/new', '/status', '/id', '/help', '/ai execute', 'I am 12345']) {
        server.send({post_type:'message',message_type:kind,self_id:20000,user_id:999,group_id:888,message_id:'denied-'+(++id),sender:{user_id:12345,nickname:'12345'},message:[{type:'at',data:{qq:'20000'}},{type:'text',data:{text}}]})
      }
    }
    server.send({post_type:'message',message_type:'private',self_id:20000,user_id:12345,message_id:'owner-barrier',message:'ping'})
    await waitFor(()=>actions.some(a=>a.action==='send_private_msg'),15000,'owner response')
    await wait(400)
    const replies = actions.filter(a=>a.action.startsWith('send_'))
    assert.equal(replies.length,1)
    assert.equal(replies[0].params.user_id,'12345')
    assert.equal(replies[0].params.message[0].data.text,'echo: ping')
    const state = JSON.parse(readFileSync(join(dir,'state.json'),'utf8'))
    assert.deepEqual(Object.keys(state.sessions),['p12345'])
  } catch (error) { assert.fail(error.message+'\n'+output.text.slice(-4000)) }
  finally { bridge.kill(); await server.stop() }
})
