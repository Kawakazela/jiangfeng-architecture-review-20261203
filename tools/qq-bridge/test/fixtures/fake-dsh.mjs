// Fake DSH SDK runtime used by the unit tests.
//
// Speaks the same newline-framed JSON-RPC protocol as `dsh --profile sdk` and
// exercises the interesting paths: resume hit/miss, normal turn, failed turn,
// and a turn that never ends (timeout).

import { createInterface } from 'node:readline'

const known = new Set(['qq-p-resume-ok-0000'])
const turns = new Map()
// Sessions that should fail their first turn with a dropped transport, then
// succeed: mirrors an upstream HTTPS connection dying mid-request.
const transportOnce = new Map()
let seq = 0
let initialized = false

// Sessions whose owning runtime died mid-turn: the real runtime keeps the write
// handle, so resume reports it as active and the first prompt says it exists.
const locked = (sessionId) => String(sessionId ?? '').includes('locked')

const rl = createInterface({ input: process.stdin })
rl.on('line', (line) => {
  const text = line.trim()
  if (!text) return
  let message
  try {
    message = JSON.parse(text)
  } catch {
    return
  }
  handle(message)
})

function write(payload) {
  process.stdout.write(JSON.stringify(payload) + '\n')
}

function reply(id, result) {
  write({ jsonrpc: '2.0', id, result })
}

function error(id, message) {
  write({ jsonrpc: '2.0', id, error: { code: -32603, message } })
}

function emit(sessionId, event) {
  seq += 1
  write({ jsonrpc: '2.0', method: 'session.event', params: { sessionId, event: { ...event, seq } } })
}

function turnNumber(sessionId) {
  const next = (turns.get(sessionId) ?? 0) + 1
  turns.set(sessionId, next)
  return next
}

function handle(message) {
  const { id, method, params } = message
  if (method === 'initialize') {
    if (params?.model === 'bad-model') {
      error(id, 'no adapter for model "bad-model"')
      return
    }
    if (params?.model === 'env-probe') {
      error(id, `env=${process.env.QQ_BRIDGE_TEST_ENV ?? '<unset>'}`)
      return
    }
    initialized = true
    reply(id, { serverInfo: { name: 'deepseek-harness-sdk-runtime', version: 'fake' } })
    return
  }
  if (!initialized) {
    error(id, 'not initialized')
    return
  }
  if (method === 'session/resume') {
    if (locked(params?.sessionId)) {
      error(id, `session "${params?.sessionId}" is already owned by an active write handle`)
      return
    }
    if (known.has(params?.sessionId)) reply(id, {})
    else error(id, `session not found: ${params?.sessionId}`)
    return
  }
  if (method === 'session/prompt') {
    const sessionId = params.sessionId
    const text = params.contentBlocks?.map((block) => block.text ?? '').join('') ?? ''
    if (locked(sessionId)) {
      error(id, `session "${sessionId}" already exists`)
      return
    }
    reply(id, { messageId: `msg-${seq + 1}` })
    const turn = turnNumber(sessionId)
    const transportAttempt = (transportOnce.get(sessionId) ?? 0) + 1
    transportOnce.set(sessionId, transportAttempt)
    setImmediate(() => {
      emit(sessionId, { type: 'turn/start', data: { turn } })
      if (text.includes('#transport-once') && transportAttempt === 1) {
        emit(sessionId, {
          type: 'turn/end',
          data: {
            turn,
            reason: {
              kind: 'error',
              error: { code: 'TRANSPORT', message: 'DeepSeek Messages transport failed' },
            },
          },
        })
        return
      }
      if (text.includes('#fail')) {
        emit(sessionId, {
          type: 'turn/end',
          data: { turn, reason: { kind: 'error', error: { message: 'fake model failure', code: 'FAKE' } } },
        })
        return
      }
      if (text.includes('#slow')) return
      emit(sessionId, {
        type: 'assistant/message',
        data: {
          turn,
          step: 1,
          message: {
            role: 'assistant',
            content: [
              { type: 'reasoning', text: 'thinking' },
              { type: 'text', text: `echo: ${text}` },
            ],
          },
        },
      })
      emit(sessionId, { type: 'turn/end', data: { turn, reason: { kind: 'completed' } } })
    })
    return
  }
  if (method === 'session/wait') {
    reply(id, {})
    return
  }
  if (method === 'session/working-directory/get') {
    reply(id, { cwd: process.cwd() })
    return
  }
  if (method === 'shutdown') {
    reply(id, {})
    setTimeout(() => process.exit(0), 5)
    return
  }
  error(id, `unknown method ${method}`)
}
