// qq-bridge entry point.
//
//   QQ user  <->  SnowLuma (OneBot v11)  <->  this bridge  <->  dsh --profile sdk
//
// The bridge is stateless apart from a small state.json that remembers which
// agent session belongs to which QQ conversation.

import { readFileSync, renameSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

import { loadConfig } from './config.mjs'
import { createLogger } from './logger.mjs'
import { acquireLock } from './lock.mjs'
import { DshRuntime, DshUnavailableError, TurnTimeoutError, isSessionUnusable, isTransientError } from './dsh.mjs'
import { OneBotClient } from './onebot.mjs'
import {
  Deduper,
  HELP_COMMANDS,
  ID_COMMANDS,
  RESET_COMMANDS,
  STATUS_COMMANDS,
  applyPolicy,
  chunkText,
  commandOf,
  conversationKey,
  newSessionId,
  normalizeEvent,
} from './policy.mjs'

const HELP_TEXT = [
  '我是接在 QQ 上的 DeepSeek Harness。',
  '私聊直接说话即可；群里 @我 或者用 /ai 开头。',
  '',
  '指令：',
  '/new      开一段新对话（清空上下文）',
  '/status   查看运行状态',
  '/id       查看当前会话标识',
  '/help     显示这条帮助',
].join('\n')

function parseArgs(argv) {
  const args = { config: 'config.json' }
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i]
    if (token === '--config' || token === '-c') args.config = argv[++i] ?? args.config
    else if (token === '--help' || token === '-h') args.help = true
  }
  return args
}

function loadState(path) {
  try {
    const raw = JSON.parse(readFileSync(path, 'utf8'))
    if (raw?.version === 1 && raw.sessions && typeof raw.sessions === 'object') {
      return { version: 1, sessions: { ...raw.sessions } }
    }
  } catch {
    // Missing or corrupt state is not fatal: conversations start fresh.
  }
  return { version: 1, sessions: {} }
}

function saveState(path, state) {
  const tmp = `${path}.tmp-${process.pid}`
  writeFileSync(tmp, JSON.stringify({ ...state, updatedAt: new Date().toISOString() }, null, 2))
  renameSync(tmp, path)
}

function friendlyError(error, log) {
  if (error instanceof TurnTimeoutError) {
    return '这次回答等太久了，已经中断。可以换个说法再问一次。'
  }
  if (error instanceof DshUnavailableError) {
    log.error('dsh unavailable:', error.message)
    return '后端 agent 暂时不可用（运行时没起来）。请稍后再试，管理员可以看 bridge.log。'
  }
  log.error('turn failed:', error.message)
  const text = String(error.message ?? error)
  if (/MISSING_CREDENTIAL|SIGN_IN_REQUIRED/i.test(text)) {
    return '模型凭据失效或未登录，先在 DeepSeek Harness 里登录一次再试。'
  }
  if (isTransientError(error)) {
    return '刚跟模型服务之间连接抖了一下，自动重试几次也没成。你再发一遍试试。'
  }
  return `出错了：${text.length > 300 ? text.slice(0, 300) + '…' : text}`
}

async function main() {
  const args = parseArgs(process.argv.slice(2))
  if (args.help) {
    console.log('usage: node src/index.mjs [--config config.json]')
    return
  }

  const config = loadConfig(args.config)
  const log = createLogger({ level: config.log.level, path: config.log.path })
  log.info('qq-bridge starting', `config=${config.configPath}${config.configExists ? '' : ' (defaults)'}`)

  const statePath = config.dsh.statePath
  const state = loadState(statePath)

  try {
    acquireLock(`${statePath}.pid`)
  } catch (error) {
    log.error(error.message)
    log.error('stop the running bridge first (or delete the pid file if it is stale)')
    process.exitCode = 1
    return
  }

  const runtime = new DshRuntime({
    command: config.dsh.command,
    profile: config.dsh.profile,
    cwd: config.dsh.cwd,
    provider: config.dsh.provider,
    model: config.dsh.model,
    reasoningEffort: config.dsh.reasoningEffort,
    bootTimeoutMs: config.dsh.bootTimeoutMs,
    turnTimeoutMs: config.dsh.turnTimeoutMs,
    turnRetries: config.dsh.turnRetries,
    env: config.dsh.env,
    log,
  })

  const onebot = new OneBotClient({
    wsUrl: config.onebot.wsUrl,
    accessToken: config.onebot.accessToken,
    authMode: config.onebot.authMode,
    reconnectMinMs: config.onebot.reconnectMinMs,
    reconnectMaxMs: config.onebot.reconnectMaxMs,
    connectTimeoutMs: config.onebot.connectTimeoutMs,
    actionTimeoutMs: config.onebot.actionTimeoutMs,
    log,
  })

  const deduper = new Deduper()
  const queues = new Map()

  function queueOf(key) {
    let queue = queues.get(key)
    if (!queue) {
      queue = { pending: 0, lastAt: 0 }
      queues.set(key, queue)
    }
    return queue
  }

  async function reply(message, text) {
    const chunks = chunkText(text, config.reply.chunkChars)
    for (const chunk of chunks) {
      const payload =
        message.kind === 'group'
          ? { group_id: message.groupId, message: [{ type: 'text', data: { text: chunk } }] }
          : { user_id: message.userId, message: [{ type: 'text', data: { text: chunk } }] }
      const action = message.kind === 'group' ? 'send_group_msg' : 'send_private_msg'
      await onebot.call(action, payload)
    }
  }

  async function safeReply(message, text) {
    try {
      await reply(message, text)
    } catch (error) {
      log.warn('reply failed:', error.message)
    }
  }

  function sessionFor(key, message) {
    let sessionId = state.sessions[key]
    if (!sessionId) {
      sessionId = newSessionId(message)
      state.sessions[key] = sessionId
      saveState(statePath, state)
      log.info('new session', `${key} -> ${sessionId}`)
    }
    return sessionId
  }

  /**
   * A session left behind by a runtime that died mid-turn keeps a stale write
   * handle: it can be neither resumed nor re-created. Move the conversation to a
   * fresh id (losing that context) instead of failing the user's message.
   */
  function rotateSession(key, message, reason) {
    const sessionId = newSessionId(message)
    state.sessions[key] = sessionId
    saveState(statePath, state)
    log.warn('session unusable, rotated', `${key} -> ${sessionId} (${reason})`)
    return sessionId
  }

  async function runTurn(key, message, text) {
    const prompt = config.dsh.hint ? `${text}\n\n${config.dsh.hint}` : text
    const sessionId = sessionFor(key, message)
    log.info('turn', `${key} chars=${text.length} session=${sessionId}`)
    try {
      return await runtime.runTurn(sessionId, prompt)
    } catch (error) {
      if (!isSessionUnusable(error)) throw error
      const rotated = rotateSession(key, message, error.message)
      await safeReply(message, '（上一个会话被上次异常退出锁住了，已换新会话重新来，之前的上下文不在了）')
      log.info('turn', `${key} chars=${text.length} session=${rotated} retry`)
      return runtime.runTurn(rotated, prompt)
    }
  }

  async function handleCommand(message, prompt) {
    if (commandOf(prompt, RESET_COMMANDS)) {
      const key = conversationKey(message)
      state.sessions[key] = newSessionId(message)
      saveState(statePath, state)
      await safeReply(message, '好，之前的上下文清掉了，重新开始。')
      return true
    }
    if (commandOf(prompt, HELP_COMMANDS)) {
      await safeReply(message, HELP_TEXT)
      return true
    }
    if (commandOf(prompt, STATUS_COMMANDS)) {
      const queue = queues.get(conversationKey(message))
      const lines = [
        `模型：${config.dsh.provider}/${config.dsh.model}`,
        `会话：${state.sessions[conversationKey(message)] ?? '(未创建)'}`,
        `队列：${queue?.pending ?? 0}`,
        `OneBot：${onebot.socket ? '已连接' : '未连接'}（本机账号 ${onebot.selfId || '未知'}）`,
      ]
      await safeReply(message, lines.join('\n'))
      return true
    }
    if (commandOf(prompt, ID_COMMANDS)) {
      await safeReply(message, `会话：${state.sessions[conversationKey(message)] ?? '(未创建)'}`)
      return true
    }
    return false
  }

  async function onMessage(event) {
    const message = normalizeEvent(event, onebot.selfId)
    if (!message) return
    if (deduper.has(message.messageId)) return

    const verdict = applyPolicy(message, config.policy)
    if (!verdict.accepted) {
      log.debug('ignored:', verdict.reason, message.messageId)
      return
    }

    let prompt = verdict.prompt
    if (!prompt) return

    if (await handleCommand(message, prompt)) return

    if (prompt.length > config.policy.maxPromptChars) {
      prompt = prompt.slice(0, config.policy.maxPromptChars)
      await safeReply(message, `消息太长，已截到 ${config.policy.maxPromptChars} 字。`)
    }

    const key = conversationKey(message)
    const queue = queueOf(key)
    const now = Date.now()
    if (now - queue.lastAt < config.policy.minIntervalMs) {
      log.debug('rate limited:', key)
      return
    }
    if (queue.pending >= config.policy.queueLimit) {
      await safeReply(message, '上一条还在处理，稍等一下再发。')
      return
    }
    queue.lastAt = now
    queue.pending += 1

    try {
      const { text } = await runTurn(key, message, prompt)
      await safeReply(message, text || '（这一轮没有产生文字回复）')
    } catch (error) {
      await safeReply(message, friendlyError(error, log))
    } finally {
      queue.pending -= 1
    }
  }

  onebot.on('event', (event) => {
    onMessage(event).catch((error) => log.error('handler crashed:', error.message, error.stack))
  })

  onebot.on('ready', () => {
    onebot
      .whoAmI()
      .then((me) => log.info('qq account', `${me.nickname || '?'} (${me.userId || '?'})`))
      .catch((error) => log.warn('get_login_info failed:', error.message))
  })

  // Warm the runtime up front so a broken model route or CLI path fails at
  // startup instead of on the first message.
  try {
    await runtime.ensureStarted()
  } catch (error) {
    log.error('startup failed:', error.message)
    log.error('fix the model/provider or dsh command in config.json, then start again')
    process.exitCode = 1
    return
  }

  onebot.start()
  log.info('bridge ready', `ws=${config.onebot.wsUrl} model=${config.dsh.provider}/${config.dsh.model}`)

  let shuttingDown = false
  const shutdown = async (signal) => {
    if (shuttingDown) return
    shuttingDown = true
    log.info('shutting down', signal)
    onebot.stop()
    try {
      await runtime.stop()
    } catch (error) {
      log.warn('shutdown warning:', error.message)
    }
    setTimeout(() => process.exit(0), 100).unref?.()
  }
  process.on('SIGINT', () => shutdown('SIGINT'))
  process.on('SIGTERM', () => shutdown('SIGTERM'))
  process.on('unhandledRejection', (reason) => log.error('unhandled rejection:', String(reason)))
}

main().catch((error) => {
  console.error('fatal:', error)
  process.exit(1)
})
