// Client for the DeepSeek Harness SDK runtime (`dsh --profile sdk`).
//
// The runtime speaks newline-framed JSON-RPC 2.0 over stdio. One long-lived
// child process serves every conversation; each QQ conversation maps to one
// persistent session id so context survives both turns and restarts.

import { spawn } from 'node:child_process'
import { existsSync } from 'node:fs'
import { EventEmitter } from 'node:events'
import { delimiter, join } from 'node:path'

export class DshUnavailableError extends Error {}
export class TurnTimeoutError extends Error {}

/** The runtime refuses this session because another writer still owns it. */
export class SessionUnusableError extends Error {
  constructor(sessionId, detail) {
    super(`session ${sessionId} cannot be opened: ${detail}`)
    this.name = 'SessionUnusableError'
    this.sessionId = sessionId
  }
}

/**
 * True when the session id itself is the problem (a stale write handle left by
 * a runtime that was killed mid-session, or a duplicate). The caller must drop
 * the id and continue on a fresh session; retrying the same id can never work.
 */
export function isSessionUnusable(error) {
  if (error instanceof SessionUnusableError) return true
  const text = String(error?.message ?? error ?? '')
  return /already owned by an active write handle|already exists/i.test(text)
}

/**
 * True for failures that are worth one more attempt: the model transport
 * dropped (the upstream API connection died mid-request) or the runtime
 * process itself went away. Credential, model-name and timeout failures are
 * not transient — retrying them just doubles the wait.
 */
export function isTransientError(error) {
  if (error instanceof SessionUnusableError || error instanceof TurnTimeoutError) return false
  if (error instanceof DshUnavailableError) return true
  const text = String(error?.message ?? error ?? '')
  if (/MISSING_CREDENTIAL|SIGN_IN_REQUIRED|invalid api key|unauthorized|forbidden|no adapter for model/i.test(text)) {
    return false
  }
  return /\bTRANSPORT\b|transport failed|ECONNRESET|ECONNREFUSED|ECONNABORTED|EPIPE|ETIMEDOUT|socket hang up|fetch failed|other side closed|upstream|network error/i.test(
    text,
  )
}

function sleep(ms) {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms)
    timer.unref?.()
  })
}

const DESKTOP_DSH = join(
  process.env.LOCALAPPDATA ?? '',
  'Programs',
  'DeepSeek Harness',
  'resources',
  'runtime',
  'cli',
  'bin',
  'dsh.cmd',
)

export function resolveDshCommand(configured) {
  if (configured) return configured
  if (process.env.QQ_BRIDGE_DSH_CMD) return process.env.QQ_BRIDGE_DSH_CMD
  if (existsSync(DESKTOP_DSH)) return DESKTOP_DSH
  const pathDirs = (process.env.PATH ?? '').split(delimiter)
  for (const dir of pathDirs) {
    for (const name of ['dsh.cmd', 'dsh']) {
      const candidate = join(dir, name)
      if (existsSync(candidate)) return candidate
    }
  }
  return 'dsh'
}

/** Extract the final assistant text of a turn from its assistant/message events. */
export function assistantTextOf(content) {
  if (!Array.isArray(content)) return ''
  return content
    .filter((block) => block?.type === 'text' && typeof block.text === 'string')
    .map((block) => block.text)
    .join('\n')
    .trim()
}

export class DshRuntime extends EventEmitter {
  /**
   * @param {{
   *   command?: string, profile?: string, cwd: string,
   *   provider: string, model: string, reasoningEffort?: string,
   *   bootTimeoutMs?: number, turnTimeoutMs?: number,
   *   log: {debug: Function, info: Function, warn: Function, error: Function},
   * }} options
   */
  constructor(options) {
    super()
    this.command = resolveDshCommand(options.command)
    this.profile = options.profile ?? 'sdk'
    this.cwd = options.cwd
    this.provider = options.provider
    this.model = options.model
    this.reasoningEffort = options.reasoningEffort
    this.bootTimeoutMs = options.bootTimeoutMs ?? 90000
    this.turnTimeoutMs = options.turnTimeoutMs ?? 240000
    // Extra attempts for transient upstream/transport failures (network blips),
    // so one dropped HTTPS connection does not surface as a broken reply.
    this.turnRetries = options.turnRetries ?? 2
    this.log = options.log
    // Extra environment for the runtime child (e.g. DEEPSEEK_API_KEY). Explicit
    // config beats ambient environment so restarts are deterministic.
    this.env = options.env ?? {}

    this.proc = null
    this.buffer = ''
    this.nextId = 1
    this.pending = new Map()
    this.sessions = new Map()
    this.chains = new Map()
    this.starting = null
    this.stderrTail = ''
    this.stopping = false
  }

  /** Start (or restart) the runtime and complete the initialize handshake. */
  async ensureStarted() {
    if (this.proc && !this.proc.killed) return
    if (this.starting) return this.starting
    this.starting = this.#start().finally(() => {
      this.starting = null
    })
    return this.starting
  }

  async #start() {
    if (this.stopping) throw new DshUnavailableError('runtime is shutting down')
    this.log.info('dsh: starting', `${this.command} --profile ${this.profile}`)
    const child = spawnRuntime(this.command, this.profile, this.env)
    this.proc = child
    this.buffer = ''
    this.stderrTail = ''
    const proc = child

    proc.stdout.setEncoding('utf8')
    proc.stdout.on('data', (chunk) => this.#onStdout(chunk))
    proc.stderr.setEncoding('utf8')
    proc.stderr.on('data', (chunk) => {
      this.stderrTail = (this.stderrTail + chunk).slice(-4000)
      for (const line of chunk.split(/\r?\n/)) if (line.trim()) this.log.debug('dsh stderr:', line.trim())
    })
    proc.on('error', (error) => {
      this.log.error('dsh: spawn failed', error.message)
      this.#onExit(new DshUnavailableError(`cannot start dsh runtime: ${error.message}`), proc)
    })
    proc.on('exit', (code, signal) => {
      const detail = this.stderrTail.trim().split(/\r?\n/).slice(-4).join(' | ')
      this.#onExit(
        new DshUnavailableError(
          `dsh runtime exited (code=${code ?? '?'} signal=${signal ?? '?'})${detail ? `: ${detail}` : ''}`,
        ),
        proc,
      )
    })

    // A failed normalize (bad model/provider) rejects here with the runtime's
    // own message, which is far more useful than a later prompt failure.
    const params = {
      cwd: this.cwd,
      provider: this.provider,
      model: this.model,
    }
    if (this.reasoningEffort) params.reasoningEffort = this.reasoningEffort
    try {
      await this.request('initialize', params, this.bootTimeoutMs)
    } catch (error) {
      this.stop()
      throw new DshUnavailableError(`dsh initialize failed: ${error.message}`)
    }
    this.log.info('dsh: ready', `${this.provider}/${this.model}`)
  }

  #onStdout(chunk) {
    this.buffer += chunk
    if (this.buffer.length > 16 * 1024 * 1024) {
      this.log.error('dsh: protocol buffer overflow, dropping frame')
      this.buffer = ''
      return
    }
    let index
    while ((index = this.buffer.indexOf('\n')) >= 0) {
      const line = this.buffer.slice(0, index).trim()
      this.buffer = this.buffer.slice(index + 1)
      if (!line) continue
      let message
      try {
        message = JSON.parse(line)
      } catch {
        this.log.debug('dsh: non-JSON line ignored')
        continue
      }
      this.#onMessage(message)
    }
  }

  #onMessage(message) {
    if (message.id !== undefined && message.method === undefined) {
      const entry = this.pending.get(message.id)
      if (!entry) return
      this.pending.delete(message.id)
      clearTimeout(entry.timer)
      if (message.error) {
        const data = message.error.data ? ` ${JSON.stringify(message.error.data)}` : ''
        entry.reject(new Error(`${message.error.message}${data}`))
      } else {
        entry.resolve(message.result ?? {})
      }
      return
    }

    if (message.method === 'session.event') {
      const sessionId = message.params?.sessionId
      const event = message.params?.event
      if (sessionId && event) this.#onSessionEvent(sessionId, event)
      return
    }

    this.emit('notification', message)
  }

  #onSessionEvent(sessionId, event) {
    const session = this.sessions.get(sessionId)
    if (!session) return
    this.emit('agent-event', { sessionId, event })

    if (event.type === 'turn/start') {
      session.currentTurn = event.data?.turn ?? session.currentTurn
      if (session.waiter && session.waiter.turn == null) session.waiter.turn = session.currentTurn
      return
    }

    if (event.type === 'assistant/message') {
      const waiter = session.waiter
      if (!waiter) return
      const text = assistantTextOf(event.data?.message?.content)
      if (text) waiter.lastText = text
      return
    }

    if (event.type === 'assistant/attempt') {
      const waiter = session.waiter
      if (!waiter) return
      for (const item of event.data?.stream ?? []) {
        const chunk = item?.chunk
        if (chunk?.type === 'finish' && chunk.reason?.kind === 'error') {
          waiter.failure = chunk.reason.failure ?? { message: 'model request failed' }
        }
      }
      return
    }

    if (event.type === 'turn/end') {
      const waiter = session.waiter
      if (!waiter) return
      const turn = event.data?.turn
      if (waiter.turn != null && turn != null && waiter.turn !== turn) return
      this.#settle(sessionId, waiter, { text: waiter.lastText ?? '', reason: event.data?.reason })
    }
  }

  #settle(sessionId, waiter, result) {
    const session = this.sessions.get(sessionId)
    if (session?.waiter === waiter) session.waiter = null
    clearTimeout(waiter.timer)
    waiter.resolve(result)
  }

  #onExit(error, proc) {
    // Ignore exits reported by a runtime instance that was already replaced.
    if (this.proc !== proc) return
    this.proc = null
    for (const [id, entry] of this.pending) {
      clearTimeout(entry.timer)
      entry.reject(error)
      this.pending.delete(id)
    }
    for (const [sessionId, session] of this.sessions) {
      if (session.waiter) this.#settle(sessionId, session.waiter, { text: '', error })
      session.opened = false
      session.currentTurn = null
    }
  }

  /** Send one JSON-RPC request. */
  request(method, params, timeoutMs = 30000) {
    const proc = this.proc
    if (!proc || proc.killed) {
      return Promise.reject(new DshUnavailableError('dsh runtime is not running'))
    }
    const id = this.nextId++
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id)
        reject(new Error(`dsh request ${method} timed out after ${timeoutMs}ms`))
      }, timeoutMs)
      timer.unref?.()
      this.pending.set(id, { resolve, reject, timer })
      try {
        proc.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n')
      } catch (error) {
        clearTimeout(timer)
        this.pending.delete(id)
        reject(error)
      }
    })
  }

  #session(sessionId) {
    let session = this.sessions.get(sessionId)
    if (!session) {
      session = { sessionId, opened: false, currentTurn: null, waiter: null }
      this.sessions.set(sessionId, session)
    }
    return session
  }

  /** Resume a persisted session, or note that the first prompt creates it. */
  async #open(sessionId) {
    const session = this.#session(sessionId)
    if (session.opened) return session
    try {
      await this.request('session/resume', { sessionId }, 30000)
      this.log.info('dsh: resumed session', sessionId)
    } catch (error) {
      // A session that exists but is still owned by a dead runtime can neither
      // be resumed nor re-created, so surface it instead of swallowing it.
      if (isSessionUnusable(error)) throw new SessionUnusableError(sessionId, error.message)
      this.log.info('dsh: new session', sessionId, `(${error.message})`)
    }
    session.opened = true
    return session
  }

  /**
   * Run one user turn and resolve with the assistant's final text.
   * Turns of the same session are serialized; different sessions run
   * concurrently on the same runtime.
   * @param {string} sessionId
   * @param {string} text
   * @returns {Promise<{ text: string }>}
   */
  runTurn(sessionId, text) {
    const previous = this.chains.get(sessionId) ?? Promise.resolve()
    const next = previous.then(
      () => this.#turn(sessionId, text),
      () => this.#turn(sessionId, text),
    )
    this.chains.set(
      sessionId,
      next.catch(() => {}),
    )
    return next
  }

  async #turn(sessionId, text) {
    let attempt = 0
    for (;;) {
      attempt += 1
      try {
        return await this.#attemptTurn(sessionId, text)
      } catch (error) {
        if (attempt >= this.turnRetries + 1 || !isTransientError(error)) throw error
        const delay = attempt === 1 ? 700 : 2000
        this.log.warn(
          'dsh: transient failure, retrying turn',
          `${sessionId} attempt=${attempt}/${this.turnRetries}`,
          error.message,
        )
        await sleep(delay)
      }
    }
  }

  async #attemptTurn(sessionId, text) {
    await this.ensureStarted()
    const session = await this.#open(sessionId)

    const waiter = {
      turn: null,
      lastText: '',
      failure: null,
      timer: null,
      resolve: null,
      reject: null,
    }
    const finished = new Promise((resolve, reject) => {
      waiter.resolve = resolve
      waiter.reject = reject
    })
    waiter.timer = setTimeout(() => {
      if (session.waiter !== waiter) return
      session.waiter = null
      waiter.reject(new TurnTimeoutError(`turn timed out after ${this.turnTimeoutMs}ms`))
    }, this.turnTimeoutMs)
    waiter.timer.unref?.()
    session.waiter = waiter

    try {
      await this.request('session/prompt', {
        sessionId,
        contentBlocks: [{ type: 'text', text }],
      })
    } catch (error) {
      clearTimeout(waiter.timer)
      if (session.waiter === waiter) session.waiter = null
      throw error
    }

    const result = await finished
    if (result.error) throw result.error
    if (waiter.failure) {
      const failure = waiter.failure
      const code = failure.code ? `${failure.code}: ` : ''
      throw new Error(`${code}${failure.message ?? 'model request failed'}`)
    }
    const reason = result.reason
    if (reason?.kind === 'error') {
      const code = reason.error?.code ? `${reason.error.code}: ` : ''
      throw new Error(`${code}${reason.error?.message ?? 'turn failed'}`)
    }
    return { text: result.text ?? '' }
  }

  async stop() {
    this.stopping = true
    const proc = this.proc
    if (!proc) return
    try {
      await this.request('shutdown', {}, 10000)
    } catch (error) {
      this.log.debug('dsh: shutdown request failed', error.message)
    }
    proc.stdin.end()
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        try {
          proc.kill()
        } catch {
          // ignore
        }
        resolve()
      }, 8000)
      proc.once('exit', () => {
        clearTimeout(timer)
        resolve()
      })
    })
  }
}

function spawnRuntime(command, profile, extraEnv = {}) {
  const args = ['--profile', profile]
  const isWindowsWrapper = process.platform === 'win32' && /\.(cmd|bat)$/i.test(command)
  const options = {
    stdio: ['pipe', 'pipe', 'pipe'],
    windowsHide: true,
    env: {
      ...process.env,
      ...extraEnv,
      DSH_MAX_TOKENS_AS_SUCCESS: extraEnv.DSH_MAX_TOKENS_AS_SUCCESS ?? process.env.DSH_MAX_TOKENS_AS_SUCCESS ?? 'true',
    },
  }
  if (isWindowsWrapper) {
    // cmd /d /s /c ""C:\path\with space\dsh.cmd" --profile sdk" is the only
    // quoting form cmd.exe accepts for a batch file outside the current dir.
    // windowsVerbatimArguments keeps Node from re-quoting the command line.
    return spawn('cmd.exe', ['/d', '/s', '/c', `""${command}" ${args.join(' ')}"`], {
      ...options,
      windowsVerbatimArguments: true,
    })
  }
  return spawn(command, args, options)
}
