// OneBot v11 WebSocket client (forward connection to SnowLuma's ws server).
//
// Responsibilities: keep the socket up, dispatch post_type events, correlate
// action responses through `echo`, and expose `call(action, params)`.
//
// Uses the WebSocket implementation bundled with Node (globalThis.WebSocket),
// so the bridge has no runtime dependencies.

import { EventEmitter } from 'node:events'
import { randomUUID } from 'node:crypto'

const CLOSED = 3

export class OneBotClient extends EventEmitter {
  /**
   * @param {{
   *   wsUrl: string, accessToken?: string, authMode?: 'auto'|'query'|'header',
   *   reconnectMinMs?: number, reconnectMaxMs?: number, actionTimeoutMs?: number,
   *   log: {debug: Function, info: Function, warn: Function, error: Function},
   * }} options
   */
  constructor(options) {
    super()
    this.url = options.wsUrl
    this.accessToken = options.accessToken ?? ''
    this.authMode = options.authMode ?? 'auto'
    this.reconnectMinMs = options.reconnectMinMs ?? 1000
    this.reconnectMaxMs = options.reconnectMaxMs ?? 30000
    this.connectTimeoutMs = options.connectTimeoutMs ?? 8000
    this.actionTimeoutMs = options.actionTimeoutMs ?? 15000
    this.log = options.log

    this.socket = null
    this.pending = new Map()
    this.stopped = false
    this.attempt = 0
    this.reconnectTimer = null
    this.selfId = ''
  }

  /** Target URL including the ?access_token= query when the mode allows it. */
  targetUrl() {
    const url = new URL(this.url)
    if (this.accessToken && this.authMode !== 'header') {
      url.searchParams.set('access_token', this.accessToken)
    }
    return url.toString()
  }

  start() {
    this.stopped = false
    this.connect()
  }

  connect() {
    if (this.stopped) return
    const target = this.targetUrl()
    let socket = null
    // undici's WebSocket accepts an options object with headers in current
    // Node releases; older behaviour ignores it, so the query token is kept as
    // a fallback and the whole attempt is guarded.
    if (this.accessToken && this.authMode !== 'query') {
      try {
        socket = new WebSocket(target, { headers: { Authorization: `Bearer ${this.accessToken}` } })
      } catch {
        socket = null
      }
    }
    if (!socket) socket = new WebSocket(target)

    this.socket = socket
    // A half-open connect (TCP accepted, upgrade never answered) would otherwise
    // hang until the OS gives up; abandon it and let the backoff retry.
    const connectTimer = setTimeout(() => {
      if (socket.readyState === 0) {
        this.log.warn('onebot: connect timed out', `${this.connectTimeoutMs}ms, retrying`)
        try {
          socket.close()
        } catch {
          // ignore
        }
      }
    }, this.connectTimeoutMs)
    connectTimer.unref?.()
    const clearConnectTimer = () => clearTimeout(connectTimer)
    socket.addEventListener('open', () => {
      clearConnectTimer()
      this.attempt = 0
      this.log.info('onebot: connected', target.replace(/access_token=[^&]+/, 'access_token=***'))
      this.emit('ready')
    })
    socket.addEventListener('message', (event) => this.onFrame(event.data))
    socket.addEventListener('error', (event) => {
      // An unauthorized upgrade surfaces here with an empty message, and Node's
      // ws only says "socket error"; add the actionable hint in both cases.
      const raw = event?.message || event?.error?.message || ''
      const hint = 'check token/port, or the QQ account is offline'
      this.log.warn('onebot: socket error', !raw || /^socket error$/i.test(raw) ? hint : raw)
    })
    socket.addEventListener('close', (event) => {
      clearConnectTimer()
      this.socket = null
      this.failPending(new Error(`socket closed (${event?.code ?? '?'})`))
      if (this.stopped) return
      this.log.warn('onebot: disconnected', `code=${event?.code ?? '?'}`)
      this.scheduleReconnect()
    })
  }

  scheduleReconnect() {
    if (this.stopped) return
    const delay = Math.min(this.reconnectMaxMs, this.reconnectMinMs * 2 ** this.attempt)
    this.attempt += 1
    this.log.info('onebot: reconnecting in', `${Math.round(delay)}ms`)
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null
      this.connect()
    }, delay)
    this.reconnectTimer.unref?.()
  }

  onFrame(data) {
    let text = data
    if (typeof text !== 'string') {
      if (Buffer.isBuffer(text)) text = text.toString('utf8')
      else if (text instanceof ArrayBuffer) text = Buffer.from(text).toString('utf8')
      else return
    }
    let payload
    try {
      payload = JSON.parse(text)
    } catch {
      this.log.debug('onebot: non-JSON frame ignored')
      return
    }

    if (payload.echo !== undefined && payload.post_type === undefined) {
      const entry = this.pending.get(payload.echo)
      if (!entry) return
      this.pending.delete(payload.echo)
      clearTimeout(entry.timer)
      if (payload.status === 'failed' || (payload.retcode !== 0 && payload.retcode !== undefined)) {
        entry.reject(
          new Error(
            `onebot action ${entry.action} failed: ${payload.status ?? '?'} retcode=${payload.retcode ?? '?'} ${payload.wording ?? payload.msg ?? ''}`.trim(),
          ),
        )
      } else {
        entry.resolve(payload.data ?? {})
      }
      return
    }

    if (payload.post_type === 'meta_event') {
      if (payload.meta_event_type === 'lifecycle' && payload.self_id) {
        this.selfId = String(payload.self_id)
      }
      return
    }

    if (payload.self_id) this.selfId = String(payload.self_id)
    this.emit('event', payload)
  }

  /**
   * Call a OneBot action and resolve with its `data` member.
   * @param {string} action
   * @param {Record<string, unknown>} params
   * @param {number} [timeoutMs]
   */
  call(action, params = {}, timeoutMs) {
    const socket = this.socket
    if (!socket || socket.readyState !== 1) {
      return Promise.reject(new Error(`onebot: not connected, cannot call ${action}`))
    }
    const echo = randomUUID()
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(echo)
        reject(new Error(`onebot action ${action} timed out after ${timeoutMs ?? this.actionTimeoutMs}ms`))
      }, timeoutMs ?? this.actionTimeoutMs)
      timer.unref?.()
      this.pending.set(echo, { resolve, reject, timer, action })
      try {
        socket.send(JSON.stringify({ action, params, echo }))
      } catch (error) {
        clearTimeout(timer)
        this.pending.delete(echo)
        reject(error)
      }
    })
  }

  failPending(error) {
    for (const [echo, entry] of this.pending) {
      clearTimeout(entry.timer)
      entry.reject(error)
      this.pending.delete(echo)
    }
  }

  /** Best-effort liveness probe used after connecting. */
  async whoAmI() {
    const data = await this.call('get_login_info', {})
    if (data?.user_id) this.selfId = String(data.user_id)
    return { userId: String(data?.user_id ?? ''), nickname: String(data?.nickname ?? '') }
  }

  stop() {
    this.stopped = true
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer)
      this.reconnectTimer = null
    }
    this.failPending(new Error('onebot: client stopped'))
    const socket = this.socket
    this.socket = null
    if (socket && socket.readyState !== CLOSED) {
      try {
        socket.close(1000, 'bridge shutdown')
      } catch {
        // ignore
      }
    }
  }
}
