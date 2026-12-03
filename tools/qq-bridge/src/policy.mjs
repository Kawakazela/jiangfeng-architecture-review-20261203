// Pure routing/policy helpers for the QQ bridge.
//
// Everything here is side-effect free so the behaviour can be unit tested
// without a QQ account or a running agent runtime.

import { randomBytes } from 'node:crypto'

export const RESET_COMMANDS = ['/new', '/reset', '/清空']
export const HELP_COMMANDS = ['/help', '/帮助']
export const STATUS_COMMANDS = ['/status', '/状态']
export const ID_COMMANDS = ['/id', '/whoami']

/** Text of one OneBot message segment, or '' for non-text segments. */
function segmentText(segment) {
  if (!segment || typeof segment !== 'object') return ''
  if (segment.type === 'text') return String(segment.data?.text ?? '')
  if (segment.type === 'face') return ''
  return ''
}

/**
 * Flatten an OneBot `message` field (array of segments or raw string) into text
 * plus the list of @-mentions it carries.
 * @returns {{ text: string, mentions: string[], hasAtAll: boolean }}
 */
export function readMessage(message) {
  if (typeof message === 'string') {
    return { text: message, mentions: [], hasAtAll: false }
  }
  if (!Array.isArray(message)) return { text: '', mentions: [], hasAtAll: false }
  const mentions = []
  let hasAtAll = false
  let text = ''
  for (const segment of message) {
    if (segment?.type === 'at') {
      const qq = String(segment.data?.qq ?? '')
      if (qq === 'all') hasAtAll = true
      else if (qq) mentions.push(qq)
      continue
    }
    text += segmentText(segment)
  }
  return { text, mentions, hasAtAll }
}

/**
 * Normalize a OneBot message event into the fields the bridge cares about.
 * @returns {null | {
 *   kind: 'private' | 'group', messageId: string, selfId: string,
 *   userId: string, groupId: string, text: string, mentionsBot: boolean
 * }}
 */
export function normalizeEvent(event, selfId) {
  if (!event || event.post_type !== 'message') return null
  const self = String(event.self_id ?? selfId ?? '')
  if (event.user_id !== undefined && String(event.user_id) === self) return null
  const { text, mentions } = readMessage(event.message ?? event.raw_message ?? '')
  const base = {
    messageId: String(event.message_id ?? ''),
    selfId: self,
    userId: String(event.user_id ?? ''),
    text,
  }
  if (event.message_type === 'private') {
    return { ...base, kind: 'private', groupId: '', mentionsBot: false }
  }
  if (event.message_type === 'group') {
    return {
      ...base,
      kind: 'group',
      groupId: String(event.group_id ?? ''),
      mentionsBot: self !== '' && mentions.includes(self),
    }
  }
  return null
}

/** Stable conversation identity: one agent session per peer or group. */
export function conversationKey(message) {
  return message.kind === 'group' ? `g${message.groupId}` : `p${message.userId}`
}

export function sanitizeId(value) {
  return String(value).replace(/[^a-z0-9]+/gi, '-').replace(/^-+|-+$/g, '').toLowerCase()
}

/** Session ids are deterministic per conversation unless /new rotates them. */
export function newSessionId(message) {
  const prefix = message.kind === 'group' ? 'g' : 'p'
  return `qq-${prefix}-${sanitizeId(message.kind === 'group' ? message.groupId : message.userId)}-${randomBytes(4).toString('hex')}`
}

/**
 * Decide whether a message may start an agent turn, and strip the trigger.
 * @returns {{ accepted: boolean, reason?: string, prompt: string }}
 */
export function applyPolicy(message, policy) {
  if (!policy.ownerId || message.userId !== policy.ownerId) {
    return { accepted: false, reason: 'not-owner', prompt: '' }
  }
  if (message.kind === 'private') {
    const allow = policy.privateAllow ?? ['*']
    if (!allow.includes('*') && !allow.includes(message.userId)) {
      return { accepted: false, reason: 'private-not-allowed', prompt: '' }
    }
    return { accepted: true, prompt: message.text.trim() }
  }

  if ((policy.groupDeny ?? []).includes(message.groupId)) {
    return { accepted: false, reason: 'group-denied', prompt: '' }
  }
  if (!policy.groupRequireMention) {
    return { accepted: true, prompt: message.text.trim() }
  }
  const prefix = String(policy.groupPrefix ?? '/ai ')
  let prompt = message.text
  let triggered = message.mentionsBot
  if (prefix && prompt.trim().toLowerCase().startsWith(prefix.toLowerCase())) {
    triggered = true
    prompt = prompt.trim().slice(prefix.length)
  }
  if (!triggered) return { accepted: false, reason: 'not-mentioned', prompt: '' }
  return { accepted: true, prompt: prompt.trim() }
}

/** Match command tokens (exact, or followed by whitespace). */
export function commandOf(text, commands) {
  const trimmed = String(text ?? '').trim()
  if (!trimmed) return null
  for (const command of commands) {
    if (trimmed === command) return command
    if (trimmed.toLowerCase().startsWith(command.toLowerCase() + ' ')) return command
  }
  return null
}

/**
 * Split a long reply into QQ-sized chunks, preferring paragraph boundaries.
 * @returns {string[]}
 */
export function chunkText(text, size = 3000) {
  const value = String(text ?? '').replace(/\r\n/g, '\n').trim()
  if (!value) return []
  const limit = Math.max(50, Number(size) || 3000)
  const chunks = []
  let rest = value
  while (rest.length > limit) {
    let cut = rest.lastIndexOf('\n\n', limit)
    if (cut < limit * 0.5) cut = rest.lastIndexOf('\n', limit)
    if (cut < limit * 0.5) cut = rest.lastIndexOf(' ', limit)
    if (cut < limit * 0.5) cut = limit
    chunks.push(rest.slice(0, cut).trim())
    rest = rest.slice(cut).trim()
  }
  if (rest) chunks.push(rest)
  return chunks.filter(Boolean)
}

/** Bounded duplicate-event filter keyed by message id. */
export class Deduper {
  constructor(limit = 512) {
    this.limit = limit
    this.seen = new Set()
    this.order = []
  }

  /** @returns {boolean} true when the id was already seen. */
  has(id) {
    if (!id) return false
    if (this.seen.has(id)) return true
    this.seen.add(id)
    this.order.push(id)
    if (this.order.length > this.limit) {
      const evicted = this.order.shift()
      this.seen.delete(evicted)
    }
    return false
  }
}
