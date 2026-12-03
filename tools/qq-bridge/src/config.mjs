// Configuration loading for qq-bridge.
//
// A config file is optional: missing owner identity disables message dispatch. The file is a
// JSON object whose top-level keys mirror the defaults below; unknown keys are
// kept (forward compatibility) but only known ones are applied.

import { existsSync, readFileSync, mkdirSync } from 'node:fs'
import { homedir } from 'node:os'
import { dirname, join, resolve } from 'node:path'

export const DEFAULTS = {
  onebot: {
    // WebSocket endpoint of SnowLuma's OneBot v11 server ("wsServers" entry).
    wsUrl: 'ws://127.0.0.1:3001',
    accessToken: '',
    // How the token travels. "auto" tries the Authorization header and also
    // keeps ?access_token= in the URL; "query" / "header" force one.
    authMode: 'auto',
    reconnectMinMs: 1000,
    // Cap the backoff low: a QQ/SnowLuma restart should reconnect in seconds,
    // not after the 16-30s the exponential curve reaches.
    reconnectMaxMs: 8000,
    // Give up on a stalled connect attempt instead of hanging a turn forever.
    connectTimeoutMs: 8000,
    actionTimeoutMs: 15000,
  },
  dsh: {
    // Empty means: QQ_BRIDGE_DSH_CMD, then the desktop install path, then "dsh".
    command: '',
    profile: 'sdk',
    // Working directory handed to every agent session. Created when missing.
    cwd: join(homedir(), '.dsh', 'qq-bridge', 'agent'),
    provider: 'deepseek-account',
    model: 'deepseek-flash',
    reasoningEffort: 'low',
    bootTimeoutMs: 90000,
    turnTimeoutMs: 240000,
    // Automatic retries when the upstream transport drops mid-turn.
    turnRetries: 2,
    // Extra environment handed to the runtime child. The API-key route reads
    // DEEPSEEK_API_KEY from here; values override the ambient environment so a
    // restart behaves the same regardless of how the bridge was launched.
    env: {},
    // Appended to each accepted agent prompt.
    hint: [
      '（这条消息来自 QQ 聊天。请像在 QQ 里聊天一样简短、口语化地回复；',
      '避免表格和大段 Markdown，代码只在必要时用短小的代码块。）',
    ].join(''),
    statePath: join(homedir(), '.dsh', 'qq-bridge', 'state.json'),
  },
  policy: {
    // Only this OneBot sender may invoke commands or the runtime, in any chat.
    // Empty disables dispatch; wildcards are not supported.
    ownerId: '',
    // "*" allows every private chat; otherwise list QQ numbers as strings.
    privateAllow: ['*'],
    // QQ group numbers this bot ignores entirely.
    groupDeny: [],
    // In groups: require an @-mention (or the prefix below) to answer.
    groupRequireMention: true,
    groupPrefix: '/ai ',
    maxPromptChars: 4000,
    // Minimum gap between two accepted prompts from the same conversation.
    minIntervalMs: 500,
    // Pending prompts per conversation before new ones are rejected.
    queueLimit: 2,
  },
  reply: {
    // QQ rejects very long messages; long answers are split at this size.
    chunkChars: 3000,
  },
  log: {
    level: 'info',
    path: join(homedir(), '.dsh', 'qq-bridge', 'bridge.log'),
  },
}

function isObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function merge(base, override) {
  if (!isObject(override)) return base
  const out = { ...base }
  for (const [key, value] of Object.entries(override)) {
    if (value === undefined) continue
    if (isObject(base[key]) && isObject(value)) out[key] = merge(base[key], value)
    else out[key] = value
  }
  return out
}

export function loadConfig(configPath) {
  const path = resolve(configPath ?? 'config.json')
  // Windows editors (Notepad, PowerShell 5.1 `Set-Content`) prepend a UTF-8 BOM;
  // JSON.parse rejects it, so strip it before parsing.
  const raw = existsSync(path) ? JSON.parse(readFileSync(path, 'utf8').replace(/^\uFEFF/, '')) : {}
  const config = merge(DEFAULTS, raw)
  config.configPath = path
  config.configExists = existsSync(path)

  // Resolve the agent working directory now so startup fails early when it is
  // impossible to create.
  config.dsh.cwd = resolve(config.dsh.cwd)
  mkdirSync(config.dsh.cwd, { recursive: true })
  mkdirSync(dirname(config.dsh.statePath), { recursive: true })
  mkdirSync(dirname(config.log.path), { recursive: true })

  config.policy.ownerId = String(config.policy.ownerId ?? '')
  if (config.policy.ownerId !== '' && !/^[1-9][0-9]*$/.test(config.policy.ownerId)) {
    throw new Error('policy.ownerId must be a QQ number or empty to disable dispatch')
  }
  if (!Array.isArray(config.policy.privateAllow)) {
    throw new Error('policy.privateAllow must be an array')
  }
  config.policy.privateAllow = config.policy.privateAllow.map(String)
  config.policy.groupDeny = (config.policy.groupDeny ?? []).map(String)

  return config
}
