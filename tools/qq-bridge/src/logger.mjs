// Minimal leveled logger: console plus an append-only file.
//
// Secrets never reach the log: callers pass message text only, and OneBot
// action payloads are summarized rather than dumped.

import { appendFileSync } from 'node:fs'

const LEVELS = { error: 0, warn: 1, info: 2, debug: 3 }

export function createLogger({ level = 'info', path = '' } = {}) {
  const threshold = LEVELS[level] ?? LEVELS.info

  function write(kind, args) {
    if ((LEVELS[kind] ?? 9) > threshold) return
    const time = new Date().toISOString()
    const line = `[${time}] ${kind.toUpperCase().padEnd(5)} ${args
      .map((arg) => (typeof arg === 'string' ? arg : safeJson(arg)))
      .join(' ')}`
    if (kind === 'error' || kind === 'warn') console.error(line)
    else console.log(line)
    if (path) {
      try {
        appendFileSync(path, line + '\n')
      } catch {
        // Logging must never take the bridge down.
      }
    }
  }

  return {
    error: (...args) => write('error', args),
    warn: (...args) => write('warn', args),
    info: (...args) => write('info', args),
    debug: (...args) => write('debug', args),
    child: () => createLogger({ level, path }),
  }
}

function safeJson(value) {
  try {
    return JSON.stringify(value)
  } catch {
    return String(value)
  }
}
