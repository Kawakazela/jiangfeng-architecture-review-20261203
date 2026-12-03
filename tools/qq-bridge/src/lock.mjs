// Single-instance guard.
//
// Two bridges connected to the same OneBot endpoint both answer every message,
// which showed up as double replies, so start-up refuses when another live
// bridge already holds the pid file. The file is removed on a clean exit; a
// file left behind by a crashed process is detected by the liveness check.

import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { dirname } from 'node:path'

function alive(pid) {
  try {
    process.kill(pid, 0)
    return true
  } catch (error) {
    // EPERM means the process exists but belongs to someone else.
    return error.code === 'EPERM'
  }
}

function readPid(path) {
  try {
    const parsed = JSON.parse(readFileSync(path, 'utf8'))
    const pid = Number(parsed?.pid)
    return Number.isInteger(pid) && pid > 0 ? pid : null
  } catch {
    return null
  }
}

/**
 * Claim the pid file or throw when another live bridge owns it.
 * Returns a release function; also released on process exit.
 */
export function acquireLock(path) {
  const pid = readPid(path)
  if (pid && pid !== process.pid && alive(pid)) {
    throw new Error(`another bridge is already running (pid ${pid}, lock ${path})`)
  }
  mkdirSync(dirname(path), { recursive: true })
  writeFileSync(path, JSON.stringify({ pid: process.pid, startedAt: new Date().toISOString() }, null, 2))

  const release = () => {
    if (readPid(path) === process.pid) {
      try {
        rmSync(path, { force: true })
      } catch {
        // Best effort: a stale file only costs one confusing start-up log line.
      }
    }
  }
  process.once('exit', release)
  return release
}
