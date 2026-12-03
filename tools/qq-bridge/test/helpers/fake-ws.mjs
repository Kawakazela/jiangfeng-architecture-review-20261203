// Tiny RFC 6455 server used by the tests to stand in for SnowLuma's OneBot
// WebSocket endpoint. Only text frames, ping/pong and close are implemented.

import { createHash } from 'node:crypto'
import { createServer } from 'node:http'

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'

export function acceptKey(key) {
  return createHash('sha1').update(key + GUID).digest('base64')
}

export function encodeFrame(text) {
  const payload = Buffer.from(text, 'utf8')
  const length = payload.length
  let header
  if (length < 126) {
    header = Buffer.from([0x81, length])
  } else if (length < 65536) {
    header = Buffer.alloc(4)
    header[0] = 0x81
    header[1] = 126
    header.writeUInt16BE(length, 2)
  } else {
    header = Buffer.alloc(10)
    header[0] = 0x81
    header[1] = 127
    header.writeBigUInt64BE(BigInt(length), 2)
  }
  return Buffer.concat([header, payload])
}

/** Parse one client frame; returns { opcode, payload, consumed } or null. */
export function decodeFrame(buffer) {
  if (buffer.length < 2) return null
  const first = buffer[0]
  const second = buffer[1]
  const opcode = first & 0x0f
  const masked = (second & 0x80) !== 0
  let length = second & 0x7f
  let offset = 2
  if (length === 126) {
    if (buffer.length < 4) return null
    length = buffer.readUInt16BE(2)
    offset = 4
  } else if (length === 127) {
    if (buffer.length < 10) return null
    length = Number(buffer.readBigUInt64BE(2))
    offset = 10
  }
  const maskBytes = masked ? 4 : 0
  if (buffer.length < offset + maskBytes + length) return null
  let payload
  if (masked) {
    const mask = buffer.subarray(offset, offset + 4)
    payload = Buffer.from(buffer.subarray(offset + 4, offset + 4 + length))
    for (let i = 0; i < payload.length; i += 1) payload[i] ^= mask[i % 4]
  } else {
    payload = buffer.subarray(offset, offset + length)
  }
  return { opcode, payload, consumed: offset + maskBytes + length, masked }
}

/**
 * @param {(frame: {text: string, headers: Record<string,string>, query: string}) => void} onText
 */
export function startFakeOneBot(onText) {
  const sockets = new Set()
  const state = { headers: {}, query: '', received: [], server: null, port: 0 }

  const server = createServer((_req, res) => {
    res.writeHead(404).end()
  })
  server.on('upgrade', (req, socket) => {
    const key = req.headers['sec-websocket-key']
    if (!key) {
      socket.destroy()
      return
    }
    const url = new URL(req.url, 'http://127.0.0.1')
    state.headers = req.headers
    state.query = url.search
    socket.write(
      [
        'HTTP/1.1 101 Switching Protocols',
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Accept: ${acceptKey(key)}`,
        '',
        '',
      ].join('\r\n'),
    )
    sockets.add(socket)
    let pending = Buffer.alloc(0)
    socket.on('data', (chunk) => {
      pending = Buffer.concat([pending, chunk])
      let frame
      while ((frame = decodeFrame(pending))) {
        pending = pending.subarray(frame.consumed)
        if (frame.opcode === 0x8) {
          socket.end()
          sockets.delete(socket)
          return
        }
        if (frame.opcode === 0x9) {
          socket.write(Buffer.from([0x8a, 0x00]))
          continue
        }
        if (frame.opcode !== 0x1) continue
        const text = frame.payload.toString('utf8')
        state.received.push(text)
        onText({
          text,
          headers: req.headers,
          query: url.search,
          socket,
          reply: (payload) => socket.write(encodeFrame(typeof payload === 'string' ? payload : JSON.stringify(payload))),
        })
      }
    })
    socket.on('close', () => sockets.delete(socket))
    socket.on('error', () => sockets.delete(socket))
    state.onConnect?.(socket)
  })

  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      state.port = server.address().port
      state.server = server
      state.send = (text) => {
        for (const socket of sockets) socket.write(encodeFrame(typeof text === 'string' ? text : JSON.stringify(text)))
      }
      state.closeSocket = () => {
        for (const socket of sockets) socket.destroy()
        sockets.clear()
      }
      state.stop = () =>
        new Promise((done) => {
          state.closeSocket()
          server.close(() => done())
        })
      resolve(state)
    })
  })
}
