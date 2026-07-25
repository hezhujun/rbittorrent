import net from 'node:net'

const host = process.env.PEER_HOST ?? '127.0.0.1'
const port = Number.parseInt(process.env.PEER_PORT ?? '6881', 10)
const timeoutMs = Number.parseInt(process.env.PEX_TIMEOUT_MS ?? '65000', 10)
const infoHashHex = process.argv[2]

if (!/^[0-9a-fA-F]{40}$/.test(infoHashHex ?? '')) {
  console.error('usage: node pex-probe.mjs <40-character-info-hash>')
  process.exit(2)
}

const infoHash = Buffer.from(infoHashHex, 'hex')

function handshake(peerId) {
  const bytes = Buffer.alloc(68)
  bytes[0] = 19
  bytes.write('BitTorrent protocol', 1, 'ascii')
  bytes[25] = 0x10
  infoHash.copy(bytes, 28)
  Buffer.from(peerId, 'ascii').copy(bytes, 48)
  return bytes
}

function frame(messageId, extensionId, payload) {
  const body = Buffer.concat([Buffer.from([messageId, extensionId]), payload])
  const prefix = Buffer.alloc(4)
  prefix.writeUInt32BE(body.length)
  return Buffer.concat([prefix, body])
}

function decodeString(bytes, offset) {
  const colon = bytes.indexOf(0x3a, offset)
  if (colon < 0) throw new Error('invalid bencode string length')
  const length = Number.parseInt(bytes.subarray(offset, colon).toString('ascii'), 10)
  const start = colon + 1
  return [bytes.subarray(start, start + length), start + length]
}

function decode(bytes, offset = 0) {
  if (bytes[offset] >= 0x30 && bytes[offset] <= 0x39) {
    return decodeString(bytes, offset)
  }
  if (bytes[offset] === 0x69) {
    const end = bytes.indexOf(0x65, offset)
    return [Number.parseInt(bytes.subarray(offset + 1, end).toString('ascii'), 10), end + 1]
  }
  if (bytes[offset] === 0x64) {
    const value = new Map()
    let cursor = offset + 1
    while (bytes[cursor] !== 0x65) {
      const [key, afterKey] = decodeString(bytes, cursor)
      const [item, afterItem] = decode(bytes, afterKey)
      value.set(key.toString('ascii'), item)
      cursor = afterItem
    }
    return [value, cursor + 1]
  }
  throw new Error(`unsupported bencode byte 0x${bytes[offset].toString(16)}`)
}

function compactIpv4(bytes) {
  if (bytes.length % 6 !== 0) throw new Error('added field is not compact IPv4')
  const contacts = []
  for (let offset = 0; offset < bytes.length; offset += 6) {
    contacts.push({
      host: [...bytes.subarray(offset, offset + 4)].join('.'),
      port: bytes.readUInt16BE(offset + 4)
    })
  }
  return contacts
}

async function connectPeer(peerId, listenPort) {
  const socket = net.createConnection({ host, port })
  socket.setNoDelay(true)
  await new Promise((resolve, reject) => {
    socket.once('connect', resolve)
    socket.once('error', reject)
  })
  socket.write(handshake(peerId))

  let buffered = Buffer.alloc(0)
  const readExactly = async length => {
    while (buffered.length < length) {
      const chunk = socket.read()
      if (chunk) {
        buffered = Buffer.concat([buffered, chunk])
        continue
      }
      await new Promise((resolve, reject) => {
        socket.once('readable', resolve)
        socket.once('error', reject)
        socket.once('end', () => reject(new Error('peer closed the connection')))
      })
    }
    const result = buffered.subarray(0, length)
    buffered = buffered.subarray(length)
    return result
  }

  const remoteHandshake = await readExactly(68)
  if (!remoteHandshake.subarray(28, 48).equals(infoHash)) {
    throw new Error('rbittorrent returned a different info hash')
  }
  socket.write(
    frame(20, 0, Buffer.from(`d1:md6:ut_pexi9ee1:pi${listenPort}ee`))
  )

  const readMessage = async () => {
    const length = (await readExactly(4)).readUInt32BE()
    return readExactly(length)
  }
  return { socket, readMessage, listenPort }
}

const first = await connectPeer('-NP0001-PEX-PROBE001', 47001)
const second = await connectPeer('-NP0001-PEX-PROBE002', 47002)

try {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const remaining = deadline - Date.now()
    let timer
    const message = await Promise.race([
      first.readMessage(),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('timed out waiting for PEX')), remaining)
      })
    ]).finally(() => clearTimeout(timer))
    if (message[0] !== 20 || message[1] !== 9) continue

    const [payload] = decode(message.subarray(2))
    const added = payload.get('added')
    if (!Buffer.isBuffer(added)) continue
    const contacts = compactIpv4(added)
    const expected = { host: '127.0.0.1', port: second.listenPort }
    if (!contacts.some(contact => contact.host === expected.host && contact.port === expected.port)) continue
    console.log(`PASS: received ut_pex=9 added ${expected.host}:${expected.port}`)
    process.exitCode = 0
    break
  }
} finally {
  first.socket.destroy()
  second.socket.destroy()
}
