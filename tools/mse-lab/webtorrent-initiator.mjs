import net from 'node:net'
import Wire from '../bep03-lab/node_modules/bittorrent-protocol/index.js'

// bittorrent-protocol 4.1 expects random Uint8Arrays to expose Buffer.copy().
// Keep the installed dependency untouched while running it on newer Node versions.
if (typeof Uint8Array.prototype.copy !== 'function') {
  Uint8Array.prototype.copy = function (target, offset = 0) {
    target.set(this, offset)
  }
}
const typedArrayIndexOf = Uint8Array.prototype.indexOf
Uint8Array.prototype.indexOf = function (value, fromIndex = 0) {
  if (!(value instanceof Uint8Array)) {
    return typedArrayIndexOf.call(this, value, fromIndex)
  }
  const start = Math.max(0, fromIndex)
  for (let index = start; index + value.length <= this.length; index++) {
    let matches = true
    for (let offset = 0; offset < value.length; offset++) {
      if (this[index + offset] !== value[offset]) {
        matches = false
        break
      }
    }
    if (matches) return index
  }
  return -1
}

const [host, portText, infoHash] = process.argv.slice(2)
if (!host || !portText || !/^[0-9a-f]{40}$/i.test(infoHash ?? '')) {
  throw new Error('usage: webtorrent-initiator.mjs <host> <port> <40-hex-info-hash>')
}

const peerId = Buffer.from('-WW0001-MSE-INTEROP1')
const socket = net.connect(Number(portText), host)
const wire = new Wire('tcpOutgoing', 0, true)
let waitingForPe3 = true
let pendingInput = Buffer.alloc(0)
let flushTimer = null
const fail = error => {
  console.error(error)
  process.exitCode = 1
  socket.destroy()
  wire.destroy()
}

socket.on('data', data => {
  if (!waitingForPe3) {
    pendingInput = Buffer.concat([pendingInput, data])
    clearTimeout(flushTimer)
    flushTimer = setTimeout(() => {
      const input = pendingInput
      pendingInput = Buffer.alloc(0)
      wire.write(input)
    }, 25)
    return
  }
  pendingInput = Buffer.concat([pendingInput, data])
  if (pendingInput.length >= 96 && !wire._peerPubKey) {
    const publicKey = pendingInput.subarray(0, 96)
    pendingInput = pendingInput.subarray(96)
    wire.write(publicKey)
  }
})
socket.on('error', fail)
wire.on('data', data => socket.write(data))
wire.on('error', fail)

socket.once('connect', () => {
  wire.sendPe1()
})
wire.once('pe2', async () => {
  try {
    await wire.sendPe3(infoHash)
    await new Promise(resolve => setImmediate(resolve))
    waitingForPe3 = false
    if (pendingInput.length) {
      const input = pendingInput
      pendingInput = Buffer.alloc(0)
      wire.write(input)
    }
  } catch (error) {
    fail(error)
  }
})
wire.once('pe4', () => {
  wire.handshake(infoHash, peerId, {})
})
wire.once('handshake', () => {
  wire.unchoke()
  console.log('mse-webtorrent-interop-ok')
  setTimeout(() => socket.end(), 100)
})

setTimeout(() => fail(new Error('MSE interoperability probe timed out')), 10000).unref()
