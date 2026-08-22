import { createHash } from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'
import WebTorrent from '../bep03-lab/node_modules/webtorrent/index.js'

const FIXTURE_NAME = 'bep29-utp-fixture.bin'
const TORRENT_NAME = 'bep29-utp-fixture.torrent'
const FIXTURE_SIZE = 64 * 1024 + 37
const PIECE_LENGTH = 16 * 1024
const DEFAULT_WATCHDOG_MS = 120_000
const OFFLINE_ANNOUNCE = 'http://127.0.0.1:1/announce'

function printEvent (event) {
  process.stdout.write(`${JSON.stringify(event)}\n`)
}

function printError (error) {
  const message = error instanceof Error ? error.message : String(error)
  process.stderr.write(`${JSON.stringify({ event: 'error', message })}\n`)
}

function parseWatchdogMs () {
  const encoded = process.env.BEP29_LAB_TIMEOUT_MS
  if (encoded === undefined) return DEFAULT_WATCHDOG_MS
  const timeout = Number.parseInt(encoded, 10)
  if (!Number.isSafeInteger(timeout) || timeout <= 0) {
    throw new Error('BEP29_LAB_TIMEOUT_MS must be a positive integer')
  }
  return timeout
}

function createFixture () {
  const fixture = Buffer.allocUnsafe(FIXTURE_SIZE)
  for (let index = 0; index < fixture.length; index += 1) {
    fixture[index] = (index * 31 + 17) & 0xff
  }
  return fixture
}

if (process.argv.length !== 3) {
  printError(new Error('usage: node seed-utp.mjs <temporary-directory>'))
  process.exit(2)
}

if (!WebTorrent.UTP_SUPPORT) {
  printError(new Error('WebTorrent was loaded without utp-native support'))
  process.exit(1)
}

const outputDirectory = path.resolve(process.argv[2])
const sourcePath = path.join(outputDirectory, FIXTURE_NAME)
const torrentPath = path.join(outputDirectory, TORRENT_NAME)
const fixture = createFixture()
const sha256 = createHash('sha256').update(fixture).digest('hex')
const watchdogMs = parseWatchdogMs()

fs.mkdirSync(outputDirectory, { recursive: true })
fs.writeFileSync(sourcePath, fixture)

const client = new WebTorrent({
  dht: false,
  lsd: false,
  tracker: false,
  natUpnp: false,
  natPmp: false,
  seedOutgoingConnections: false,
  torrentPort: 0,
  utp: true
})

let shuttingDown = false
let watchdog

function shutdown (exitCode, reason) {
  if (shuttingDown) return
  shuttingDown = true
  if (watchdog !== undefined) clearTimeout(watchdog)
  if (reason !== undefined) printEvent({ event: 'shutdown', reason })
  client.destroy(() => process.exit(exitCode))
}

function fail (error) {
  printError(error)
  shutdown(1)
}

client.on('error', fail)

watchdog = setTimeout(() => {
  fail(new Error(`BEP 29 lab watchdog expired after ${watchdogMs} ms`))
}, watchdogMs)

client.seed(sourcePath, {
  announce: [OFFLINE_ANNOUNCE],
  private: true,
  pieceLength: PIECE_LENGTH
}, torrent => {
  torrent.on('wire', (wire, address) => {
    printEvent({ event: 'wire', type: wire.type, address })
    if (wire.type !== 'utpIncoming') {
      fail(new Error(`expected an incoming uTP wire, received ${wire.type}`))
    }
  })

  fs.writeFileSync(torrentPath, torrent.torrentFile)
  const address = client.address()
  if (address === null || address.port === 0) {
    fail(new Error('WebTorrent did not expose a listening peer port'))
    return
  }

  printEvent({
    event: 'ready',
    torrentPath,
    sourcePath,
    port: address.port,
    infoHash: torrent.infoHash,
    sha256,
    size: fixture.length,
    utpSupport: true
  })
})

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => shutdown(0, signal))
}

process.on('uncaughtException', fail)
process.on('unhandledRejection', fail)
