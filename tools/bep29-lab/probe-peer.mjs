import path from 'node:path'
import WebTorrent from '../bep03-lab/node_modules/webtorrent/index.js'

const [torrentArgument, peer] = process.argv.slice(2)
if (torrentArgument === undefined || peer === undefined) {
  process.stderr.write('usage: node probe-peer.mjs <torrent-file> <peer>\n')
  process.exit(2)
}

if (!WebTorrent.UTP_SUPPORT) {
  process.stderr.write('WebTorrent was loaded without utp-native support\n')
  process.exit(1)
}

const client = new WebTorrent({
  dht: false,
  lsd: false,
  tracker: false,
  natUpnp: false,
  natPmp: false,
  torrentPort: 0,
  utp: true
})

let finished = false
function finish (exitCode, event) {
  if (finished) return
  finished = true
  process.stdout.write(`${JSON.stringify(event)}\n`)
  client.destroy(() => process.exit(exitCode))
}

client.on('error', error => finish(1, { event: 'clientError', message: error.message }))
client.on('warning', error => {
  process.stdout.write(`${JSON.stringify({ event: 'clientWarning', message: error.message })}\n`)
})

const torrent = client.add(path.resolve(torrentArgument), {
  path: '/private/tmp/rbittorrent-webtorrent-peer-probe'
})

torrent.on('error', error => finish(1, { event: 'torrentError', message: error.message }))
torrent.on('warning', error => {
  process.stdout.write(`${JSON.stringify({ event: 'torrentWarning', message: error.message })}\n`)
})
torrent.on('wire', (wire, address) => {
  finish(0, {
    event: 'wire',
    type: wire.type,
    address,
    remotePeerId: wire.peerId
  })
})
torrent.on('ready', () => {
  torrent.deselect(0, torrent.pieces.length - 1, 0)
  const added = torrent.addPeer(peer, 'bep29-real-probe')
  process.stdout.write(`${JSON.stringify({ event: 'peerAdded', peer, added })}\n`)
})

setTimeout(() => {
  finish(1, { event: 'timeout', peer, peers: torrent.numPeers })
}, 15_000)
