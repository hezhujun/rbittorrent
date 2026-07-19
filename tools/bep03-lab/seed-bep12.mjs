import fs from 'node:fs'
import path from 'node:path'
import WebTorrent from 'webtorrent'

const labDirectory = path.resolve(import.meta.dirname)
const sourcePath = path.join(labDirectory, 'source', 'bep03-fixture.bin')
const torrentPath = path.join(labDirectory, 'bep12-fixture.torrent')
const offlineTracker = 'http://127.0.0.1:65534/announce'
const activeTracker = 'http://127.0.0.1:8000/announce'

if (!fs.existsSync(sourcePath)) {
  throw new Error(`create the BEP 03 fixture first: ${sourcePath}`)
}

const client = new WebTorrent({ dht: false, lsd: false })
client.on('error', error => console.error('seeder error:', error))
client.seed(sourcePath, {
  announceList: [[offlineTracker], [activeTracker]],
  private: true,
  pieceLength: 16 * 1024
}, torrent => {
  fs.writeFileSync(torrentPath, torrent.torrentFile)
  console.log(`torrent: ${torrentPath}`)
  console.log(`info hash: ${torrent.infoHash}`)
  console.log(`tier 1 (offline): ${offlineTracker}`)
  console.log(`tier 2 (active): ${activeTracker}`)
  console.log(`seeding: ${sourcePath}`)
})

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => client.destroy(() => process.exit(0)))
}
