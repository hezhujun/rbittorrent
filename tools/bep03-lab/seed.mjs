import fs from 'node:fs'
import path from 'node:path'
import WebTorrent from 'webtorrent'

const labDirectory = path.resolve(import.meta.dirname)
const sourceDirectory = path.join(labDirectory, 'source')
const sourcePath = path.join(sourceDirectory, 'bep03-fixture.bin')
const torrentPath = path.join(labDirectory, 'bep03-fixture.torrent')
const tracker = 'http://127.0.0.1:8000/announce'

fs.mkdirSync(sourceDirectory, { recursive: true })
if (!fs.existsSync(sourcePath)) {
  const block = Buffer.from('rbittorrent-bep03-local-interoperability-fixture\n')
  const file = fs.openSync(sourcePath, 'w')
  for (let written = 0; written < 1024 * 1024;) {
    const remaining = 1024 * 1024 - written
    const chunk = block.subarray(0, Math.min(block.length, remaining))
    fs.writeSync(file, chunk)
    written += chunk.length
  }
  fs.closeSync(file)
}

const client = new WebTorrent({ dht: false, lsd: false })
client.on('error', error => console.error('seeder error:', error))
client.seed(sourcePath, {
  announce: [tracker],
  private: true,
  pieceLength: 16 * 1024
}, torrent => {
  fs.writeFileSync(torrentPath, torrent.torrentFile)
  console.log(`torrent: ${torrentPath}`)
  console.log(`info hash: ${torrent.infoHash}`)
  console.log(`seeding: ${sourcePath}`)
})

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => client.destroy(() => process.exit(0)))
}
