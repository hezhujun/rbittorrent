import { Server } from 'bittorrent-tracker'

const server = new Server({
  http: true,
  udp: false,
  ws: false,
  stats: true
})

server.on('error', error => console.error('tracker error:', error))
server.on('warning', warning => console.warn('tracker warning:', warning.message))
server.on('start', address => console.log('peer started:', address))
server.on('complete', address => console.log('peer completed:', address))
server.on('stop', address => console.log('peer stopped:', address))

server.listen(8000, '127.0.0.1', () => {
  console.log('HTTP tracker: http://127.0.0.1:8000/announce')
})

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => server.close(() => process.exit(0)))
}
