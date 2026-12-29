import Server from 'bittorrent-tracker/server'

const port = Number.parseInt(process.env.TRACKER_PORT ?? '8000', 10)

const server = new Server({
  http: true,
  udp: true,
  ws: false,
  stats: true
})

server.on('error', error => console.error('tracker error:', error))
server.on('warning', warning => console.warn('tracker warning:', warning.message))
server.on('start', address => console.log('peer started:', address))
server.on('complete', address => console.log('peer completed:', address))
server.on('stop', address => console.log('peer stopped:', address))

server.listen(port, { http: '127.0.0.1', udp: '127.0.0.1', udp6: '::1' }, () => {
  console.log(`HTTP tracker: http://127.0.0.1:${port}/announce`)
  console.log(`UDP tracker: udp://127.0.0.1:${port}/announce`)
})

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.on(signal, () => server.close(() => process.exit(0)))
}
