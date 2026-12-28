import { writeFileSync } from 'node:fs'
import { DaemonServer } from './src/main/daemon/server/daemon-server'
const [, , , socketPath, tokenPath, , launchNonce, pidPath, ledger] = process.argv
const startedAtMs = Math.round(Date.now() - process.uptime() * 1000)
writeFileSync(tokenPath, 'token', { mode: 0o600 })
writeFileSync(pidPath, JSON.stringify({ pid: process.pid, startedAtMs, launchNonce }))
process.stdin.once('data', async () => {
  const { PROTOCOL_VERSION } = await import('./src/main/daemon/protocol/daemon-protocol-version')
  const server = new DaemonServer({
    protocolVersion: PROTOCOL_VERSION,
    socketPath,
    tokenPath,
    pidPath,
    launchNonce,
    startedAtMs,
    hostTerminalLedgerDir: ledger,
    onShutdownRequested: () => process.exit(0),
    spawnSubprocess: () => {
      throw new Error('unused')
    },
    ptySpawnHealthCheck: async () => {}
  })
  await server.start()
  console.log('answering')
})
console.log('ready')
