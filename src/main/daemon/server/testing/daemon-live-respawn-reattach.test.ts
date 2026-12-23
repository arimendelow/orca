import '../../pty-subprocess/testing/mock-descendant-sweep'
import { once } from 'node:events'
import { mkdtempSync, renameSync, rmSync } from 'node:fs'
import { connect } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, expect, it, vi } from 'vitest'
import { attachPtyFromRuntimeController } from '../../../ipc/pty/runtime/operations'
import type { PtyRuntimeControllerDeps } from '../../../ipc/pty/runtime/controller-deps'
import { getLocalPtyProvider, setLocalPtyProvider } from '../../../ipc/pty/provider/registry'
import { clearProviderPtyState } from '../../../ipc/pty/provider/state-cleanup'
import { OrcaRuntimeService } from '../../../runtime/orca-runtime'
import { getDaemonSocketPath } from '../../launch/daemon-spawner'
import type { DaemonRequest } from '../../protocol/daemon-rpc-contract'
import { DaemonPtyAdapter } from '../../providers/adapter/daemon-pty-adapter'
import type { SubprocessHandle } from '../../sessions/session-subprocess-handle'
import { DaemonServer } from '../daemon-server'

const SESSION_IDS = Array.from({ length: 24 }, (_, index) => `live-${index}`)
const STALLED_ID = 'stalled-create'

const cleanups: (() => Promise<void> | void)[] = []

afterEach(async () => {
  vi.useRealTimers()
  for (const cleanup of cleanups.splice(0).toReversed()) {
    await cleanup()
  }
})

function outputSubprocess(outputs: ((data: string) => void)[]): SubprocessHandle {
  let onExit: ((code: number) => void) | null = null
  const exit = (): void => onExit?.(0)
  return {
    pid: 45103,
    getForegroundProcess: () => null,
    write() {},
    resize() {},
    kill: exit,
    terminateOwnedTree: () => 'unavailable' as const,
    forceKill: exit,
    signal() {},
    onData: (callback) => void outputs.push(callback),
    onExit(callback) {
      onExit = callback
    },
    dispose() {}
  }
}

/** The daemon reads these requests but never answers, as when it is too loaded to serve one create. */
function ignoreRequestsFor(server: DaemonServer, sessionId: string): void {
  // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: test stalls DaemonServer's private request entry point for one session.
  const target = server as unknown as {
    handleRequest: (socket: unknown, clientId: string, request: DaemonRequest) => Promise<void>
  }
  const handleRequest = target.handleRequest.bind(server)
  target.handleRequest = (socket, clientId, request) =>
    'payload' in request &&
    request.payload &&
    'sessionId' in request.payload &&
    request.payload.sessionId === sessionId
      ? Promise.resolve()
      : handleRequest(socket, clientId, request)
}

it.skipIf(process.platform === 'win32')(
  'streams every session again, with no window, after a stalled create replaces the connection to a live daemon',
  async () => {
    const dir = mkdtempSync(join(tmpdir(), 'orca-live-respawn-'))
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }))
    const socketPath = getDaemonSocketPath(dir)
    const tokenPath = join(dir, 'daemon.token')
    const outputs: ((data: string) => void)[] = []
    const server = new DaemonServer({
      socketPath,
      tokenPath,
      spawnSubprocess: () => outputSubprocess(outputs),
      hostTerminalLedgerDir: join(dir, 'terminals')
    })
    await server.start()
    cleanups.push(() => server.shutdown())

    let respawns = 0
    const adapter = new DaemonPtyAdapter({
      socketPath,
      tokenPath,
      // The daemon survives, but refuses connections until the relaunch check has adopted it.
      respawn: async () => {
        respawns++
        renameSync(socketPath, `${socketPath}.away`)
        // Refused after any attach that did not wait for this respawn.
        await once(connect(socketPath), 'connect').catch(() => {})
        renameSync(`${socketPath}.away`, socketPath)
      }
    })
    cleanups.push(() => adapter.dispose())

    const runtime = new OrcaRuntimeService()
    const previousProvider = getLocalPtyProvider()
    setLocalPtyProvider(adapter)
    cleanups.push(() => {
      setLocalPtyProvider(previousProvider)
      SESSION_IDS.forEach((id) => clearProviderPtyState(id, { exitProven: true }))
    })
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: the headless attach path reads only the runtime.
    const deps = { runtime } as unknown as PtyRuntimeControllerDeps
    runtime.setPtyController({
      write: (id, data) => adapter.write(id, data),
      kill: () => true,
      getForegroundProcess: (id) => adapter.getForegroundProcess(id),
      hasPty: (id) => adapter.hasPty(id),
      attach: (id) => attachPtyFromRuntimeController(deps, id)
    })
    adapter.onWriteUnavailable(({ id, lostConnection }) =>
      runtime.notePtyEndpointLoss(id, lostConnection)
    )
    const received = new Map<string, string>()
    adapter.onData(({ id, data }) => received.set(id, (received.get(id) ?? '') + data))

    for (const id of SESSION_IDS) {
      await adapter.spawn({ sessionId: id, cols: 80, rows: 24 })
      runtime.registerPty(id, 'repo-1::/workspace', null)
    }

    ignoreRequestsFor(server, STALLED_ID)
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] })
    const stalled = adapter
      .spawn({ sessionId: STALLED_ID, cols: 80, rows: 24 })
      .catch((error: unknown) => error)
    for (let elapsedMs = 0; respawns === 0 && elapsedMs < 60_000; elapsedMs += 250) {
      await vi.advanceTimersByTimeAsync(250)
      await new Promise((resolve) => setImmediate(resolve))
    }
    vi.useRealTimers()
    expect(respawns).toBe(1)

    await expect
      .poll(
        () => {
          outputs.forEach((emit) => emit('still-streaming'))
          return SESSION_IDS.filter((id) => !received.get(id)?.includes('still-streaming'))
        },
        { timeout: 3_000 }
      )
      .toEqual([])
    adapter.dispose()
    await stalled
  }
)
