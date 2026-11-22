import { parseMonitorFrames, createMonitorCodecs } from './frames.js'
import { ReplayHost, type MemoryPlanSite, type TraceImportNames } from './host.js'
import { resolveDataFrameIndex } from './debugReplay.js'
import { loadTypeRegistryFromBytes } from './sessionFiles.js'
import {
  captureMemory,
  decodeRpcReturn,
  methodRequest,
  readAnnotatedMethods,
  restoreMemory,
  incomingServedSockets,
  servedStateSockets,
  shortMethodName,
  stateIndexForMessage,
  type StateMessageRef,
  type StateRead,
} from './stateRead.js'
import {
  type DecodedFrame,
  type RecordingDump,
  type TopologyBinding,
  ReplayError,
  isDirectionIn,
  num,
  registryKey,
} from './types.js'
import { SerializationFormat } from '@daemonarium/rpc'

export interface ReplayState {
  index: number
  total: number
  topology: Map<number, TopologyBinding>
  registries: Map<string, Uint8Array>
  expectMatches: number
  lastError?: ReplayError
  stopped: boolean
}

export type { StateRead } from './stateRead.js'

export interface AnnotatedStates {
  initial: Map<number, StateRead[]>
  byMessage: Map<number, StateRead[]>
}

export interface ReplayOptions {
  trace?: TraceImportNames
  traceLocal?: TraceImportNames
  traceGlobal?: TraceImportNames
  traceStore?: TraceImportNames
  memoryPlan?: Map<number, MemoryPlanSite>
  /** When false, trace imports still link and the host drops every trace call. */
  recordTrace?: boolean
}

export class ReplayRuntime {
  readonly dump: RecordingDump
  readonly frames: DecodedFrame[]
  host: ReplayHost
  readonly state: ReplayState
  private pendingOut: Map<number, Uint8Array[]>
  private readonly options: ReplayOptions

  private constructor(
    dump: RecordingDump,
    host: ReplayHost,
    frames: DecodedFrame[],
    pendingOut: Map<number, Uint8Array[]>,
    options: ReplayOptions
  ) {
    this.dump = dump
    this.host = host
    this.frames = frames
    this.pendingOut = pendingOut
    this.options = options
    const topology = new Map<number, TopologyBinding>()
    for (const b of dump.bindings.bindings) {
      topology.set(b.socket, {
        peerProcess: b.peerProcess,
        peerSocket: b.peerSocket,
        direction: b.direction,
      })
    }
    this.state = {
      index: 0,
      total: frames.length,
      topology,
      registries: new Map(dump.registries),
      expectMatches: 0,
      stopped: false,
    }
  }

  static async create(dump: RecordingDump, options: ReplayOptions = {}): Promise<ReplayRuntime> {
    if (!dump.code.length) {
      throw new ReplayError('RecordingDump.code is empty')
    }
    if (!dump.memory.length) {
      throw new ReplayError('RecordingDump.memory is empty')
    }

    // Monitor io.bin framing is always flat after the system cutover
    // (ProcessMonitorEmitter / FlatSocketMessageChannel). Socket registry
    // dataFormat only affects Copy payload decode, not monitor frame parse.
    const { codecs } = createMonitorCodecs()
    const frames = parseMonitorFrames(dump.events, {
      codecs,
      format: SerializationFormat.Flat,
    })
    const { host, pendingOut } = await ReplayRuntime.createHost(dump, options)
    return new ReplayRuntime(dump, host, frames, pendingOut, options)
  }

  private static async createHost(dump: RecordingDump, options: ReplayOptions): Promise<{
    host: ReplayHost
    pendingOut: Map<number, Uint8Array[]>
  }> {
    const pendingOut = new Map<number, Uint8Array[]>()
    const host = await ReplayHost.create(
      dump.code,
      dump.memory,
      dump.anchor.manaUsed,
      dump.anchor.manaLimit,
      (socket, bytes) => {
        const q = pendingOut.get(socket) ?? []
        q.push(bytes)
        pendingOut.set(socket, q)
      },
      options.trace,
      options.traceLocal,
      options.traceGlobal,
      options.memoryPlan,
      options.traceStore,
      options.recordTrace !== false
    )
    return { host, pendingOut }
  }

  private resetStateFromBindings(): void {
    this.state.topology.clear()
    for (const b of this.dump.bindings.bindings) {
      this.state.topology.set(b.socket, {
        peerProcess: b.peerProcess,
        peerSocket: b.peerSocket,
        direction: b.direction,
      })
    }
    this.state.registries = new Map(this.dump.registries)
    this.state.index = 0
    this.state.expectMatches = 0
    this.state.lastError = undefined
    this.state.stopped = false
  }

  /**
   * Restore snapshot and replay frames [0, index). Clamped to [0, total].
   * On ReplayError, stops with lastError set (does not throw).
   */
  async seek(index: number): Promise<void> {
    const clamped = Math.max(0, Math.min(Math.floor(index), this.frames.length))
    const { host, pendingOut } = await ReplayRuntime.createHost(this.dump, this.options)
    this.host = host
    this.pendingOut = pendingOut
    this.resetStateFromBindings()
    while (this.state.index < clamped) {
      try {
        if (!this.step()) break
      } catch {
        break
      }
    }
  }

  step(): boolean {
    if (this.state.stopped || this.state.index >= this.frames.length) {
      this.state.stopped = true
      return false
    }
    const frame = this.frames[this.state.index]
    if (!frame) {
      this.state.stopped = true
      return false
    }
    this.state.index += 1
    this.host.traceFrameIndex = this.state.index - 1
    try {
      this.applyFrame(frame)
    } catch (error) {
      const err = error instanceof ReplayError
        ? error
        : new ReplayError(error instanceof Error ? error.message : String(error))
      this.state.lastError = err
      this.state.stopped = true
      throw err
    }
    return this.state.index < this.frames.length && !this.state.stopped
  }

  /** Captured socket output. A state read must leave this queue unchanged. */
  pendingOutput(): Map<number, Uint8Array[]> {
    const copy = new Map<number, Uint8Array[]>()
    for (const [socket, chunks] of this.pendingOut) {
      copy.set(socket, chunks.map((chunk) => chunk.slice()))
    }
    return copy
  }

  private restorePending(snapshot: Map<number, Uint8Array[]>): void {
    this.pendingOut.clear()
    for (const [socket, chunks] of snapshot) {
      this.pendingOut.set(socket, chunks.map((chunk) => chunk.slice()))
    }
  }

  /**
   * Call read-annotated methods on a copy of this recording, at the state
   * after `seek(atIndex)`. The live host, its memory, and its output queue stay put.
   */
  async readAnnotatedState(socket: number, atIndex: number): Promise<StateRead[]> {
    if (!this.servedSockets().includes(socket)) return []
    const key = registryKey(this.dump.session.processId, socket)
    const registryBytes = this.dump.registries.get(key)
    if (!registryBytes || registryBytes.length === 0) return []
    // The copy must link the same trace imports. It does not keep the log.
    const copy = await ReplayRuntime.create(this.dump, {
      ...this.options,
      recordTrace: false,
      memoryPlan: undefined,
    })
    const target = Math.max(0, Math.min(Math.floor(atIndex), copy.frames.length))
    await copy.seek(target)
    if (copy.state.lastError || copy.state.index !== target) {
      throw new ReplayError(copy.state.lastError?.message ?? `stopped at frame ${copy.state.index}`)
    }
    return copy.probeReads(socket, registryBytes)
  }

  /**
   * Read annotated state after each message on one copy, stepping forward.
   * The live host is not touched. Trace imports stay linked and the log is dropped.
   */
  async readAnnotatedStates(
    messages: Array<StateMessageRef & { id: number }>
  ): Promise<AnnotatedStates> {
    const initial = new Map<number, StateRead[]>()
    const byMessage = new Map<number, StateRead[]>()
    const served = new Set(this.servedSockets())
    const stops: { socket: number; index: number; messageId?: number }[] = []
    for (const socket of served) {
      stops.push({ socket, index: 0 })
    }
    for (const message of messages) {
      if (!served.has(message.socket)) continue
      const at = indexAfterMessage(this.frames, message)
      if (at === null) continue
      const key = registryKey(this.dump.session.processId, message.socket)
      const bytes = this.dump.registries.get(key)
      if (!bytes || bytes.length === 0) continue
      stops.push({ socket: message.socket, index: at, messageId: message.id })
    }
    stops.sort((a, b) => a.index - b.index || a.socket - b.socket)
    if (stops.length === 0) return { initial, byMessage }
    const copy = await ReplayRuntime.create(this.dump, {
      ...this.options,
      recordTrace: false,
      memoryPlan: undefined,
    })
    for (const stop of stops) {
      while (copy.state.index < stop.index && !copy.state.stopped) {
        try {
          if (!copy.step()) break
        } catch {
          break
        }
      }
      if (copy.state.lastError || copy.state.index !== stop.index) continue
      const key = registryKey(this.dump.session.processId, stop.socket)
      const bytes = this.dump.registries.get(key)
      if (!bytes) continue
      const queued = copy.pendingOutput()
      const reads = copy.probeReads(stop.socket, bytes)
      copy.restorePending(queued)
      if (reads.length === 0) continue
      if (stop.messageId === undefined) initial.set(stop.socket, reads)
      else byMessage.set(stop.messageId, reads)
    }
    return { initial, byMessage }
  }

  private servedSockets(): number[] {
    return servedStateSockets(registrySockets(this.dump), incomingCopySockets(this.frames))
  }

  private probeReads(socket: number, registryBytes: Uint8Array): StateRead[] {
    const registry = loadTypeRegistryFromBytes(registryBytes)
    registry.assignMethodIds()
    const methods = readAnnotatedMethods(registry)
    if (methods.length === 0) return []
    const image = captureMemory(this.host)
    const reads: StateRead[] = []
    methods.forEach((method, index) => {
      restoreMemory(this.host, image)
      this.pendingOut.set(socket, [])
      try {
        const request = methodRequest(registry, method, BigInt(index + 1))
        this.host.writeInput(socket, request)
        this.host.callSocketData(socket)
        const flushed = this.pendingOut.get(socket) ?? []
        const bytes = flushed[flushed.length - 1] ?? new Uint8Array()
        reads.push({
          name: shortMethodName(method.memberName),
          value: decodeRpcReturn(bytes, registry, method),
        })
      } catch (error) {
        reads.push({
          name: shortMethodName(method.memberName),
          error: error instanceof Error ? error.message : String(error),
        })
      }
    })
    restoreMemory(this.host, image)
    this.pendingOut.set(socket, [])
    return reads
  }

  run(): void {
    while (this.step()) {
      /* continue */
    }
    if (this.state.lastError) {
      throw this.state.lastError
    }
  }

  /**
   * Seek so the next step applies process_data_event at dataFrameIndex,
   * then step once with breakBeforeSocketData set (browser `debugger;`).
   */
  async debugToDataFrame(dataFrameIndex: number): Promise<void> {
    const frame = this.frames[dataFrameIndex]
    if (!frame || frame.typeName !== 'process_data_event') {
      throw new ReplayError(`frame ${dataFrameIndex} is not process_data_event`)
    }
    await this.seek(dataFrameIndex)
    this.host.breakBeforeSocketData = true
    try {
      this.step()
    } catch (e) {
      if (!(e instanceof ReplayError)) throw e
    }
  }

  /** Resolve Data IN for a socket starting at fromIndex, then debugToDataFrame. */
  async debugFromFrame(fromIndex: number, socket: number): Promise<number | null> {
    const dataIndex = resolveDataFrameIndex(this.frames, fromIndex, socket)
    if (dataIndex === null) return null
    await this.debugToDataFrame(dataIndex)
    return dataIndex
  }

  private applyFrame(frame: DecodedFrame): void {
    switch (frame.class) {
      case 'stimulus':
        this.applyStimulus(frame)
        return
      case 'expect':
        this.applyExpect(frame)
        return
      case 'topology':
        this.applyTopology(frame)
        return
      case 'anchor':
        if (frame.typeName === 'process_error_event' || frame.typeName === 'process_killed_event') {
          this.state.stopped = true
        }
        return
      case 'ignore':
      default:
        return
    }
  }

  private applyStimulus(frame: DecodedFrame): void {
    const socket = num(frame.header.socket)
    switch (frame.typeName) {
      case 'process_copy_event':
        this.host.writeInput(socket, frame.payload)
        return
      case 'process_data_event':
        this.host.callSocketData(socket)
        return
      case 'process_drain_event':
        this.host.callSocketOutputDrain(socket)
        return
      case 'process_measure_mana_event':
        this.host.manaUsed = num(frame.header.new_mana ?? this.host.manaUsed)
        return
      case 'process_set_mana_limit_event':
        this.host.manaLimit = num(frame.header.mana_limit ?? this.host.manaLimit)
        return
      case 'process_buffer_event':
        this.host.applyBufferEvent(frame.header, frame.payload)
        return
      default:
        return
    }
  }

  private applyExpect(frame: DecodedFrame): void {
    const socket = num(frame.header.socket)
    const expected = frame.payload
    const q = this.pendingOut.get(socket) ?? []
    const actual = q.shift()
    this.pendingOut.set(socket, q)
    if (actual === undefined) {
      throw new ReplayError(
        `expected Copy OUT on socket ${socket} (${expected.length} bytes) but no flush captured`
      )
    }
    if (actual.length !== expected.length || !bytesEqual(actual, expected)) {
      throw new ReplayError(
        `Copy OUT mismatch on socket ${socket}: ` +
          `actual=${actual.length}b expected=${expected.length}b`
      )
    }
    this.state.expectMatches += 1
  }

  private applyTopology(frame: DecodedFrame): void {
    const socket = num(frame.header.socket)
    const peerProcess = num(frame.header.peer_process)
    const peerSocket = num(frame.header.peer_socket)
    const dir = num(frame.header.direction)
    if (frame.typeName === 'process_bind_event') {
      this.state.topology.set(socket, {
        peerProcess,
        peerSocket,
        direction: dir,
      })
      const key = registryKey(peerProcess, peerSocket)
      if (!this.state.registries.has(key)) {
        this.state.registries.set(key, new Uint8Array(0))
      }
      return
    }
    if (frame.typeName === 'process_unbind_event') {
      this.state.topology.delete(socket)
    }
  }
}

function incomingCopySockets(frames: readonly DecodedFrame[]): Set<number> {
  const copies: { socket: number; incoming: boolean }[] = []
  for (const frame of frames) {
    if (frame.typeName !== 'process_copy_event') continue
    copies.push({
      socket: num(frame.header.socket),
      incoming: isDirectionIn(frame.header.direction),
    })
  }
  return new Set(incomingServedSockets(copies))
}

function registrySockets(dump: RecordingDump): number[] {
  const prefix = `${dump.session.processId}.`
  const sockets: number[] = []
  for (const [key, bytes] of dump.registries) {
    if (!bytes || bytes.length === 0 || !key.startsWith(prefix)) continue
    const socket = Number(key.slice(prefix.length))
    if (Number.isInteger(socket)) sockets.push(socket)
  }
  sockets.sort((a, b) => a - b)
  return sockets
}

function indexAfterMessage(frames: DecodedFrame[], message: StateMessageRef): number | null {
  if (message.direction === 'in') return stateIndexForMessage(frames, message, frames.length)
  if (message.frameIndices.length === 0) return null
  const last = Math.max(...message.frameIndices)
  return Math.min(last + 1, frames.length)
}

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false
  }
  return true
}
