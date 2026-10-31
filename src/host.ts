import {
  ModuleSockets,
  ModuleSocket,
} from '@daemonarium/rpc'
import { ReplayError } from './types.js'

export type FlushHandler = (socket: number, bytes: Uint8Array) => void

const BITS_64 = (1n << 64n) - 1n

function rawBits(bits: bigint | number): bigint {
  const value = typeof bits === 'bigint' ? bits : BigInt(bits)
  return value & BITS_64
}

export interface TraceImportNames {
  module: string
  name: string
}

export interface TraceLogEntry {
  /** Order shared with localLog, so a value can be attached to the trace call around it. */
  seq: number
  locId: number
  manaUsed: number
  /** Frame being applied, or -1 for calls during module start. */
  frameIndex: number
}

export interface TraceLocalEvent {
  seq: number
  frameIndex: number
  locId: number
  localIndex: number
  /** Raw i64 bits, zero-extended and masked to 64 bits. */
  bits: bigint
}

export interface TraceGlobalEvent {
  seq: number
  frameIndex: number
  locId: number
  globalIndex: number
  /** Raw i64 bits, zero-extended and masked to 64 bits. */
  bits: bigint
}

/** One linear-memory store. addr is the byte address, size is the store width. */
export interface TraceStoreEvent {
  seq: number
  frameIndex: number
  locId: number
  addr: number
  size: number
  /** Raw i64 bits, zero-extended and masked to 64 bits. */
  bits: bigint
  /** Pointee bytes when this store writes a pointer variable. */
  follow?: Uint8Array
}

/** One memory variable to read when its trace point runs. */
export interface MemoryPlanVar {
  /** Byte offset from the frame base. Negative fbreg offsets are allowed. */
  offset: number
  byteSize: number
  /** When set, the variable is a pointer and this many bytes are read at its target. */
  followBytes?: number
}

/**
 * What to read from linear memory at one locId. locIds lists every trace
 * point of the owning function, so a frame-base local from that function
 * is not confused with the same index in a callee.
 */
export interface MemoryPlanSite {
  frameBaseLocal?: number
  frameBaseGlobal?: number
  locIds: number[]
  vars: MemoryPlanVar[]
}

export interface TraceMemoryEvent {
  seq: number
  frameIndex: number
  locId: number
  offset: number
  bytes: Uint8Array
  follow?: Uint8Array
}

function wasiImports(memory: WebAssembly.Memory): Record<string, Function> {
  const decoder = new TextDecoder()
  function readIovs(iovsPtr: number, iovsLen: number): string {
    const mem = new DataView(memory.buffer)
    const bytes = new Uint8Array(memory.buffer)
    let totalStr = ''
    for (let i = 0; i < iovsLen; i++) {
      const base = iovsPtr + i * 8
      const buf = mem.getUint32(base, true)
      const bufLen = mem.getUint32(base + 4, true)
      totalStr += decoder.decode(bytes.slice(buf, buf + bufLen))
    }
    return totalStr
  }
  return {
    fd_write(fd: number, iovsPtr: number, iovsLen: number, nwrittenPtr: number): number {
      const str = readIovs(iovsPtr, iovsLen)
      const mem = new DataView(memory.buffer)
      mem.setUint32(nwrittenPtr, new TextEncoder().encode(str).length, true)
      if (fd === 1 || fd === 2) {
        // ignore for determinism
        void str
      }
      return 0
    },
    fd_read(_fd: number, _iovsPtr: number, _iovsLen: number, nreadPtr: number): number {
      new DataView(memory.buffer).setUint32(nreadPtr, 0, true)
      return 0
    },
    fd_seek(_fd: number, _ol: number, _oh: number, _whence: number, newoffsetPtr: number): number {
      const mem = new DataView(memory.buffer)
      mem.setUint32(newoffsetPtr, 0, true)
      mem.setUint32(newoffsetPtr + 4, 0, true)
      return 0
    },
    fd_close(): number {
      return 0
    },
    environ_sizes_get(countPtr: number, bufSizePtr: number): number {
      const mem = new DataView(memory.buffer)
      mem.setUint32(countPtr, 0, true)
      mem.setUint32(bufSizePtr, 0, true)
      return 0
    },
    environ_get(): number {
      return 0
    },
  }
}

export class ReplayHost {
  readonly module: WebAssembly.Module
  readonly memory: WebAssembly.Memory
  instance?: WebAssembly.Instance
  moduleSockets?: ModuleSockets
  manaUsed = 0
  manaLimit = Number.MAX_SAFE_INTEGER
  /** When true, next callSocketData hits `debugger;` then clears the flag. */
  breakBeforeSocketData = false
  /** Set by ReplayRuntime to the frame index before each frame runs. */
  traceFrameIndex = -1
  readonly traceLog: TraceLogEntry[] = []
  readonly localLog: TraceLocalEvent[] = []
  readonly globalLog: TraceGlobalEvent[] = []
  readonly memoryLog: TraceMemoryEvent[] = []
  readonly storeLog: TraceStoreEvent[] = []
  /** Keyed by locId. Read from live module memory inside handleTrace. */
  memoryPlan?: Map<number, MemoryPlanSite>
  private traceSeq = 0
  private onFlush: FlushHandler

  constructor(
    module: WebAssembly.Module,
    memory: WebAssembly.Memory,
    onFlush: FlushHandler
  ) {
    this.module = module
    this.memory = memory
    this.onFlush = onFlush
  }

  static async create(
    code: Uint8Array,
    memorySnapshot: Uint8Array,
    manaUsed: number,
    manaLimit: number,
    onFlush: FlushHandler,
    traceImport?: TraceImportNames,
    localImport?: TraceImportNames,
    globalImport?: TraceImportNames,
    memoryPlan?: Map<number, MemoryPlanSite>,
    storeImport?: TraceImportNames
  ): Promise<ReplayHost> {
    const wasmModule = await WebAssembly.compile(code as unknown as BufferSource)
    const requiredPages = Math.max(1, Math.ceil(memorySnapshot.length / 65536))
    const maxPages = Math.max(requiredPages, 2048)
    const memory = new WebAssembly.Memory({ initial: requiredPages, maximum: maxPages })
    const host = new ReplayHost(wasmModule, memory, onFlush)
    host.manaUsed = manaUsed
    host.manaLimit = manaLimit > 0 ? manaLimit : Number.MAX_SAFE_INTEGER
    host.memoryPlan = memoryPlan

    const imports: WebAssembly.Imports = {
      env: {
        memory,
        emscripten_notify_memory_growth: () => {},
      },
      waos: {
        waos_socket_flush: (socket: number) => host.handleFlush(socket),
        waos_socket_input_drain: (_socket: number) => {},
        waos_use_mana: (mana: number | bigint) => host.useMana(mana),
      },
    }
    if (traceImport) {
      const bucket = (imports[traceImport.module] ?? {}) as Record<string, Function>
      bucket[traceImport.name] = (locId: number) => host.handleTrace(locId)
      imports[traceImport.module] = bucket
    }
    if (localImport) {
      const bucket = (imports[localImport.module] ?? {}) as Record<string, Function>
      bucket[localImport.name] = (locId: number, localIndex: number, bits: bigint | number) => {
        host.handleTraceLocal(locId, localIndex, bits)
      }
      imports[localImport.module] = bucket
    }
    if (globalImport) {
      const bucket = (imports[globalImport.module] ?? {}) as Record<string, Function>
      bucket[globalImport.name] = (locId: number, globalIndex: number, bits: bigint | number) => {
        host.handleTraceGlobal(locId, globalIndex, bits)
      }
      imports[globalImport.module] = bucket
    }
    if (storeImport) {
      const bucket = (imports[storeImport.module] ?? {}) as Record<string, Function>
      bucket[storeImport.name] = (
        locId: number,
        addr: number,
        bits: bigint | number,
        size: number
      ) => {
        host.handleStore(locId, addr, bits, size)
      }
      imports[storeImport.module] = bucket
    }

    const moduleImports = WebAssembly.Module.imports(wasmModule)
    if (moduleImports.some((i) => i.module === 'wasi_snapshot_preview1')) {
      imports.wasi_snapshot_preview1 = wasiImports(memory) as unknown as WebAssembly.ModuleImports
    }

    host.instance = await WebAssembly.instantiate(wasmModule, imports)

    const init = host.instance.exports._initialize as (() => void) | undefined
    if (init) init()
    const start = host.instance.exports.start as (() => void) | undefined
    if (start) start()

    // Snapshot is post-start; restore after init so socket buffers match the recording.
    const view = new Uint8Array(memory.buffer)
    if (memorySnapshot.length > view.length) {
      throw new ReplayError(
        `snapshot larger than memory (${memorySnapshot.length} > ${view.length})`
      )
    }
    view.set(memorySnapshot, 0)

    host.moduleSockets = await ModuleSockets.fromInstance(host.instance, memory)
    return host
  }

  handleTrace(locId: number): void {
    const id = typeof locId === 'bigint' ? Number(locId) : locId
    const seq = this.traceSeq
    this.traceLog.push({
      seq,
      locId: id,
      manaUsed: this.manaUsed,
      frameIndex: this.traceFrameIndex,
    })
    this.traceSeq += 1
    this.capturePlannedMemory(id, seq)
  }

  handleTraceGlobal(locId: number | bigint, globalIndex: number | bigint, bits: bigint | number): void {
    this.globalLog.push({
      seq: this.traceSeq,
      frameIndex: this.traceFrameIndex,
      locId: typeof locId === 'bigint' ? Number(locId) : locId,
      globalIndex: typeof globalIndex === 'bigint' ? Number(globalIndex) : Number(globalIndex),
      bits: rawBits(bits),
    })
    this.traceSeq += 1
  }

  handleStore(
    locId: number | bigint,
    addr: number | bigint,
    bits: bigint | number,
    size: number | bigint
  ): void {
    const seq = this.traceSeq
    this.traceSeq += 1
    const id = typeof locId === 'bigint' ? Number(locId) : locId
    const address = typeof addr === 'bigint' ? Number(addr) : addr
    const width = typeof size === 'bigint' ? Number(size) : size
    if (!this.keepStore(id, address, seq)) return
    const packed = rawBits(bits)
    this.storeLog.push({
      seq,
      frameIndex: this.traceFrameIndex,
      locId: id,
      addr: address,
      size: width,
      bits: packed,
      follow: this.pointerFollow(id, address, seq, packed, width),
    })
  }

  /** Bytes at the pointer this store just wrote, when the slot is a planned pointer. */
  private pointerFollow(locId: number, addr: number, seq: number, bits: bigint, size: number): Uint8Array | undefined {
    if (size < 4) return undefined
    const site = this.memoryPlan?.get(locId)
    if (!site) return undefined
    const base = this.frameBase(site, seq)
    if (base === undefined) return undefined
    for (const variable of site.vars) {
      if (!variable.followBytes || variable.followBytes <= 0) continue
      const start = base + variable.offset
      if (addr < start || addr >= start + variable.byteSize) continue
      const pointee = Number(bits & 0xffffffffn)
      return this.readBytes(pointee, variable.followBytes)
    }
    return undefined
  }

  private readBytes(addr: number, size: number): Uint8Array | undefined {
    if (addr <= 0 || size <= 0) return undefined
    const memory = this.liveMemory()
    const view = new Uint8Array(memory.buffer)
    if (addr + size > view.length) return undefined
    return view.slice(addr, addr + size)
  }

  /**
   * A locId with a memory plan keeps a store only when it lands in a planned
   * variable or in the bytes that variable's pointer targets. A module with
   * no plan keeps every store.
   */
  private keepStore(locId: number, addr: number, seq: number): boolean {
    const site = this.memoryPlan?.get(locId)
    if (!site) return true
    const base = this.frameBase(site, seq)
    if (base === undefined) return false
    const memory = this.liveMemory()
    const view = new DataView(memory.buffer)
    const limit = memory.buffer.byteLength
    for (const variable of site.vars) {
      const start = base + variable.offset
      if (addr >= start && addr < start + variable.byteSize) return true
      if (!variable.followBytes || variable.followBytes <= 0 || variable.byteSize < 4) continue
      if (start < 0 || start + 4 > limit) continue
      const pointee = view.getUint32(start, true)
      if (pointee > 0 && addr >= pointee && addr < pointee + variable.followBytes) return true
    }
    return false
  }

  handleTraceLocal(locId: number | bigint, localIndex: number | bigint, bits: bigint | number): void {
    this.localLog.push({
      seq: this.traceSeq,
      frameIndex: this.traceFrameIndex,
      locId: typeof locId === 'bigint' ? Number(locId) : locId,
      localIndex: typeof localIndex === 'bigint' ? Number(localIndex) : Number(localIndex),
      bits: rawBits(bits),
    })
    this.traceSeq += 1
  }

  /** The module's linear memory. An export wins over the imported host buffer. */
  liveMemory(): WebAssembly.Memory {
    const exported = this.instance?.exports.memory
    if (exported instanceof WebAssembly.Memory) return exported
    return this.memory
  }

  private frameBase(site: MemoryPlanSite, seq: number): number | undefined {
    return frameBaseFromLogs(site, seq, this.traceFrameIndex, this.localLog, this.globalLog)
  }

  private capturePlannedMemory(locId: number, seq: number): void {
    const site = this.memoryPlan?.get(locId)
    if (!site || site.vars.length === 0) return
    const base = this.frameBase(site, seq)
    if (base === undefined) return
    const reads = readPlanBytes(this.liveMemory(), base, site.vars)
    for (const read of reads) {
      this.memoryLog.push({
        seq,
        frameIndex: this.traceFrameIndex,
        locId,
        offset: read.offset,
        bytes: read.bytes,
        follow: read.follow,
      })
    }
  }

  useMana(mana: number | bigint): void {
    // The gas import is i64, so replay receives a bigint.
    const amount = typeof mana === 'bigint' ? Number(mana) : mana
    this.manaUsed += amount
    if (this.manaUsed > this.manaLimit) {
      throw new ReplayError(`mana limit exceeded: used=${this.manaUsed} limit=${this.manaLimit}`)
    }
  }

  getSocket(socket: number): ModuleSocket | undefined {
    const sock = this.moduleSockets?.getSocket(socket)
    if (sock instanceof ModuleSocket) return sock
    return undefined
  }

  writeInput(socket: number, payload: Uint8Array): void {
    const sock = this.getSocket(socket)
    if (!sock) {
      throw new ReplayError(`socket ${socket} not open for Copy IN`)
    }
    if (payload.length === 0) return
    if (sock.inputBuffer.writableBytes() < payload.length) {
      throw new ReplayError(
        `socket ${socket} input lacks space for ${payload.length} bytes ` +
          `(writable=${sock.inputBuffer.writableBytes()})`
      )
    }
    const written = sock.inputBuffer.write(payload, payload.length)
    if (written !== payload.length) {
      throw new ReplayError(`short write on socket ${socket} input (${written}/${payload.length})`)
    }
  }

  callSocketData(socket: number): void {
    if (!this.instance) throw new ReplayError('host not instantiated')
    const fn = this.instance.exports.waos_socket_data as ((s: number) => void) | undefined
    if (!fn) throw new ReplayError('waos_socket_data not exported')
    if (this.breakBeforeSocketData) {
      this.breakBeforeSocketData = false
      // eslint-disable-next-line no-debugger
      debugger
    }
    fn(socket)
  }

  callSocketOutputDrain(socket: number): void {
    if (!this.instance) throw new ReplayError('host not instantiated')
    const fn = this.instance.exports.waos_socket_output_drain as ((s: number) => void) | undefined
    if (!fn) throw new ReplayError('waos_socket_output_drain not exported')
    fn(socket)
  }

  private handleFlush(socket: number): void {
    const sock = this.getSocket(socket)
    if (!sock) return
    const readable = sock.outputBuffer.readableBytes()
    if (readable <= 0) {
      this.onFlush(socket, new Uint8Array(0))
      return
    }
    const bytes = new Uint8Array(readable)
    sock.outputBuffer.read(bytes, readable)
    this.onFlush(socket, bytes)
  }
}

/** Latest frame-base address visible at seq, or undefined when it is not captured yet. */
export function frameBaseFromLogs(
  site: MemoryPlanSite,
  seq: number,
  frameIndex: number,
  localLog: TraceLocalEvent[],
  globalLog: TraceGlobalEvent[]
): number | undefined {
  if (site.frameBaseLocal !== undefined) {
    const allowed = new Set(site.locIds)
    for (let i = localLog.length - 1; i >= 0; i--) {
      const event = localLog[i]!
      if (event.seq > seq) continue
      if (event.frameIndex !== frameIndex) continue
      if (event.localIndex !== site.frameBaseLocal) continue
      if (!allowed.has(event.locId)) continue
      return Number(event.bits & 0xffffffffn)
    }
    return undefined
  }
  if (site.frameBaseGlobal !== undefined) {
    for (let i = globalLog.length - 1; i >= 0; i--) {
      const event = globalLog[i]!
      if (event.seq > seq) continue
      if (event.globalIndex !== site.frameBaseGlobal) continue
      return Number(event.bits & 0xffffffffn)
    }
  }
  return undefined
}

export interface PlanRead {
  offset: number
  bytes: Uint8Array
  follow?: Uint8Array
}

/** Copy planned variable bytes out of linear memory. Out-of-range slots are skipped. */
export function readPlanBytes(
  memory: WebAssembly.Memory,
  base: number,
  vars: MemoryPlanVar[]
): PlanRead[] {
  const view = new Uint8Array(memory.buffer)
  const reads: PlanRead[] = []
  for (const variable of vars) {
    const start = base + variable.offset
    if (!Number.isFinite(start) || variable.byteSize <= 0) continue
    if (start < 0 || start + variable.byteSize > view.length) continue
    const bytes = view.slice(start, start + variable.byteSize)
    let follow: Uint8Array | undefined
    if (variable.followBytes && variable.followBytes > 0 && bytes.length >= 4) {
      const addr = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(0, true)
      const end = addr + variable.followBytes
      if (addr > 0 && end <= view.length) follow = view.slice(addr, end)
    }
    reads.push({ offset: variable.offset, bytes, follow })
  }
  return reads
}
