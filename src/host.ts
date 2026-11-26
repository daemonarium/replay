import {
  ModuleSockets,
  ModuleSocket,
} from '@daemonarium/rpc'
import { ReplayError, num } from './types.js'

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
  /** Characters or container elements after this store, when the slot is a libc++ container. */
  image?: Uint8Array
  /** The image stopped at the display cap. */
  truncated?: boolean
  /** Nested containers inside each element of image, in plan order. */
  elements?: ContainerNode[][]
}

/** One field the host may follow while expanding a variable. */
export interface ExpandField {
  offset: number
  size: number
  kind: 'scalar' | 'struct' | 'array' | 'pointer'
  /** Array length. Pointer and array children live in fields. */
  count?: number
  fields?: ExpandField[]
}

/** Bytes read at one address while expanding pointers. */
export interface FollowedBytes {
  addr: number
  bytes: Uint8Array
}

export type ContainerLayout = 'libcxx-string' | 'libcxx-vector' | 'libcxx-tree' | 'libcxx-hash'

/** A libc++ container sitting inside one element of another container. */
export interface NestedContainerPlan {
  /** Byte offset of the container object within the element. */
  offset: number
  byteSize: number
  layout: ContainerLayout
  /** Element width. Absent for strings. */
  elementSize?: number
  /** Map key width. Absent for set, string, and vector. */
  keySize?: number
  /** Byte offset of the map value within one element of this container. */
  valueOffset?: number
  /** Containers inside each element of this one. */
  children?: NestedContainerPlan[]
}

/** Image of one nested container, plus the same shape for its elements. */
export interface ContainerNode {
  image: Uint8Array
  truncated?: boolean
  /** One row per shown element. Each row is that element's nests, in plan order. */
  elements?: ContainerNode[][]
}

/** One memory variable to read when its trace point runs. */
export interface MemoryPlanVar {
  /** Byte offset from the frame base. Negative fbreg offsets are allowed. */
  offset: number
  byteSize: number
  /** When set, the dword at the address is a pointer and the value starts at pointer + indirect. */
  indirect?: number
  /** When set, this wasm local's value is the base instead of the site frame base. */
  baseLocal?: number
  /** When set, the variable is a pointer and this many bytes are read at its target. */
  followBytes?: number
  /** libc++ ABI 2 container. The object itself is byteSize bytes. */
  layout?: ContainerLayout
  /** Element width. Absent for strings. */
  elementSize?: number
  /** Map key width. Absent for set, string, and vector. */
  keySize?: number
  /** Pointer schema used when this variable is expanded. */
  expand?: ExpandField
  /** How far expand follows pointers and nested fields. */
  expandDepth?: number
  /** The schema describes one container element, not the container object. */
  expandElements?: boolean
  /** Containers found inside each element, down to the trace depth. */
  nests?: NestedContainerPlan[]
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
  /** Address of `bytes` in linear memory. */
  addr?: number
  /** Addend used when the slot is a pointer to the value. */
  indirect?: number
  /** Wasm local used as this read's base. Absent when the site frame base was used. */
  baseLocal?: number
  bytes: Uint8Array
  follow?: Uint8Array
  /** Characters or container elements decoded from the object. */
  image?: Uint8Array
  truncated?: boolean
  /** Taken at the next trace of this activation, after the line and its callees. */
  post?: boolean
  /** Pointees read because this variable was expanded. */
  followed?: FollowedBytes[]
  /** Addresses already seen, so a second pointer to them is a cycle. */
  cycles?: number[]
  /** Depth used for this expansion. */
  expandDepth?: number
  /** Nested containers inside each element of image, in plan order. */
  elements?: ContainerNode[][]
}

interface ContainerCursor {
  locId: number
  seq: number
  base: number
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
  /** When false, trace imports stay linked and every trace call is dropped. */
  recordTrace = true
  readonly traceLog: TraceLogEntry[] = []
  readonly localLog: TraceLocalEvent[] = []
  readonly globalLog: TraceGlobalEvent[] = []
  readonly memoryLog: TraceMemoryEvent[] = []
  readonly storeLog: TraceStoreEvent[] = []
  /** Keyed by locId. Read from live module memory inside handleTrace. */
  memoryPlan?: Map<number, MemoryPlanSite>
  private traceSeq = 0
  private containerFrame = Number.NaN
  /** Last trace of one function activation, so the next line can sample containers. */
  private containerOpen = new Map<string, ContainerCursor>()
  /** buffer_id -> immutable bytes restored from process_buffer_event. */
  readonly sharedBuffers = new Map<number, Uint8Array>()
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
    storeImport?: TraceImportNames,
    recordTrace = true
  ): Promise<ReplayHost> {
    const wasmModule = await WebAssembly.compile(code as unknown as BufferSource)
    const requiredPages = Math.max(1, Math.ceil(memorySnapshot.length / 65536))
    const maxPages = Math.max(requiredPages, 2048)
    const memory = new WebAssembly.Memory({ initial: requiredPages, maximum: maxPages })
    const host = new ReplayHost(wasmModule, memory, onFlush)
    host.recordTrace = recordTrace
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
        // The sender marks itself failed after an uncaught RPC error. Replay
        // has no kernel, so the import stays callable and does not stop the tape.
        waos_fault: (_ptr: number) => {},
        waos_use_mana: (mana: number | bigint) => host.useMana(mana),
        buffer_memcpy: (srcId: number, srcOffset: number, dest: number, bytes: number) =>
          host.bufferMemcpy(srcId, srcOffset, dest, bytes),
        buffer_len: (srcId: number) => host.bufferLen(srcId),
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
    if (!this.recordTrace) return
    const id = typeof locId === 'bigint' ? Number(locId) : locId
    const seq = this.traceSeq
    this.traceLog.push({
      seq,
      locId: id,
      manaUsed: this.manaUsed,
      frameIndex: this.traceFrameIndex,
    })
    this.traceSeq += 1
    this.captureContainerPost(id, seq)
    this.capturePlannedMemory(id, seq)
  }

  handleTraceGlobal(locId: number | bigint, globalIndex: number | bigint, bits: bigint | number): void {
    if (!this.recordTrace) return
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
    if (!this.recordTrace) return
    const seq = this.traceSeq
    this.traceSeq += 1
    const id = typeof locId === 'bigint' ? Number(locId) : locId
    const address = typeof addr === 'bigint' ? Number(addr) : addr
    const width = typeof size === 'bigint' ? Number(size) : size
    if (!this.keepStore(id, address, seq)) return
    const packed = rawBits(bits)
    const extra = this.storeExtra(id, address, seq, packed, width)
    this.storeLog.push({
      seq,
      frameIndex: this.traceFrameIndex,
      locId: id,
      addr: address,
      size: width,
      bits: packed,
      follow: extra?.follow,
      image: extra?.image,
      truncated: extra?.truncated,
      elements: extra?.elements,
    })
  }

  /** Pointee and container image for a store that just landed in live memory. */
  private storeExtra(
    locId: number,
    addr: number,
    seq: number,
    bits: bigint,
    size: number
  ): StorePlanExtra | undefined {
    const site = this.memoryPlan?.get(locId)
    if (!site) return undefined
    const base = this.frameBase(site, seq)
    if (base === undefined) return undefined
    return storePlanExtra(this.liveMemory(), base, site.vars, addr, bits, size)
  }

  /**
   * A locId with a memory plan keeps a store only when it lands in a planned
   * variable, that variable's pointer target, or a libc++ string/vector buffer.
   * A module with no plan keeps every store.
   */
  /** Address of the variable's bytes. An indirect slot is the pointer plus its addend. */
  private plannedAddress(site: MemoryPlanSite, variable: MemoryPlanVar, seq: number): number | undefined {
    const base = variable.baseLocal === undefined
      ? this.frameBase(site, seq)
      : frameBaseFromLogs(
        { ...site, frameBaseLocal: variable.baseLocal, frameBaseGlobal: undefined },
        seq,
        this.traceFrameIndex,
        this.localLog,
        this.globalLog,
      )
    if (base === undefined) return undefined
    let start = base + variable.offset
    if (variable.indirect !== undefined) {
      const memory = this.liveMemory()
      if (start < 0 || start + 4 > memory.buffer.byteLength) return undefined
      const ptr = new DataView(memory.buffer).getUint32(start, true)
      if (ptr === 0) return undefined
      start = ptr + variable.indirect
    }
    if (!Number.isFinite(start) || start < 0) return undefined
    return start
  }

  private keepStore(locId: number, addr: number, seq: number): boolean {
    const site = this.memoryPlan?.get(locId)
    if (!site) return true
    const memory = this.liveMemory()
    const bytes = new Uint8Array(memory.buffer)
    const view = new DataView(memory.buffer)
    const limit = memory.buffer.byteLength
    for (const variable of site.vars) {
      const start = this.plannedAddress(site, variable, seq)
      if (start === undefined) continue
      if (addr >= start && addr < start + variable.byteSize) return true
      if (variable.layout && start + variable.byteSize <= limit) {
        const span = containerSpan(bytes.subarray(start, start + variable.byteSize), variable.layout, variable.elementSize)
        if (span && addr >= span.addr && addr < span.addr + span.size) return true
      }
      if (!variable.followBytes || variable.followBytes <= 0 || variable.byteSize < 4) continue
      if (start + 4 > limit) continue
      const pointee = view.getUint32(start, true)
      if (pointee > 0 && addr >= pointee && addr < pointee + variable.followBytes) return true
    }
    return false
  }

  handleTraceLocal(locId: number | bigint, localIndex: number | bigint, bits: bigint | number): void {
    if (!this.recordTrace) return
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

  /** Re-read containers of the previous line in this activation. */
  private captureContainerPost(locId: number, seq: number): void {
    if (this.containerFrame !== this.traceFrameIndex) {
      this.containerOpen.clear()
      this.containerFrame = this.traceFrameIndex
    }
    const site = this.memoryPlan?.get(locId)
    if (!site) return
    const base = this.frameBase(site, seq)
    if (base === undefined) return
    const key = containerActivationKey(this.traceFrameIndex, site, base)
    const previous = this.containerOpen.get(key)
    this.containerOpen.set(key, { locId, seq, base })
    if (!previous) return
    for (const read of containerPostRead(this.liveMemory(), site, base)) {
      this.memoryLog.push({
        seq: previous.seq,
        frameIndex: this.traceFrameIndex,
        locId: previous.locId,
        offset: read.offset,
        ...(read.addr !== undefined ? { addr: read.addr } : {}),
        ...(read.indirect !== undefined ? { indirect: read.indirect } : {}),
        bytes: read.bytes,
        follow: read.follow,
        image: read.image,
        truncated: read.truncated,
        elements: read.elements,
        followed: read.followed,
        cycles: read.cycles,
        expandDepth: read.expandDepth,
        post: true,
      })
    }
  }

  private capturePlannedMemory(locId: number, seq: number): void {
    const site = this.memoryPlan?.get(locId)
    if (!site || site.vars.length === 0) return
    const groups = new Map<number | undefined, MemoryPlanVar[]>()
    for (const variable of site.vars) {
      const key = variable.baseLocal
      const list = groups.get(key) ?? []
      list.push(variable)
      groups.set(key, list)
    }
    for (const [key, vars] of groups) {
      const base = key === undefined
        ? this.frameBase(site, seq)
        : frameBaseFromLogs(
          { ...site, frameBaseLocal: key, frameBaseGlobal: undefined },
          seq,
          this.traceFrameIndex,
          this.localLog,
          this.globalLog,
        )
      if (base === undefined) continue
      for (const read of readPlanBytes(this.liveMemory(), base, vars)) {
        this.memoryLog.push({
          seq,
          frameIndex: this.traceFrameIndex,
          locId,
          offset: read.offset,
          ...(read.addr !== undefined ? { addr: read.addr } : {}),
          ...(read.indirect !== undefined ? { indirect: read.indirect } : {}),
          ...(key !== undefined ? { baseLocal: key } : {}),
          bytes: read.bytes,
          follow: read.follow,
          image: read.image,
          truncated: read.truncated,
          elements: read.elements,
          followed: read.followed,
          cycles: read.cycles,
          expandDepth: read.expandDepth,
        })
      }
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

  // create = 0, destroy = 1, borrow = 2, unborrow = 3.
  // Create and borrow carry the bytes. Destroy drops them. Unborrow does not:
  // the guest may already have copied, and a later memcpy in the same trace
  // still has to see the recorded bytes.
  applyBufferEvent(header: Record<string, unknown>, payload: Uint8Array): void {
    const id = num(header.buffer_id)
    const action = num(header.action)
    if (action === 1) {
      this.sharedBuffers.delete(id)
      return
    }
    if (action === 0 || action === 2) {
      const copy = new Uint8Array(payload.byteLength)
      copy.set(payload)
      this.sharedBuffers.set(id, copy)
    }
  }

  bufferLen(srcId: number): number {
    const entry = this.sharedBuffers.get(srcId >>> 0)
    if (!entry) {
      throw new ReplayError(`buffer_len: unknown buffer ${srcId}`)
    }
    return entry.length
  }

  bufferMemcpy(srcId: number, srcOffset: number, dest: number, bytes: number): number {
    const id = srcId >>> 0
    const offset = srcOffset >>> 0
    const dst = dest >>> 0
    const n = bytes >>> 0
    const entry = this.sharedBuffers.get(id)
    if (!entry) {
      throw new ReplayError(`buffer_memcpy: unknown buffer ${id}`)
    }
    if (offset > entry.length || n > entry.length - offset) {
      throw new ReplayError(`buffer_memcpy: range ${offset}+${n} outside buffer ${id}`)
    }
    const heap = new Uint8Array(this.memory.buffer)
    if (dst > heap.length || n > heap.length - dst) {
      throw new ReplayError(`buffer_memcpy: dest ${dst}+${n} outside linear memory`)
    }
    if (n > 0) {
      this.useMana(n)
      heap.set(entry.subarray(offset, offset + n), dst)
    }
    return 0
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
  /** Address of `bytes` in linear memory. */
  addr?: number
  /** Addend used when the slot is a pointer to the value. */
  indirect?: number
  bytes: Uint8Array
  follow?: Uint8Array
  image?: Uint8Array
  truncated?: boolean
  /** Nested containers inside each element of image, in plan order. */
  elements?: ContainerNode[][]
  followed?: FollowedBytes[]
  cycles?: number[]
  expandDepth?: number
}

export interface StorePlanExtra {
  follow?: Uint8Array
  image?: Uint8Array
  truncated?: boolean
  /** Nested containers inside each element of image, in plan order. */
  elements?: ContainerNode[][]
}

const STRING_LIMIT = 64
const VECTOR_LIMIT = 16
const ASSOC_LIMIT = 16
const EXPAND_NODE_LIMIT = 32
const BUFFER_LIMIT = 1_048_576
const TREE_VALUE_OFFSET = 16
const HASH_VALUE_OFFSET = 8
const HASH_FIRST_OFFSET = 8
const HASH_SIZE_OFFSET = 12
const TREE_SENTINEL_OFFSET = 4

function readU32At(bytes: Uint8Array, offset: number): number {
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(offset, true)
}

function copyLimited(
  memory: Uint8Array,
  addr: number,
  size: number,
  limit: number
): { image: Uint8Array; truncated: boolean } {
  if (addr <= 0 || size <= 0 || size > BUFFER_LIMIT) return { image: new Uint8Array(), truncated: false }
  const shown = Math.min(size, limit)
  if (addr + shown > memory.length) return { image: new Uint8Array(), truncated: false }
  return { image: memory.slice(addr, addr + shown), truncated: size > limit }
}

/**
 * Heap span of a libc++ ABI 2 string or vector. Short strings keep their
 * characters in the object, so they have no span. A wild size is ignored.
 */
export function containerSpan(
  objectBytes: Uint8Array,
  layout: ContainerLayout,
  elementSize?: number
): { addr: number; size: number } | undefined {
  if (layout === 'libcxx-tree' || layout === 'libcxx-hash') return undefined
  if (objectBytes.length < 12) return undefined
  if (layout === 'libcxx-string') {
    if ((objectBytes[11]! & 0x80) === 0) return undefined
    const addr = readU32At(objectBytes, 0)
    const size = readU32At(objectBytes, 4)
    if (addr <= 0 || size <= 0 || size > BUFFER_LIMIT) return undefined
    return { addr, size }
  }
  const elem = elementSize ?? 0
  if (elem <= 0) return undefined
  const begin = readU32At(objectBytes, 0)
  const end = readU32At(objectBytes, 4)
  if (begin <= 0 || end <= begin) return undefined
  const size = end - begin
  if (size > BUFFER_LIMIT) return undefined
  return { addr: begin, size }
}

function readPtr(memory: Uint8Array, addr: number): number {
  if (addr < 0 || addr + 4 > memory.length) return 0
  return new DataView(memory.buffer, memory.byteOffset, memory.byteLength).getUint32(addr, true)
}

function concatBytes(parts: Uint8Array[]): Uint8Array {
  const size = parts.reduce((sum, part) => sum + part.length, 0)
  const out = new Uint8Array(size)
  let cursor = 0
  for (const part of parts) {
    out.set(part, cursor)
    cursor += part.length
  }
  return out
}

/** Next inorder node. The sentinel is the tree's end node, not an element. */
function treeSuccessor(memory: Uint8Array, node: number, sentinel: number): number {
  const right = readPtr(memory, node + 4)
  if (right > 0 && right !== sentinel) {
    let cursor = right
    const guard = new Set<number>()
    while (cursor > 0 && cursor !== sentinel && !guard.has(cursor)) {
      guard.add(cursor)
      if (guard.size > ASSOC_LIMIT * 4) return 0
      const left = readPtr(memory, cursor)
      if (left <= 0 || left === sentinel) return cursor
      cursor = left
    }
    return 0
  }
  let cursor = node
  const guard = new Set<number>()
  while (cursor > 0 && !guard.has(cursor)) {
    guard.add(cursor)
    if (guard.size > ASSOC_LIMIT * 4) return 0
    const parent = readPtr(memory, cursor + 8)
    if (parent <= 0 || parent === sentinel) return sentinel
    if (readPtr(memory, parent) === cursor) return parent
    cursor = parent
  }
  return 0
}

function assocValues(
  memory: Uint8Array,
  elementSize: number,
  count: number,
  first: number,
  nextOf: (node: number) => number,
  valueOffset: number,
  stop: number
): { image: Uint8Array; truncated: boolean; addrs: number[] } {
  if (count <= 0 || count > BUFFER_LIMIT || elementSize <= 0 || first <= 0 || first === stop) {
    return { image: new Uint8Array(), truncated: false, addrs: [] }
  }
  const parts: Uint8Array[] = []
  const addrs: number[] = []
  const seen = new Set<number>()
  let node = first
  const shown = Math.min(count, ASSOC_LIMIT)
  while (node > 0 && node !== stop && parts.length < shown) {
    if (seen.has(node)) break
    seen.add(node)
    const valueAt = node + valueOffset
    if (valueAt < 0 || valueAt + elementSize > memory.length) break
    parts.push(memory.slice(valueAt, valueAt + elementSize))
    addrs.push(valueAt)
    node = nextOf(node)
  }
  return { image: concatBytes(parts), truncated: count > ASSOC_LIMIT, addrs }
}

interface ContainerImage {
  image: Uint8Array
  truncated: boolean
  addrs: number[]
  elements?: ContainerNode[][]
}

/**
 * Read each nest out of the elements just copied. A string has no element
 * nests; its own image is the characters.
 */
function attachNests(
  memory: Uint8Array,
  decoded: ContainerImage,
  elementSize: number,
  nests?: NestedContainerPlan[]
): ContainerImage {
  if (!nests || nests.length === 0 || decoded.addrs.length === 0 || elementSize <= 0) return decoded
  const elements: ContainerNode[][] = []
  for (let index = 0; index < decoded.addrs.length; index++) {
    const start = index * elementSize
    const element = decoded.image.subarray(start, start + elementSize)
    const row: ContainerNode[] = []
    for (const nest of nests) {
      const object = element.subarray(nest.offset, nest.offset + nest.byteSize)
      const inner = containerImage(
        memory,
        object,
        nest.layout,
        nest.elementSize,
        decoded.addrs[index]! + nest.offset,
        nest.children
      )
      const node: ContainerNode = { image: inner.image }
      if (inner.truncated) node.truncated = true
      if (inner.elements) node.elements = inner.elements
      row.push(node)
    }
    elements.push(row)
  }
  return { ...decoded, elements }
}

/** Characters or elements of one libc++ ABI 2 object. Empty when the pointer is unusable. */
export function containerImage(
  memory: Uint8Array,
  objectBytes: Uint8Array,
  layout: ContainerLayout,
  elementSize?: number,
  objectAddr = 0,
  nests?: NestedContainerPlan[]
): ContainerImage {
  const empty = { image: new Uint8Array(), truncated: false, addrs: [] as number[] }
  if (layout === 'libcxx-string') {
    if (objectBytes.length < 12) return empty
    const long = (objectBytes[11]! & 0x80) !== 0
    if (!long) {
      const size = objectBytes[11]! & 0x7f
      const shown = Math.min(size, 11, STRING_LIMIT)
      return { image: objectBytes.slice(0, shown), truncated: size > STRING_LIMIT, addrs: [] }
    }
    const copied = copyLimited(memory, readU32At(objectBytes, 0), readU32At(objectBytes, 4), STRING_LIMIT)
    return { image: copied.image, truncated: copied.truncated, addrs: [] }
  }
  const elem = elementSize ?? 0
  if (elem <= 0) return empty
  if (layout === 'libcxx-vector') {
    if (objectBytes.length < 12) return empty
    const begin = readU32At(objectBytes, 0)
    const end = readU32At(objectBytes, 4)
    if (begin <= 0 || end < begin || (end - begin) % elem !== 0) return empty
    const count = (end - begin) / elem
    const shown = Math.min(count, VECTOR_LIMIT)
    const copied = copyLimited(memory, begin, shown * elem, shown * elem)
    const addrs: number[] = []
    for (let index = 0; index < copied.image.length / elem; index++) addrs.push(begin + index * elem)
    return attachNests(memory, { image: copied.image, truncated: count > VECTOR_LIMIT, addrs }, elem, nests)
  }
  if (layout === 'libcxx-tree') {
    if (objectBytes.length < 12 || objectAddr <= 0) return empty
    const sentinel = objectAddr + TREE_SENTINEL_OFFSET
    return attachNests(memory, assocValues(
      memory,
      elem,
      readU32At(objectBytes, 8),
      readU32At(objectBytes, 0),
      (node) => treeSuccessor(memory, node, sentinel),
      TREE_VALUE_OFFSET,
      sentinel
    ), elem, nests)
  }
  if (objectBytes.length < 20) return empty
  return attachNests(memory, assocValues(
    memory,
    elem,
    readU32At(objectBytes, HASH_SIZE_OFFSET),
    readU32At(objectBytes, HASH_FIRST_OFFSET),
    (node) => readPtr(memory, node),
    HASH_VALUE_OFFSET,
    0
  ), elem, nests)
}

export interface ExpandWalk {
  followed: FollowedBytes[]
  cycles: number[]
}

/**
 * Follow pointers in one value. A repeated address is recorded as a cycle
 * and is not read again. depth 0 keeps the object's own bytes and stops.
 */
export function expandWalk(
  memory: Uint8Array,
  addr: number,
  bytes: Uint8Array,
  schema: ExpandField,
  depth: number,
  shared?: { followed: FollowedBytes[]; cycles: number[]; visited: Set<number> }
): ExpandWalk {
  const followed = shared?.followed ?? []
  const cycles = shared?.cycles ?? []
  const visited = shared?.visited ?? new Set<number>()
  if (schema.kind !== 'pointer' && addr > 0) visited.add(addr)
  walk(addr, bytes, schema, depth)
  return { followed, cycles }

  function walk(base: number, value: Uint8Array, field: ExpandField, remaining: number): void {
    if (remaining <= 0 || !field.fields || field.fields.length === 0) return
    if (field.kind === 'pointer') {
      follow(value, field, remaining)
      return
    }
    if (field.kind === 'array') {
      const element = field.fields[0]
      if (!element || element.size <= 0) return
      const count = Math.min(field.count ?? 0, VECTOR_LIMIT)
      for (let index = 0; index < count; index++) {
        const start = index * element.size
        walk(base + start, value.subarray(start, start + element.size), element, remaining - 1)
      }
      return
    }
    if (field.kind !== 'struct') return
    for (const child of field.fields) {
      const start = child.offset
      const slice = value.subarray(start, start + Math.max(child.size, 0))
      if (child.kind === 'pointer') follow(slice, child, remaining)
      else if (child.kind === 'struct' || child.kind === 'array') walk(base + start, slice, child, remaining - 1)
    }
  }

  function follow(pointer: Uint8Array, field: ExpandField, remaining: number): void {
    if (remaining <= 0 || pointer.length < 4) return
    const target = readU32At(pointer, 0)
    if (target <= 0) return
    if (visited.has(target)) {
      cycles.push(target)
      return
    }
    if (followed.length >= EXPAND_NODE_LIMIT) return
    const pointee = field.fields?.[0]
    const size = pointee?.size ?? 0
    if (!pointee || size <= 0 || target + size > memory.length) return
    visited.add(target)
    const copied = memory.slice(target, target + size)
    followed.push({ addr: target, bytes: copied })
    walk(target, copied, pointee, remaining - 1)
  }
}

export function containerActivationKey(frameIndex: number, site: MemoryPlanSite, base: number): string {
  return `${frameIndex}:${site.locIds[0] ?? 0}:${base}`
}

/** Container slots only, read after the previous line of this activation has finished. */
export function containerPostRead(
  memory: WebAssembly.Memory,
  site: MemoryPlanSite,
  base: number
): PlanRead[] {
  const vars = site.vars.filter((variable) => variable.layout && variable.baseLocal === undefined)
  if (vars.length === 0) return []
  return readPlanBytes(memory, base, vars)
}

/** Pointee bytes and the container image for a store that just updated live memory. */
export function storePlanExtra(
  memory: WebAssembly.Memory,
  base: number,
  vars: MemoryPlanVar[],
  addr: number,
  bits: bigint,
  size: number
): StorePlanExtra {
  const view = new Uint8Array(memory.buffer)
  let follow: Uint8Array | undefined
  let image: Uint8Array | undefined
  let truncated = false
  let elements: ContainerNode[][] | undefined
  for (const variable of vars) {
    const start = base + variable.offset
    if (!Number.isFinite(start)) continue
    if (
      follow === undefined
      && variable.followBytes
      && variable.followBytes > 0
      && size >= 4
      && addr >= start
      && addr < start + variable.byteSize
    ) {
      const pointee = Number(bits & 0xffffffffn)
      const end = pointee + variable.followBytes
      if (pointee > 0 && end <= view.length) follow = view.slice(pointee, end)
    }
    if (!variable.layout || start < 0 || start + variable.byteSize > view.length) continue
    const object = view.slice(start, start + variable.byteSize)
    const inObject = addr >= start && addr < start + variable.byteSize
    const span = containerSpan(object, variable.layout, variable.elementSize)
    const inBuffer = !!span && addr >= span.addr && addr < span.addr + span.size
    if (!inObject && !inBuffer) continue
    const decoded = containerImage(view, object, variable.layout, variable.elementSize, start, variable.nests)
    image = decoded.image
    truncated = decoded.truncated
    elements = decoded.elements
  }
  return { follow, image, truncated: truncated ? true : undefined, elements }
}

function expandedRead(
  memory: Uint8Array,
  addr: number,
  bytes: Uint8Array,
  variable: MemoryPlanVar,
  elementAddrs: number[]
): { followed?: FollowedBytes[]; cycles?: number[]; expandDepth?: number } {
  if (!variable.expand || !variable.expandDepth || variable.expandDepth <= 0) return {}
  const followed: FollowedBytes[] = []
  const cycles: number[] = []
  const shared = { followed, cycles, visited: new Set<number>() }
  if (variable.expandElements) {
    const size = variable.expand.size
    for (const element of elementAddrs) {
      if (followed.length >= EXPAND_NODE_LIMIT) break
      if (element < 0 || element + size > memory.length) continue
      expandWalk(
        memory,
        element,
        memory.slice(element, element + size),
        variable.expand,
        variable.expandDepth,
        shared
      )
    }
  } else {
    expandWalk(memory, addr, bytes, variable.expand, variable.expandDepth, shared)
  }
  return {
    followed: followed.length > 0 ? followed : undefined,
    cycles: cycles.length > 0 ? cycles : undefined,
    expandDepth: variable.expandDepth,
  }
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
    const slot = base + variable.offset
    if (!Number.isFinite(slot) || variable.byteSize <= 0) continue
    let start = slot
    if (variable.indirect !== undefined) {
      if (slot < 0 || slot + 4 > view.length) continue
      const ptr = new DataView(view.buffer, view.byteOffset + slot, 4).getUint32(0, true)
      if (ptr === 0) continue
      start = ptr + variable.indirect
    }
    if (start < 0 || start + variable.byteSize > view.length) continue
    const bytes = view.slice(start, start + variable.byteSize)
    let follow: Uint8Array | undefined
    if (variable.followBytes && variable.followBytes > 0 && bytes.length >= 4) {
      const addr = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(0, true)
      const end = addr + variable.followBytes
      if (addr > 0 && end <= view.length) follow = view.slice(addr, end)
    }
    let image: Uint8Array | undefined
    let truncated: boolean | undefined
    let elements: ContainerNode[][] | undefined
    let elementAddrs: number[] = []
    if (variable.layout) {
      const decoded = containerImage(view, bytes, variable.layout, variable.elementSize, start, variable.nests)
      image = decoded.image
      truncated = decoded.truncated ? true : undefined
      elements = decoded.elements
      elementAddrs = decoded.addrs
    }
    const expanded = expandedRead(view, start, bytes, variable, elementAddrs)
    reads.push({
      offset: variable.offset,
      addr: start,
      ...(variable.indirect !== undefined ? { indirect: variable.indirect } : {}),
      bytes,
      follow,
      image,
      truncated,
      elements,
      followed: expanded.followed,
      cycles: expanded.cycles,
      expandDepth: expanded.expandDepth,
    })
  }
  return reads
}
