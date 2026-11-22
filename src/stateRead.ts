import {
  CodecRegistry,
  FlatLocalCircularBufferReader,
  FlatSocketMessageChannel,
  LocalCircularBuffer,
  LocalSocket,
  RPC_REQUEST_TYPE,
  TypeKind,
  deserializeValueByType,
  ensureRpcCodecs,
  ensureRpcTypesInRegistry,
  isMemberRead,
  registerDynamicCodecs,
  registerMessageCodecs,
  type RegisteredMethod,
  type TypeRegistry,
} from '@daemonarium/rpc'
import type { DecodedFrame } from './types.js'
import { isDirectionIn, num } from './types.js'
import type { ReplayHost } from './host.js'

export interface StateRead {
  name: string
  value?: unknown
  error?: string
}

export interface StateMessageRef {
  socket: number
  direction: 'in' | 'out'
  frameIndices: number[]
}

/** Index a copy should seek to so the read sees the state after this message ran. */
export function stateIndexForMessage(
  frames: DecodedFrame[],
  message: StateMessageRef,
  liveIndex: number
): number | null {
  if (message.direction === 'out') return liveIndex
  if (message.frameIndices.length === 0) return null
  const last = Math.max(...message.frameIndices)
  for (let i = last; i < frames.length; i++) {
    const frame = frames[i]
    if (!frame || frame.typeName !== 'process_data_event') continue
    if (num(frame.header.socket) !== message.socket) continue
    if (!isDirectionIn(frame.header.direction)) continue
    return i + 1
  }
  return null
}

export function readAnnotatedMethods(registry: TypeRegistry): RegisteredMethod[] {
  const methods: RegisteredMethod[] = []
  for (const method of registry.getMethods()) {
    if (method.methodType.kind === TypeKind.Method) continue
    if ((method.methodType.members ?? []).length > 0) continue
    const member = method.ownerType.members?.find((item) => item.name === method.memberName)
    if (!member || !isMemberRead(member)) continue
    methods.push(method)
  }
  return methods
}

export function shortMethodName(memberName: string): string {
  const dot = memberName.lastIndexOf('.')
  return dot < 0 ? memberName : memberName.slice(dot + 1)
}

export function methodRequest(
  registry: TypeRegistry,
  method: RegisteredMethod,
  requestId: bigint
): Uint8Array {
  const codecs = new CodecRegistry()
  registerDynamicCodecs(codecs, registry)
  registerMessageCodecs(codecs, registry)
  ensureRpcCodecs(codecs, registry)
  const socket = new LocalSocket(0, {
    inputBufferSize: 65536,
    outputBufferSize: 65536,
    flushThreshold: 65536,
    dataEventThreshold: 0,
    drainEventThreshold: 65536,
    flags: 0,
  })
  const channel = new FlatSocketMessageChannel(socket, codecs)
  channel.registerMessageType(RPC_REQUEST_TYPE)
  const writer = channel.beginSend(RPC_REQUEST_TYPE, {
    request_id: requestId,
    function_id: BigInt(method.methodId),
  })
  writer.writeRest()
  channel.commitSend()
  const readable = socket.outputBuffer.readableBytes()
  const bytes = new Uint8Array(readable)
  socket.outputBuffer.read(bytes, readable)
  return bytes
}

export function decodeRpcReturn(
  bytes: Uint8Array,
  registry: TypeRegistry,
  method: RegisteredMethod
): unknown {
  ensureRpcTypesInRegistry(registry)
  const codecs = new CodecRegistry()
  registerDynamicCodecs(codecs, registry)
  registerMessageCodecs(codecs, registry)
  ensureRpcCodecs(codecs, registry)
  if (bytes.length < 4) throw new Error('empty response')
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  const msgLen = view.getUint32(0, true)
  if (4 + msgLen > bytes.length) throw new Error('truncated response')
  const slice = bytes.subarray(4, 4 + msgLen)
  const buffer = new LocalCircularBuffer(Math.max(slice.length + 64, 256))
  buffer.write(slice, slice.length)
  const reader = new FlatLocalCircularBufferReader(buffer, codecs)
  reader.setReadOffset(0)
  const typeIndex = reader.readU32()
  reader.readU32()
  const codec = codecs.messages.getByIndex(typeIndex)
  codec.deserialize(reader as never, () => {})
  reader.readRest()
  const sentinel = reader.readU32()
  if (sentinel !== 0) throw new Error(`flat codec: expected frame sentinel, got ${sentinel}`)
  if (codec.name === 'rpc_error') throw new Error('rpc error')
  if (codec.name !== 'rpc_response') throw new Error(`unexpected ${codec.name}`)
  const returnType = method.methodType.item
  if (!returnType || returnType.kind === TypeKind.Void) return undefined
  let value: unknown
  deserializeValueByType(reader as never, registry, returnType, (next) => {
    value = next
  })
  return value
}

export interface MemoryImage {
  bytes: Uint8Array
  manaUsed: number
}

export function captureMemory(host: ReplayHost): MemoryImage {
  const memory = host.liveMemory()
  return {
    bytes: new Uint8Array(memory.buffer.slice(0)),
    manaUsed: host.manaUsed,
  }
}

export function restoreMemory(host: ReplayHost, image: MemoryImage): void {
  const memory = host.liveMemory()
  new Uint8Array(memory.buffer).set(image.bytes)
  host.manaUsed = image.manaUsed
}

/**
 * Sockets this process serves, judged from copy order.
 * The first copy on a served socket arrives from the peer.
 * A client socket sends first; a later reply does not make it a state source.
 */
export function incomingServedSockets(
  copies: readonly { socket: number; incoming: boolean }[],
): number[] {
  const served = new Set<number>()
  const sent = new Set<number>()
  for (const copy of copies) {
    if (copy.incoming) {
      if (!sent.has(copy.socket)) served.add(copy.socket)
    } else {
      sent.add(copy.socket)
    }
  }
  return [...served]
}

/**
 * Sockets whose registry is this process's own API.
 * Socket 0 is the served object when it has a registry.
 * Any other socket counts only when the first copy on it arrived from the peer.
 * A client socket keeps the peer's types and is not a state source.
 */
export function servedStateSockets(
  sockets: readonly number[],
  incomingCopies: ReadonlySet<number>,
): number[] {
  return sockets.filter((socket) => socket === 0 || incomingCopies.has(socket))
}
