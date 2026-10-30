import {
  CodecRegistry,
  Reader,
  TypeDescription,
  TypeKind,
  TypeRegistry,
  deserializeValueByType,
} from '@daemonarium/rpc'

export interface TraceLocEntry {
  locId: number
  functionName: string
  blockName: string
  instructionOffset: number
  file: string
  line: number
  column: number
}

export interface TraceLocMap {
  entries: TraceLocEntry[]
}

const SECTION_NAME = 'waos_trace_loc'

function readLeb(bytes: Uint8Array, offset: number): { value: number; next: number } {
  let result = 0
  let shift = 0
  let next = offset
  while (next < bytes.length && shift <= 28) {
    const byte = bytes[next]!
    next += 1
    result |= (byte & 0x7f) << shift
    if ((byte & 0x80) === 0) return { value: result >>> 0, next }
    shift += 7
  }
  throw new Error('truncated wasm integer')
}

/** Payload of a named custom section, or undefined when the section is absent. */
export function customSection(bytes: Uint8Array, name: string): Uint8Array | undefined {
  if (bytes.length < 8 || bytes[0] !== 0 || bytes[1] !== 0x61 || bytes[2] !== 0x73 || bytes[3] !== 0x6d) {
    return undefined
  }
  let offset = 8
  while (offset < bytes.length) {
    const id = bytes[offset]!
    offset += 1
    const size = readLeb(bytes, offset)
    offset = size.next
    const payloadEnd = offset + size.value
    if (payloadEnd > bytes.length) return undefined
    if (id === 0) {
      const nameLen = readLeb(bytes, offset)
      const nameEnd = nameLen.next + nameLen.value
      if (nameEnd > payloadEnd) return undefined
      const sectionName = new TextDecoder().decode(bytes.subarray(nameLen.next, nameEnd))
      if (sectionName === name) return bytes.subarray(nameEnd, payloadEnd)
    }
    offset = payloadEnd
  }
  return undefined
}

function traceLocRegistry(): { registry: TypeRegistry; mapType: TypeDescription } {
  const registry = new TypeRegistry()
  const u32 = registry.getTypeByName('uint32')
  const string_ = registry.getTypeByName('string')
  if (!u32 || !string_) throw new Error('trace loc registry is missing primitives')
  const entry = TypeDescription.create({
    name: 'trace_loc_entry',
    kind: TypeKind.Object,
    members: [
      { name: 'locId', type: u32, annotations: [] },
      { name: 'functionName', type: string_, annotations: [] },
      { name: 'blockName', type: string_, annotations: [] },
      { name: 'instructionOffset', type: u32, annotations: [] },
      { name: 'file', type: string_, annotations: [] },
      { name: 'line', type: u32, annotations: [] },
      { name: 'column', type: u32, annotations: [] },
    ],
  })
  const list = TypeDescription.create({
    name: 'trace_loc_entry_list',
    kind: TypeKind.Array,
    item: entry,
  })
  const mapType = TypeDescription.create({
    name: 'trace_loc_map',
    kind: TypeKind.Object,
    members: [{ name: 'entries', type: list, annotations: [] }],
  })
  registry.registerType(entry)
  registry.registerType(list)
  registry.registerType(mapType)
  return { registry, mapType }
}

function asEntry(value: unknown): TraceLocEntry {
  const row = value as Record<string, unknown>
  return {
    locId: Number(row.locId),
    functionName: String(row.functionName ?? ''),
    blockName: String(row.blockName ?? ''),
    instructionOffset: Number(row.instructionOffset),
    file: String(row.file ?? ''),
    line: Number(row.line ?? 0),
    column: Number(row.column ?? 0),
  }
}

/**
 * Read the waos_trace_loc custom section. Absent when the module was not
 * traced. The bytes are the compressed trace_loc_map value, same layout the
 * C++ serializer writes.
 */
export function readTraceLocMap(wasmBytes: Uint8Array): TraceLocMap | undefined {
  const payload = customSection(wasmBytes, SECTION_NAME)
  if (!payload) return undefined
  const { registry, mapType } = traceLocRegistry()
  const reader = new Reader(payload, new CodecRegistry())
  let decoded: unknown
  deserializeValueByType(reader, registry, mapType, (value) => {
    decoded = value
  })
  const entries = (decoded as { entries?: unknown[] } | undefined)?.entries ?? []
  return { entries: entries.map(asEntry) }
}
