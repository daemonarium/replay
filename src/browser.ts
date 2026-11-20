/**
 * Browser-safe barrel — do not import load.ts (Node fs) from Vue / Vite client.
 */
export type {
  RecordingDump,
  RecordingBundle,
  DecodedFrame,
  FrameClass,
  TopologyBinding,
  SessionMetaView,
  SnapshotMetaView,
  BindingsSnapshotView,
} from './types.js'
export { ReplayError, registryKey, num } from './types.js'
export {
  parseMonitorFrames,
  encodeMonitorFrame,
  classifyFrame,
  createMonitorCodecs,
} from './frames.js'
export {
  buildDumpFromSessionFiles,
  loadWaosrec,
  loadRecordingBundle,
  waosrecVersion,
  loadTypeRegistryFromBytes,
  deserializeTypedBytes,
  type SessionFileMap,
} from './sessionFiles.js'
export { ReplayHost } from './host.js'
export { ReplayRuntime, type ReplayState, type StateRead } from './runtime.js'
export { stateIndexForMessage, type StateMessageRef } from './stateRead.js'
export {
  resolveDataFrameIndex,
  formatPreviewValue,
} from './debugReplay.js'
export { installReplayDevtools, type ReplayDevtools } from './devtools.js'
export {
  decodeSocketPayload,
  decodeSocketPayloadWithRegistryBytes,
  resolveRegistryBytes,
  resolveConnectionDataFormat,
  peekRegistryDataFormat,
  type DecodedSocketMessage,
  type DecodeSocketResult,
} from './decode.js'
export {
  buildMessageStream,
  extractCompleteMessages,
  messageAtEventIndex,
  nextMessage,
  steppableMessages,
  type StreamMessage,
  type StreamDirection,
  type MessageByteSpan,
} from './messageStream.js'
export {
  enrichRpcMessages,
  findPairedMessage,
  type EnrichedStreamMessage,
  type RpcEnrichment,
  type RpcCallArg,
} from './rpcEnrich.js'
