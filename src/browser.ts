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
export { ReplayHost, frameBaseFromLogs, containerSpan } from './host.js'
export type {
  ExpandField,
  MemoryPlanSite,
  MemoryPlanVar,
  NestedContainerPlan,
  ContainerNode,
  TraceLogEntry,
  TraceLocalEvent,
  TraceGlobalEvent,
  TraceStoreEvent,
  TraceMemoryEvent,
} from './host.js'
export { ReplayRuntime, type ReplayState, type ReplayOptions, type StateRead } from './runtime.js'
export {
  customSection,
  readTraceLocMap,
  readTraceLocalMap,
  readTraceGlobalMap,
} from './traceLocMap.js'
export type {
  TraceLocMap,
  TraceLocEntry,
  TraceLocalSlot,
  TraceLocalMap,
  TraceGlobalSlot,
  TraceGlobalMap,
} from './traceLocMap.js'
export { stateIndexForMessage, incomingServedSockets, servedStateSockets, readAnnotatedMethods, shortMethodName, type StateMessageRef } from './stateRead.js'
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
export {
  causeFrameIndex,
  linkBoards,
  linkForMessage,
  linkRecordingMessages,
  traceIndexForMessage,
  type LinkBoard,
  type LinkBoardRow,
  type LinkCell,
  type LinkSide,
  type MessageEndpoint,
  type MessageLink,
} from './messageLink.js'
export {
  assignTurnRanks,
  buildProcessTimeline,
  layoutMessageRows,
  layoutTurnEnds,
  segmentRows,
  timelineLead,
  timelineGuides,
  timelineSegments,
  turnSegment,
  type ProcessTimeline,
  type TimelineArrow,
  type TimelineLane,
  type TimelineMessage,
  type TimelineMessageRow,
  type TimelineSegment,
  type TimelineSegmentEnd,
  type TimelineTurn,
  type TurnEnds,
} from './timeline.js'
export { timelineGraph, type GraphArrow, type GraphArrowSource, type GraphLane, type GraphLayout, type GraphLine, type RowBox, type TimelineGraph, type TimelineGraphInput } from './timelineGraph.js'
