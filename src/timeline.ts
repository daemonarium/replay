import type { DecodedFrame, RecordingDump } from './types.js'
import { parseMonitorFrames } from './frames.js'
import type { StreamDirection, StreamMessage } from './messageStream.js'
import { stateIndexForMessage } from './stateRead.js'
import { causeFrameIndex, type MessageLink } from './messageLink.js'

export interface TimelineMessage {
  recordingIndex: number
  messageId: number
  direction: StreamDirection
  socket: number
  timeMs: bigint
  seq: number
}

export interface TimelineTurn {
  id: string
  recordingIndex: number
  frameIndex: number
  messages: TimelineMessage[]
}

export interface TimelineLane {
  recordingIndex: number
  processId: number
  name: string
  turns: TimelineTurn[]
}

export interface TimelineArrow {
  id: string
  fromRecording: number
  fromTurn: string
  toRecording: number
  toTurn: string
  producerMessageId: number
  consumerMessageId: number
}

export interface ProcessTimeline {
  lanes: TimelineLane[]
  arrows: TimelineArrow[]
}

function turnId(recordingIndex: number, frameIndex: number): string {
  return `${recordingIndex}:${frameIndex}`
}

function deliveryFrame(frames: ReturnType<typeof parseMonitorFrames>, message: StreamMessage): number | null {
  if (message.direction !== 'in') return null
  const at = stateIndexForMessage(frames, message, frames.length)
  if (at === null || at <= 0) return null
  return at - 1
}

function hang(turn: TimelineTurn, message: TimelineMessage) {
  if (turn.messages.some((item) => item.messageId === message.messageId && item.recordingIndex === message.recordingIndex)) {
    return
  }
  turn.messages.push(message)
}

function stampNumber(value: unknown): bigint {
  if (typeof value === 'bigint') return value
  if (typeof value === 'number' && Number.isFinite(value)) return BigInt(value)
  return 0n
}

/** Stamp of the message's earliest copy. Missing stamps sort as zero. */
function messageStamp(frames: DecodedFrame[], message: StreamMessage | undefined): { timeMs: bigint, seq: number } {
  if (!message || message.frameIndices.length === 0) return { timeMs: 0n, seq: 0 }
  const index = Math.min(...message.frameIndices)
  const header = frames[index]?.header
  return {
    timeMs: stampNumber(header?.time_ms),
    seq: Number(header?.seq ?? 0),
  }
}

/** One lane per recording. A node is a data or drain turn. An arrow is one linked frame. */
export function buildProcessTimeline(
  recordings: RecordingDump[],
  streams: StreamMessage[][],
  links: MessageLink[]
): ProcessTimeline {
  if (recordings.length !== streams.length) {
    throw new Error(`recordings (${recordings.length}) and streams (${streams.length}) differ`)
  }
  const frames = recordings.map((dump) => parseMonitorFrames(dump.events))
  const lanes: TimelineLane[] = recordings.map((dump, recordingIndex) => {
    const turns: TimelineTurn[] = []
    frames[recordingIndex]!.forEach((frame, frameIndex) => {
      if (frame.typeName !== 'process_data_event' && frame.typeName !== 'process_drain_event') return
      turns.push({
        id: turnId(recordingIndex, frameIndex),
        recordingIndex,
        frameIndex,
        messages: [],
      })
    })
    return {
      recordingIndex,
      processId: dump.session.processId,
      name: dump.session.name,
      turns,
    }
  })
  const byId = new Map<string, TimelineTurn>()
  for (const lane of lanes) {
    for (const turn of lane.turns) byId.set(turn.id, turn)
  }

  const arrows: TimelineArrow[] = []
  for (const link of links) {
    const cause = link.causeFrame
    const consumerMessage = streams[link.consumer.recordingIndex]?.find((item) => item.id === link.consumer.messageId)
    const delivery = consumerMessage ? deliveryFrame(frames[link.consumer.recordingIndex]!, consumerMessage) : null
    const from = cause === null ? undefined : byId.get(turnId(link.producer.recordingIndex, cause))
    const to = delivery === null ? undefined : byId.get(turnId(link.consumer.recordingIndex, delivery))
    const producerMessage = streams[link.producer.recordingIndex]?.find((item) => item.id === link.producer.messageId)
    const producerStamp = messageStamp(frames[link.producer.recordingIndex]!, producerMessage)
    if (from) {
      hang(from, {
        recordingIndex: link.producer.recordingIndex,
        messageId: link.producer.messageId,
        direction: 'out',
        socket: link.producer.socket,
        timeMs: producerStamp.timeMs,
        seq: producerStamp.seq,
      })
    }
    if (to && consumerMessage) {
      const consumerStamp = messageStamp(frames[link.consumer.recordingIndex]!, consumerMessage)
      hang(to, {
        recordingIndex: link.consumer.recordingIndex,
        messageId: link.consumer.messageId,
        direction: 'in',
        socket: link.consumer.socket,
        timeMs: consumerStamp.timeMs,
        seq: consumerStamp.seq,
      })
    }
    if (!from || !to) continue
    arrows.push({
      id: `${from.id}->${to.id}:${link.producer.messageId}`,
      fromRecording: from.recordingIndex,
      fromTurn: from.id,
      toRecording: to.recordingIndex,
      toTurn: to.id,
      producerMessageId: link.producer.messageId,
      consumerMessageId: link.consumer.messageId,
    })
  }

  // A message with no peer in the package still belongs on its own data or drain turn.
  streams.forEach((messages, recordingIndex) => {
    const laneFrames = frames[recordingIndex]!
    for (const message of messages) {
      const anchor = message.direction === 'in'
        ? deliveryFrame(laneFrames, message)
        : causeFrameIndex(laneFrames, message)
      if (anchor === null) continue
      const turn = byId.get(turnId(recordingIndex, anchor))
      if (!turn) continue
      const stamp = messageStamp(laneFrames, message)
      hang(turn, {
        recordingIndex,
        messageId: message.id,
        direction: message.direction,
        socket: message.socket,
        timeMs: stamp.timeMs,
        seq: stamp.seq,
      })
    }
  })
  return { lanes, arrows }
}

/**
 * Row of each turn. A spine step and a message both end strictly below
 * where they started, so a message slopes down. A cycle drops the edge
 * that returns to it. A message that still lands level with its source
 * pushes that target, and every later turn on the same line, down.
 */
export function assignTurnRanks(timeline: ProcessTimeline): Map<string, number> {
  const rank = new Map<string, number>()
  const laneByTurn = new Map<string, TimelineLane>()
  const indexByTurn = new Map<string, number>()
  const edges: Array<[string, string]> = []
  for (const lane of timeline.lanes) {
    lane.turns.forEach((turn, index) => {
      rank.set(turn.id, 0)
      laneByTurn.set(turn.id, lane)
      indexByTurn.set(turn.id, index)
      const previous = lane.turns[index - 1]
      if (previous) edges.push([previous.id, turn.id])
    })
  }
  for (const arrow of timeline.arrows) {
    if (arrow.fromTurn === arrow.toTurn) continue
    if (!rank.has(arrow.fromTurn) || !rank.has(arrow.toTurn)) continue
    edges.push([arrow.fromTurn, arrow.toTurn])
  }

  const limit = rank.size
  for (let step = 0; step < limit; step++) {
    let changed = false
    for (const [from, to] of edges) {
      const next = (rank.get(from) ?? 0) + 1
      if ((rank.get(to) ?? 0) < next) {
        rank.set(to, next)
        changed = true
      }
    }
    if (!changed) break
  }

  for (let step = 0; step < limit; step++) {
    let pushed = false
    for (const arrow of timeline.arrows) {
      const from = rank.get(arrow.fromTurn)
      const to = rank.get(arrow.toTurn)
      if (from === undefined || to === undefined || to > from) continue
      const lane = laneByTurn.get(arrow.toTurn)
      const start = indexByTurn.get(arrow.toTurn)
      if (!lane || start === undefined) continue
      const delta = from - to + 1
      for (let index = start; index < lane.turns.length; index++) {
        const id = lane.turns[index]!.id
        rank.set(id, (rank.get(id) ?? 0) + delta)
      }
      pushed = true
    }
    if (!pushed) break
  }
  return rank
}

export interface TurnEnds {
  turnId: string
  arrive: number
  leave: number
}

/**
 * Arrival and departure rows of one turn. A turn that both receives and
 * sends gets a row between them. Later rows on every line move down by
 * the same amount, so a message still ends below where it started.
 */
export function layoutTurnEnds(
  timeline: ProcessTimeline,
  ranks: Map<string, number>
): Map<string, TurnEnds> {
  const incoming = new Set<string>()
  const outgoing = new Set<string>()
  for (const arrow of timeline.arrows) {
    outgoing.add(arrow.fromTurn)
    incoming.add(arrow.toTurn)
  }
  for (const lane of timeline.lanes) {
    for (const turn of lane.turns) {
      if (turn.messages.some((message) => message.direction === 'in')) incoming.add(turn.id)
      if (turn.messages.some((message) => message.direction === 'out')) outgoing.add(turn.id)
    }
  }
  const byRank = new Map<number, string[]>()
  let max = 0
  for (const [id, rank] of ranks) {
    const list = byRank.get(rank) ?? []
    list.push(id)
    byRank.set(rank, list)
    if (rank > max) max = rank
  }
  const ends = new Map<string, TurnEnds>()
  let offset = 0
  for (let rank = 0; rank <= max; rank++) {
    const ids = byRank.get(rank) ?? []
    let splits = 0
    for (const id of ids) {
      const split = incoming.has(id) && outgoing.has(id)
      if (split) splits += 1
      const arrive = rank + offset
      ends.set(id, {
        turnId: id,
        arrive,
        leave: arrive + (split ? 1 : 0),
      })
    }
    offset += splits
  }
  return ends
}

/** Inclusive turns between two nodes of one lane, in lane order. */
export function turnSegment(lane: TimelineLane, fromTurn: string, toTurn: string): TimelineTurn[] | null {
  const from = lane.turns.findIndex((turn) => turn.id === fromTurn)
  const to = lane.turns.findIndex((turn) => turn.id === toTurn)
  if (from < 0 || to < 0) return null
  const start = Math.min(from, to)
  const end = Math.max(from, to)
  return lane.turns.slice(start, end + 1)
}

/** One end of a vertical stretch. Incoming opens the turn's frame; outgoing closes it. */
export interface TimelineSegmentEnd {
  turnId: string
  frameIndex: number
  direction: 'in' | 'out'
  messageIds: number[]
}

/**
 * Code between two message boundaries, or from the start of the recording
 * to the first message, or from the last message to the end.
 * `from` is missing on the opening stretch. `to` is missing on the closing one.
 */
export interface TimelineSegment {
  id: string
  recordingIndex: number
  from: TimelineSegmentEnd | null
  to: TimelineSegmentEnd | null
  firstFrame: number
  lastFrame: number
}

interface SegmentBoundary {
  turnId: string
  frameIndex: number
  direction: 'in' | 'out'
  messageIds: number[]
}

/**
 * Stretches whose frames contain a traced row.
 * An outgoing boundary includes its frame in the stretch before it.
 * An incoming boundary includes its frame in the stretch after it.
 * A turn that both receives and sends yields those two boundaries in that order.
 */
export function timelineSegments(
  timeline: ProcessTimeline,
  frameCount: readonly number[],
  tracedFrames: readonly ReadonlySet<number>[]
): TimelineSegment[] {
  const segments: TimelineSegment[] = []
  for (const lane of timeline.lanes) {
    const boundaries = boundariesOf(lane)
    if (boundaries.length === 0) continue
    const count = frameCount[lane.recordingIndex] ?? 0
    const lastFrame = count - 1
    const opening = beforeEnd(boundaries[0]!)
    if (rangeHasTrace(tracedFrames, lane.recordingIndex, 0, opening)) {
      segments.push(segment(lane.recordingIndex, null, boundaries[0]!, 0, opening))
    }
    for (let index = 0; index < boundaries.length - 1; index++) {
      const from = boundaries[index]!
      const to = boundaries[index + 1]!
      const first = afterStart(from)
      const last = beforeEnd(to)
      if (!rangeHasTrace(tracedFrames, lane.recordingIndex, first, last)) continue
      segments.push(segment(lane.recordingIndex, from, to, first, last))
    }
    const closing = afterStart(boundaries[boundaries.length - 1]!)
    if (rangeHasTrace(tracedFrames, lane.recordingIndex, closing, lastFrame)) {
      segments.push(segment(lane.recordingIndex, boundaries[boundaries.length - 1]!, null, closing, lastFrame))
    }
  }
  return segments
}

/**
 * The same stretches as timelineSegments, including gaps whose frames have no trace.
 * A quiet gap still has a guide. Code spines stay in timelineSegments.
 */
export function timelineGuides(
  timeline: ProcessTimeline,
  frameCount: readonly number[]
): TimelineSegment[] {
  const guides: TimelineSegment[] = []
  for (const lane of timeline.lanes) {
    const boundaries = boundariesOf(lane)
    if (boundaries.length === 0) continue
    const count = frameCount[lane.recordingIndex] ?? 0
    const lastFrame = count - 1
    const opening = beforeEnd(boundaries[0]!)
    guides.push(segment(lane.recordingIndex, null, boundaries[0]!, 0, opening))
    for (let index = 0; index < boundaries.length - 1; index++) {
      const from = boundaries[index]!
      const to = boundaries[index + 1]!
      guides.push(segment(lane.recordingIndex, from, to, afterStart(from), beforeEnd(to)))
    }
    const last = boundaries[boundaries.length - 1]!
    const closing = afterStart(last)
    guides.push(segment(lane.recordingIndex, last, null, closing, lastFrame))
  }
  return guides
}

/** One extra row above every message when any process has code before its first message. */
export function timelineLead(segments: readonly TimelineSegment[]): number {
  return segments.some((item) => item.from === null && item.to !== null) ? 1 : 0
}

/**
 * Rows occupied by one stretch. The opening stretch is the row above its message.
 * The closing stretch is the row below its message. A stretch between two messages
 * uses the rows already between their attachment points.
 */
export function segmentRows(
  item: TimelineSegment,
  ends: Map<string, TurnEnds>,
  lead: number
): { row1: number; row2: number } | null {
  if (item.from === null && item.to !== null) {
    const row2 = attachmentRow(item.to, ends, lead)
    if (row2 === null) return null
    return { row1: row2 - 1, row2 }
  }
  if (item.to === null && item.from !== null) {
    const row1 = attachmentRow(item.from, ends, lead)
    if (row1 === null) return null
    return { row1, row2: row1 + 1 }
  }
  if (item.from === null || item.to === null) return null
  const row1 = attachmentRow(item.from, ends, lead)
  const row2 = attachmentRow(item.to, ends, lead)
  if (row1 === null || row2 === null || row2 <= row1) return null
  return { row1, row2 }
}

function boundariesOf(lane: TimelineLane): SegmentBoundary[] {
  const boundaries: SegmentBoundary[] = []
  for (const turn of lane.turns) {
    const incoming = turn.messages.filter((message) => message.direction === 'in')
    const outgoing = turn.messages.filter((message) => message.direction === 'out')
    if (incoming.length > 0) {
      boundaries.push({
        turnId: turn.id,
        frameIndex: turn.frameIndex,
        direction: 'in',
        messageIds: incoming.map((message) => message.messageId),
      })
    }
    if (outgoing.length > 0) {
      boundaries.push({
        turnId: turn.id,
        frameIndex: turn.frameIndex,
        direction: 'out',
        messageIds: outgoing.map((message) => message.messageId),
      })
    }
  }
  return boundaries
}

function beforeEnd(boundary: SegmentBoundary): number {
  return boundary.direction === 'out' ? boundary.frameIndex : boundary.frameIndex - 1
}

function afterStart(boundary: SegmentBoundary): number {
  return boundary.direction === 'in' ? boundary.frameIndex : boundary.frameIndex + 1
}

function rangeHasTrace(
  tracedFrames: readonly ReadonlySet<number>[],
  recordingIndex: number,
  first: number,
  last: number
): boolean {
  if (first > last) return false
  const traced = tracedFrames[recordingIndex]
  if (!traced) return false
  for (const frame of traced) {
    if (frame >= first && frame <= last) return true
  }
  return false
}

function segment(
  recordingIndex: number,
  from: SegmentBoundary | null,
  to: SegmentBoundary | null,
  firstFrame: number,
  lastFrame: number
): TimelineSegment {
  return {
    id: segmentId(recordingIndex, from, to),
    recordingIndex,
    from: from ? endOf(from) : null,
    to: to ? endOf(to) : null,
    firstFrame,
    lastFrame,
  }
}

function segmentId(
  recordingIndex: number,
  from: SegmentBoundary | null,
  to: SegmentBoundary | null
): string {
  if (!from) return `${recordingIndex}:prefix`
  if (!to) return `${recordingIndex}:suffix`
  return `${recordingIndex}:${from.turnId}:${from.direction}->${to.turnId}:${to.direction}`
}

function endOf(boundary: SegmentBoundary): TimelineSegmentEnd {
  return {
    turnId: boundary.turnId,
    frameIndex: boundary.frameIndex,
    direction: boundary.direction,
    messageIds: boundary.messageIds,
  }
}

function attachmentRow(end: TimelineSegmentEnd, ends: Map<string, TurnEnds>, lead: number): number | null {
  const turn = ends.get(end.turnId)
  if (!turn) return null
  const row = end.direction === 'in' ? turn.arrive : turn.leave
  return row + lead
}

/**
 * One table row. A linked transfer keeps the send and the delivery together,
 * so the graph line crosses the row instead of adding a second one.
 */
export interface TimelineMessageRow {
  index: number
  recordingIndex: number
  messageId: number
  direction: 'in' | 'out'
  turnId: string
  socket: number
  peerRecordingIndex: number | null
  peerMessageId: number | null
  peerTurnId: string | null
}

function hungMessage(
  timeline: ProcessTimeline,
  recordingIndex: number,
  turnId: string,
  messageId: number
): TimelineMessage | undefined {
  for (const lane of timeline.lanes) {
    if (lane.recordingIndex !== recordingIndex) continue
    for (const turn of lane.turns) {
      if (turn.id !== turnId) continue
      return turn.messages.find((item) => item.messageId === messageId)
    }
  }
  return undefined
}

/**
 * One row per linked transfer, ordered by the send. Two sends that leave
 * together take the next rows. A delivery shares its send's row. A hung
 * message with no arrow still gets its own row.
 */
export function layoutMessageRows(
  timeline: ProcessTimeline,
  ends: Map<string, TurnEnds>
): TimelineMessageRow[] {
  const placed: Array<TimelineMessageRow & { rank: number, timeMs: bigint, seq: number }> = []
  const used = new Set<string>()
  const keyOf = (recordingIndex: number, messageId: number) => `${recordingIndex}:${messageId}`

  for (const arrow of timeline.arrows) {
    const end = ends.get(arrow.fromTurn)
    const message = hungMessage(timeline, arrow.fromRecording, arrow.fromTurn, arrow.producerMessageId)
    if (!end || !message) continue
    placed.push({
      index: 0,
      recordingIndex: message.recordingIndex,
      messageId: message.messageId,
      direction: message.direction,
      turnId: arrow.fromTurn,
      socket: message.socket,
      peerRecordingIndex: arrow.toRecording,
      peerMessageId: arrow.consumerMessageId,
      peerTurnId: arrow.toTurn,
      rank: end.leave,
      timeMs: message.timeMs,
      seq: message.seq,
    })
    used.add(keyOf(message.recordingIndex, message.messageId))
    used.add(keyOf(arrow.toRecording, arrow.consumerMessageId))
  }

  for (const lane of timeline.lanes) {
    for (const turn of lane.turns) {
      const end = ends.get(turn.id)
      if (!end) continue
      for (const message of turn.messages) {
        if (used.has(keyOf(message.recordingIndex, message.messageId))) continue
        placed.push({
          index: 0,
          recordingIndex: message.recordingIndex,
          messageId: message.messageId,
          direction: message.direction,
          turnId: turn.id,
          socket: message.socket,
          peerRecordingIndex: null,
          peerMessageId: null,
          peerTurnId: null,
          rank: message.direction === 'in' ? end.arrive : end.leave,
          timeMs: message.timeMs,
          seq: message.seq,
        })
        used.add(keyOf(message.recordingIndex, message.messageId))
      }
    }
  }

  placed.sort((a, b) => {
    if (a.timeMs !== b.timeMs) return a.timeMs < b.timeMs ? -1 : 1
    if (a.seq !== b.seq) return a.seq - b.seq
    if (a.rank !== b.rank) return a.rank - b.rank
    if (a.recordingIndex !== b.recordingIndex) return a.recordingIndex - b.recordingIndex
    return a.messageId - b.messageId
  })
  return placed.map((item, index) => ({
    index,
    recordingIndex: item.recordingIndex,
    messageId: item.messageId,
    direction: item.direction,
    turnId: item.turnId,
    socket: item.socket,
    peerRecordingIndex: item.peerRecordingIndex,
    peerMessageId: item.peerMessageId,
    peerTurnId: item.peerTurnId,
  }))
}
