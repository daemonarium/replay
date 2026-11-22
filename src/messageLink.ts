import type { DecodedFrame, RecordingDump, TopologyBinding } from './types.js'
import { num } from './types.js'
import { parseMonitorFrames } from './frames.js'
import type { StreamDirection, StreamMessage } from './messageStream.js'
import { stateIndexForMessage, type StateMessageRef } from './stateRead.js'

export interface MessageEndpoint {
  recordingIndex: number
  messageId: number
  processId: number
  socket: number
  direction: StreamDirection
  /** First copy frame of this message. */
  frameIndex: number
}

export interface MessageLink {
  producer: MessageEndpoint
  consumer: MessageEndpoint
  /** Data or drain frame that flushed the producer bytes. Null when none precedes the copy. */
  causeFrame: number | null
}

export interface LinkSide {
  recordingIndex: number
  processId: number
  name: string
  socket: number
}

export interface LinkCell {
  recordingIndex: number
  messageId: number
  processId: number
  socket: number
  direction: StreamDirection
  frameIndex: number
}

export interface LinkBoardRow {
  key: string
  left: LinkCell | null
  right: LinkCell | null
  matched: boolean
  causeFrame: number | null
  producerRecording: number | null
  producerMessageId: number | null
}

export interface LinkBoard {
  id: string
  left: LinkSide
  right: LinkSide
  matchCount: number
  rows: LinkBoardRow[]
}

interface PlacedMessage {
  recordingIndex: number
  processId: number
  message: StreamMessage
  peerRecording: number
  peerProcess: number
  peerSocket: number
}

function opposite(direction: StreamDirection): StreamDirection {
  return direction === 'in' ? 'out' : 'in'
}

function firstFrame(message: StreamMessage): number {
  if (message.frameIndices.length === 0) return 0
  return Math.min(...message.frameIndices)
}

function bytesKey(bytes: Uint8Array): string {
  let hex = ''
  for (let i = 0; i < bytes.length; i++) {
    hex += bytes[i]!.toString(16).padStart(2, '0')
  }
  return hex
}

/**
 * Longest contiguous run of equal frame hashes. A socket is a FIFO, so a
 * mismatch ends the run. A tie keeps the earliest producer start, then the
 * earliest consumer start.
 */
function contiguousPairs(left: string[], right: string[]): Array<[number, number]> {
  let bestI = 0
  let bestJ = 0
  let bestLength = 0
  for (let i = 0; i < left.length; i++) {
    for (let j = 0; j < right.length; j++) {
      let length = 0
      while (
        i + length < left.length
        && j + length < right.length
        && left[i + length] === right[j + length]
      ) {
        length += 1
      }
      if (length > bestLength) {
        bestLength = length
        bestI = i
        bestJ = j
      }
    }
  }
  const pairs: Array<[number, number]> = []
  for (let k = 0; k < bestLength; k++) pairs.push([bestI + k, bestJ + k])
  return pairs
}

function topologyAt(
  frames: DecodedFrame[],
  dump: RecordingDump,
  beforeIndex: number
): Map<number, TopologyBinding> {
  const map = new Map<number, TopologyBinding>()
  for (const binding of dump.bindings.bindings) {
    map.set(binding.socket, {
      peerProcess: binding.peerProcess,
      peerSocket: binding.peerSocket,
      direction: binding.direction,
    })
  }
  const limit = Math.min(Math.max(0, beforeIndex), frames.length)
  for (let index = 0; index < limit; index++) {
    const frame = frames[index]!
    if (frame.typeName === 'process_bind_event') {
      map.set(num(frame.header.socket), {
        peerProcess: num(frame.header.peer_process),
        peerSocket: num(frame.header.peer_socket),
        direction: num(frame.header.direction),
      })
    } else if (frame.typeName === 'process_unbind_event') {
      map.delete(num(frame.header.socket))
    }
  }
  return map
}

/** Nearest data or drain frame before an outgoing message's first copy. */
export function causeFrameIndex(
  frames: DecodedFrame[],
  message: { direction: StreamDirection; frameIndices: number[] }
): number | null {
  if (message.direction !== 'out' || message.frameIndices.length === 0) return null
  const first = Math.min(...message.frameIndices)
  for (let index = first - 1; index >= 0; index--) {
    const frame = frames[index]
    if (!frame) continue
    if (frame.typeName === 'process_data_event' || frame.typeName === 'process_drain_event') {
      return index
    }
  }
  return null
}

/**
 * Seek index whose execution is this message.
 * Incoming messages keep the handler after the copy. Outgoing messages use the
 * data or drain that flushed them, when one exists.
 */
export function traceIndexForMessage(
  frames: DecodedFrame[],
  message: StateMessageRef,
  liveIndex: number
): number | null {
  if (message.direction === 'out') {
    const cause = causeFrameIndex(frames, message)
    if (cause === null) return null
    return cause + 1
  }
  return stateIndexForMessage(frames, message, liveIndex)
}

function indexRecordings(
  recordings: RecordingDump[],
  streams: StreamMessage[][]
): { frames: DecodedFrame[]; placed: PlacedMessage[] }[] {
  if (recordings.length !== streams.length) {
    throw new Error(`recordings (${recordings.length}) and streams (${streams.length}) differ`)
  }
  const processIndex = new Map<number, number>()
  recordings.forEach((dump, index) => {
    if (!processIndex.has(dump.session.processId)) {
      processIndex.set(dump.session.processId, index)
    }
  })
  return recordings.map((dump, recordingIndex) => {
    const frames = parseMonitorFrames(dump.events)
    const placed: PlacedMessage[] = []
    for (const message of streams[recordingIndex] ?? []) {
      if (message.incomplete) continue
      const topology = topologyAt(frames, dump, firstFrame(message))
      const peer = topology.get(message.socket)
      if (!peer) continue
      const peerRecording = processIndex.get(peer.peerProcess)
      if (peerRecording === undefined || peerRecording === recordingIndex) continue
      placed.push({
        recordingIndex,
        processId: dump.session.processId,
        message,
        peerRecording,
        peerProcess: peer.peerProcess,
        peerSocket: peer.peerSocket,
      })
    }
    return { frames, placed }
  })
}

function endpoint(placed: PlacedMessage): MessageEndpoint {
  return {
    recordingIndex: placed.recordingIndex,
    messageId: placed.message.id,
    processId: placed.processId,
    socket: placed.message.socket,
    direction: placed.message.direction,
    frameIndex: firstFrame(placed.message),
  }
}

function channelKey(placed: PlacedMessage): string {
  const here = `${placed.processId}:${placed.message.socket}:${placed.message.direction}`
  const there = `${placed.peerProcess}:${placed.peerSocket}:${opposite(placed.message.direction)}`
  return here < there ? `${here}|${there}` : `${there}|${here}`
}

/** Pair reassembled frames by the longest contiguous hash run in a socket channel. */
export function linkRecordingMessages(
  recordings: RecordingDump[],
  streams: StreamMessage[][]
): MessageLink[] {
  const indexed = indexRecordings(recordings, streams)
  const channels = new Map<string, { out: PlacedMessage[]; inn: PlacedMessage[] }>()
  indexed.forEach((item) => {
    for (const placed of item.placed) {
      let bucket = channels.get(channelKey(placed))
      if (!bucket) {
        bucket = { out: [], inn: [] }
        channels.set(channelKey(placed), bucket)
      }
      if (placed.message.direction === 'out') bucket.out.push(placed)
      else bucket.inn.push(placed)
    }
  })

  const links: MessageLink[] = []
  for (const bucket of channels.values()) {
    const pairs = contiguousPairs(
      bucket.out.map((item) => bytesKey(item.message.bytes)),
      bucket.inn.map((item) => bytesKey(item.message.bytes))
    )
    for (const [outIndex, inIndex] of pairs) {
      const producer = bucket.out[outIndex]!
      const consumer = bucket.inn[inIndex]!
      const frames = indexed[producer.recordingIndex]!.frames
      links.push({
        producer: endpoint(producer),
        consumer: endpoint(consumer),
        causeFrame: causeFrameIndex(frames, producer.message),
      })
    }
  }
  return links
}

export function linkForMessage(
  links: MessageLink[],
  recordingIndex: number,
  messageId: number
): MessageLink | null {
  return links.find((link) =>
    (link.producer.recordingIndex === recordingIndex && link.producer.messageId === messageId)
    || (link.consumer.recordingIndex === recordingIndex && link.consumer.messageId === messageId)
  ) ?? null
}

function sideOf(dump: RecordingDump, recordingIndex: number, socket: number): LinkSide {
  return {
    recordingIndex,
    processId: dump.session.processId,
    name: dump.session.name,
    socket,
  }
}

function cellOf(placed: PlacedMessage): LinkCell {
  return {
    recordingIndex: placed.recordingIndex,
    messageId: placed.message.id,
    processId: placed.processId,
    socket: placed.message.socket,
    direction: placed.message.direction,
    frameIndex: firstFrame(placed.message),
  }
}

function orderPair(
  aRec: number,
  aSock: number,
  bRec: number,
  bSock: number
): { leftRec: number; leftSock: number; rightRec: number; rightSock: number } {
  if (aRec < bRec || (aRec === bRec && aSock <= bSock)) {
    return { leftRec: aRec, leftSock: aSock, rightRec: bRec, rightSock: bSock }
  }
  return { leftRec: bRec, leftSock: bSock, rightRec: aRec, rightSock: aSock }
}

function singleRow(
  side: 'left' | 'right',
  placed: PlacedMessage,
  frames: DecodedFrame[]
): LinkBoardRow {
  const cell = cellOf(placed)
  const cause = placed.message.direction === 'out' ? causeFrameIndex(frames, placed.message) : null
  return {
    key: `${side}:${placed.recordingIndex}:${placed.message.id}`,
    left: side === 'left' ? cell : null,
    right: side === 'right' ? cell : null,
    matched: false,
    causeFrame: cause,
    producerRecording: placed.message.direction === 'out' ? placed.recordingIndex : null,
    producerMessageId: placed.message.direction === 'out' ? placed.message.id : null,
  }
}

function pairedRow(link: MessageLink, leftRec: number): LinkBoardRow {
  const producer = link.producer
  const consumer = link.consumer
  const producerCell: LinkCell = { ...producer }
  const consumerCell: LinkCell = { ...consumer }
  const producerOnLeft = producer.recordingIndex === leftRec
  return {
    key: `link:${producer.recordingIndex}:${producer.messageId}`,
    left: producerOnLeft ? producerCell : consumerCell,
    right: producerOnLeft ? consumerCell : producerCell,
    matched: true,
    causeFrame: link.causeFrame,
    producerRecording: producer.recordingIndex,
    producerMessageId: producer.messageId,
  }
}

function rowsForPair(
  leftRec: number,
  leftSock: number,
  rightRec: number,
  rightSock: number,
  indexed: { frames: DecodedFrame[]; placed: PlacedMessage[] }[],
  links: MessageLink[]
): LinkBoardRow[] {
  const belongs = (recording: number, socket: number, peerRecording: number, peerSocket: number) =>
    indexed[recording]!.placed.filter((item) =>
      item.message.socket === socket
      && item.peerRecording === peerRecording
      && item.peerSocket === peerSocket
    )
  const leftMessages = belongs(leftRec, leftSock, rightRec, rightSock)
  const rightMessages = belongs(rightRec, rightSock, leftRec, leftSock)
  const linkBy = new Map<string, MessageLink>()
  for (const link of links) {
    const ends = [link.producer, link.consumer]
    const onLeft = ends.some((item) => item.recordingIndex === leftRec && item.socket === leftSock)
    const onRight = ends.some((item) => item.recordingIndex === rightRec && item.socket === rightSock)
    if (!onLeft || !onRight) continue
    linkBy.set(`${link.producer.recordingIndex}:${link.producer.messageId}`, link)
    linkBy.set(`${link.consumer.recordingIndex}:${link.consumer.messageId}`, link)
  }
  const rightIndex = new Map<number, number>()
  rightMessages.forEach((item, index) => rightIndex.set(item.message.id, index))
  const consumedRight = new Set<number>()
  const rows: LinkBoardRow[] = []
  let rightCursor = 0

  const emitUnmatchedRightUntil = (index: number) => {
    while (rightCursor < index) {
      const placed = rightMessages[rightCursor]!
      const id = placed.message.id
      if (!consumedRight.has(id) && !linkBy.has(`${rightRec}:${id}`)) {
        rows.push(singleRow('right', placed, indexed[rightRec]!.frames))
      }
      rightCursor += 1
    }
  }

  for (const placed of leftMessages) {
    const link = linkBy.get(`${leftRec}:${placed.message.id}`)
    if (!link) {
      rows.push(singleRow('left', placed, indexed[leftRec]!.frames))
      continue
    }
    const partner = link.producer.recordingIndex === rightRec && link.producer.socket === rightSock
      ? link.producer
      : link.consumer
    const partnerAt = rightIndex.get(partner.messageId)
    if (partnerAt === undefined || consumedRight.has(partner.messageId)) {
      rows.push(singleRow('left', placed, indexed[leftRec]!.frames))
      continue
    }
    if (partnerAt >= rightCursor) {
      emitUnmatchedRightUntil(partnerAt)
      rightCursor = partnerAt + 1
    }
    rows.push(pairedRow(link, leftRec))
    consumedRight.add(partner.messageId)
  }
  while (rightCursor < rightMessages.length) {
    const placed = rightMessages[rightCursor]!
    if (!consumedRight.has(placed.message.id)) {
      rows.push(singleRow('right', placed, indexed[rightRec]!.frames))
    }
    rightCursor += 1
  }
  return rows
}

/** One board per linked socket pair. The busiest pair is first. */
export function linkBoards(
  recordings: RecordingDump[],
  streams: StreamMessage[][],
  links: MessageLink[]
): LinkBoard[] {
  const indexed = indexRecordings(recordings, streams)
  const groups = new Map<string, { leftRec: number; leftSock: number; rightRec: number; rightSock: number }>()
  for (const item of indexed) {
    for (const placed of item.placed) {
      const ordered = orderPair(
        placed.recordingIndex,
        placed.message.socket,
        placed.peerRecording,
        placed.peerSocket
      )
      const id = `${ordered.leftRec}:${ordered.leftSock}|${ordered.rightRec}:${ordered.rightSock}`
      if (!groups.has(id)) groups.set(id, ordered)
    }
  }
  const boards: LinkBoard[] = []
  for (const [id, group] of groups) {
    const rows = rowsForPair(
      group.leftRec,
      group.leftSock,
      group.rightRec,
      group.rightSock,
      indexed,
      links
    )
    const matchCount = rows.filter((row) => row.matched).length
    boards.push({
      id,
      left: sideOf(recordings[group.leftRec]!, group.leftRec, group.leftSock),
      right: sideOf(recordings[group.rightRec]!, group.rightRec, group.rightSock),
      matchCount,
      rows,
    })
  }
  boards.sort((a, b) =>
    b.matchCount - a.matchCount
    || a.left.recordingIndex - b.left.recordingIndex
    || a.left.socket - b.left.socket
  )
  return boards
}
