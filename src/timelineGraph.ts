import type { TimelineMessageRow, TimelineSegment } from './timeline.js'

/**
 * One measured card or table row. `top` is relative to the stack that holds the graph.
 * `head` is the message description. Code below it is not part of the message.
 * When `head` is missing, the whole row is the message, as in the debugger.
 */
export interface RowBox {
  top: number
  height: number
  head?: number
}

/** Fractions of the message head. The rest of the card is code after the message. */
export interface GraphLayout {
  /** Share of the head that is code before the arrow. Default 0.25. */
  lead?: number
  /** Share of the head used by the arrow's vertical drop. Default 0.5. */
  message?: number
  /**
   * Fixed arrow drop in pixels. When set, it replaces `message` and is clamped
   * to the head so the angle does not grow with a taller description.
   */
  messageDrop?: number
}

export interface GraphLane {
  recordingIndex: number
  name: string
}

/** A message arrow plus the method name drawn in the debugger tooltip path. */
export interface GraphArrowSource {
  id: string
  fromRecording: number
  toRecording: number
  fromTurn: string
  toTurn: string
  producerMessageId: number
  consumerMessageId: number
  label: string
}

export interface GraphLine {
  key: string
  recordingIndex: number
  process: string
  fromId: string
  toId: string
  /** Row to open when the line is clicked. The lower end of the stretch. */
  openRow: number | null
  x1: number
  y1: number
  x2: number
  y2: number
}

export interface GraphArrow {
  id: string
  label: string
  process: string
  fromTurn: string
  toTurn: string
  fromRecording: number
  toRecording: number
  producerMessageId: number
  consumerMessageId: number
  /** Row of the send. Clicking the arrow opens this card. */
  openRow: number
  flat: boolean
  x1: number
  y1: number
  x2: number
  y2: number
}

export interface TimelineGraphInput {
  lanes: readonly GraphLane[]
  rows: readonly TimelineMessageRow[]
  arrows: readonly GraphArrowSource[]
  segments: readonly TimelineSegment[]
  guides: readonly TimelineSegment[]
  /** Indexed by `row.index`. A hole uses the fallback row. */
  boxes: readonly RowBox[]
  column?: number
  lead?: number
  message?: number
  messageDrop?: number
  /**
   * When true, code before the first message starts at the top of the stack.
   * The debugger keeps the short stub above that message.
   */
  openingFromTop?: boolean
}

export interface TimelineGraph {
  spines: GraphLine[]
  guides: GraphLine[]
  arrows: GraphArrow[]
  /** Horizontal center of each lane, in the same order as `input.lanes`. */
  laneX: number[]
  width: number
  height: number
}

const FALLBACK_ROW = 36
const COLUMN = 52

interface AnchorLayout {
  lead: number
  message: number
  messageDrop?: number
}

function boxOf(boxes: readonly RowBox[], index: number): RowBox {
  return boxes[index] ?? { top: index * FALLBACK_ROW, height: FALLBACK_ROW }
}

/** The message band. A missing or oversized head is the whole row. */
function headOf(box: RowBox): number {
  if (box.head == null || !(box.head > 0)) return box.height
  return Math.min(box.head, box.height)
}

/**
 * The quarters belong to the message head, not the card body.
 * Departure is the end of the leading code. Arrival is the end of the arrow.
 * Everything below that is code after the message.
 */
function departY(box: RowBox, layout: AnchorLayout): number {
  const head = headOf(box)
  const lead = layout.lead * head
  if (layout.messageDrop == null) return box.top + lead
  const drop = Math.min(Math.max(0, layout.messageDrop), head)
  return box.top + Math.min(lead, head - drop)
}

function arriveY(box: RowBox, layout: AnchorLayout): number {
  const head = headOf(box)
  const depart = departY(box, layout)
  if (layout.messageDrop == null) return depart + layout.message * head
  return depart + Math.min(Math.max(0, layout.messageDrop), head)
}

function rowHolds(row: TimelineMessageRow, recordingIndex: number, messageId: number): boolean {
  return (row.recordingIndex === recordingIndex && row.messageId === messageId)
    || (row.peerRecordingIndex === recordingIndex && row.peerMessageId === messageId)
}

function rowIndex(rows: readonly TimelineMessageRow[], recordingIndex: number, messageId: number): number | null {
  const row = rows.find((item) => rowHolds(item, recordingIndex, messageId))
  return row ? row.index : null
}

function boundaryIndexes(
  rows: readonly TimelineMessageRow[],
  recordingIndex: number,
  messageIds: readonly number[],
): number[] {
  const indexes: number[] = []
  for (const messageId of messageIds) {
    const index = rowIndex(rows, recordingIndex, messageId)
    if (index !== null) indexes.push(index)
  }
  indexes.sort((left, right) => left - right)
  return indexes
}

function boundaryRow(
  rows: readonly TimelineMessageRow[],
  recordingIndex: number,
  messageIds: readonly number[],
  which: 'from' | 'to',
): number | null {
  const found = boundaryIndexes(rows, recordingIndex, messageIds)
  const index = which === 'from' ? found[found.length - 1] : found[0]
  return index === undefined ? null : index
}

function anchorOf(
  rows: readonly TimelineMessageRow[],
  boxes: readonly RowBox[],
  recordingIndex: number,
  messageIds: readonly number[],
  direction: 'in' | 'out',
  which: 'from' | 'to',
  layout: AnchorLayout,
): number | null {
  const index = boundaryRow(rows, recordingIndex, messageIds, which)
  if (index === null) return null
  const box = boxOf(boxes, index)
  return direction === 'out' ? departY(box, layout) : arriveY(box, layout)
}

function laneIndexOf(lanes: readonly GraphLane[], recordingIndex: number): number {
  return lanes.findIndex((lane) => lane.recordingIndex === recordingIndex)
}

function xOf(laneIndex: number, column: number): number {
  return laneIndex * column + column / 2
}

function graphHeight(boxes: readonly RowBox[], rowCount: number): number {
  for (let index = boxes.length - 1; index >= 0; index--) {
    const box = boxes[index]
    if (box) return box.top + box.height
  }
  return Math.max(1, rowCount) * FALLBACK_ROW
}

function stretchLines(
  items: readonly TimelineSegment[],
  lanes: readonly GraphLane[],
  rows: readonly TimelineMessageRow[],
  boxes: readonly RowBox[],
  column: number,
  openingFromTop: boolean,
  layout: AnchorLayout,
): GraphLine[] {
  const lines: GraphLine[] = []
  for (const item of items) {
    const laneIndex = laneIndexOf(lanes, item.recordingIndex)
    if (laneIndex < 0) continue
    const lane = lanes[laneIndex]!
    let y1 = 0
    let y2 = 0
    let openRow: number | null = null
    if (item.from === null && item.to !== null) {
      const top = boundaryRow(rows, item.recordingIndex, item.to.messageIds, 'to')
      const anchor = anchorOf(rows, boxes, item.recordingIndex, item.to.messageIds, item.to.direction, 'to', layout)
      if (top === null || anchor === null) continue
      y2 = anchor
      y1 = openingFromTop ? 0 : Math.max(0, y2 - headOf(boxOf(boxes, top)) / 4)
      openRow = top
    } else if (item.to === null && item.from !== null) {
      const bottom = boundaryRow(rows, item.recordingIndex, item.from.messageIds, 'from')
      const anchor = anchorOf(rows, boxes, item.recordingIndex, item.from.messageIds, item.from.direction, 'from', layout)
      if (bottom === null || anchor === null) continue
      y1 = anchor
      y2 = y1 + headOf(boxOf(boxes, bottom)) / 4
      openRow = bottom
    } else if (item.from !== null && item.to !== null) {
      const start = anchorOf(rows, boxes, item.recordingIndex, item.from.messageIds, item.from.direction, 'from', layout)
      const end = anchorOf(rows, boxes, item.recordingIndex, item.to.messageIds, item.to.direction, 'to', layout)
      if (start === null || end === null || end <= start) continue
      y1 = start
      y2 = end
      openRow = boundaryRow(rows, item.recordingIndex, item.to.messageIds, 'to')
    } else {
      continue
    }
    lines.push({
      key: item.id,
      recordingIndex: item.recordingIndex,
      process: lane.name,
      fromId: item.from?.turnId ?? 'start',
      toId: item.to?.turnId ?? 'end',
      openRow,
      x1: xOf(laneIndex, column),
      y1,
      x2: xOf(laneIndex, column),
      y2,
    })
  }
  return lines
}

/** Spines, guides, and message arrows in one stack of measured rows. */
export function timelineGraph(input: TimelineGraphInput): TimelineGraph {
  const column = input.column ?? COLUMN
  const openingFromTop = input.openingFromTop ?? false
  const layout: AnchorLayout = {
    lead: input.lead ?? 0.25,
    message: input.message ?? 0.5,
    messageDrop: input.messageDrop,
  }
  const laneCount = Math.max(1, input.lanes.length)
  const arrows: GraphArrow[] = []
  for (const arrow of input.arrows) {
    const fromIndex = rowIndex(input.rows, arrow.fromRecording, arrow.producerMessageId)
    const toIndex = rowIndex(input.rows, arrow.toRecording, arrow.consumerMessageId)
    if (fromIndex === null || toIndex === null) continue
    const fromLane = laneIndexOf(input.lanes, arrow.fromRecording)
    const toLane = laneIndexOf(input.lanes, arrow.toRecording)
    if (fromLane < 0 || toLane < 0) continue
    const y1 = departY(boxOf(input.boxes, fromIndex), layout)
    const y2 = arriveY(boxOf(input.boxes, toIndex), layout)
    arrows.push({
      id: arrow.id,
      label: arrow.label,
      process: input.lanes[fromLane]!.name,
      fromTurn: arrow.fromTurn,
      toTurn: arrow.toTurn,
      fromRecording: arrow.fromRecording,
      toRecording: arrow.toRecording,
      producerMessageId: arrow.producerMessageId,
      consumerMessageId: arrow.consumerMessageId,
      openRow: fromIndex,
      flat: y1 === y2,
      x1: xOf(fromLane, column),
      y1,
      x2: xOf(toLane, column),
      y2,
    })
  }
  return {
    spines: stretchLines(input.segments, input.lanes, input.rows, input.boxes, column, openingFromTop, layout),
    guides: stretchLines(input.guides, input.lanes, input.rows, input.boxes, column, openingFromTop, layout),
    arrows,
    laneX: input.lanes.map((_, index) => xOf(index, column)),
    width: laneCount * column,
    height: graphHeight(input.boxes, input.rows.length),
  }
}
