import type { TimelineMessageRow, TimelineSegment } from './timeline.js'

/** One measured card or table row. `top` is relative to the stack that holds the graph. */
export interface RowBox {
  top: number
  height: number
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
  width: number
  height: number
}

const FALLBACK_ROW = 36
const COLUMN = 52

function boxOf(boxes: readonly RowBox[], index: number): RowBox {
  return boxes[index] ?? { top: index * FALLBACK_ROW, height: FALLBACK_ROW }
}

/** Departure sits a quarter down the row. Arrival sits three quarters down. */
function anchorY(boxes: readonly RowBox[], index: number, edge: 'depart' | 'arrive'): number {
  const box = boxOf(boxes, index)
  return box.top + box.height * (edge === 'depart' ? 0.25 : 0.75)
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
): number | null {
  const index = boundaryRow(rows, recordingIndex, messageIds, which)
  if (index === null) return null
  return anchorY(boxes, index, direction === 'out' ? 'depart' : 'arrive')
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
      const anchor = anchorOf(rows, boxes, item.recordingIndex, item.to.messageIds, item.to.direction, 'to')
      if (top === null || anchor === null) continue
      y2 = anchor
      y1 = openingFromTop ? 0 : Math.max(0, y2 - boxOf(boxes, top).height / 4)
      openRow = top
    } else if (item.to === null && item.from !== null) {
      const bottom = boundaryRow(rows, item.recordingIndex, item.from.messageIds, 'from')
      const anchor = anchorOf(rows, boxes, item.recordingIndex, item.from.messageIds, item.from.direction, 'from')
      if (bottom === null || anchor === null) continue
      y1 = anchor
      y2 = y1 + boxOf(boxes, bottom).height / 4
      openRow = bottom
    } else if (item.from !== null && item.to !== null) {
      const start = anchorOf(rows, boxes, item.recordingIndex, item.from.messageIds, item.from.direction, 'from')
      const end = anchorOf(rows, boxes, item.recordingIndex, item.to.messageIds, item.to.direction, 'to')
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
  const laneCount = Math.max(1, input.lanes.length)
  const arrows: GraphArrow[] = []
  for (const arrow of input.arrows) {
    const fromIndex = rowIndex(input.rows, arrow.fromRecording, arrow.producerMessageId)
    const toIndex = rowIndex(input.rows, arrow.toRecording, arrow.consumerMessageId)
    if (fromIndex === null || toIndex === null) continue
    const fromLane = laneIndexOf(input.lanes, arrow.fromRecording)
    const toLane = laneIndexOf(input.lanes, arrow.toRecording)
    if (fromLane < 0 || toLane < 0) continue
    const y1 = anchorY(input.boxes, fromIndex, 'depart')
    const y2 = anchorY(input.boxes, toIndex, 'arrive')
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
    spines: stretchLines(input.segments, input.lanes, input.rows, input.boxes, column, openingFromTop),
    guides: stretchLines(input.guides, input.lanes, input.rows, input.boxes, column, openingFromTop),
    arrows,
    width: laneCount * column,
    height: graphHeight(input.boxes, input.rows.length),
  }
}
