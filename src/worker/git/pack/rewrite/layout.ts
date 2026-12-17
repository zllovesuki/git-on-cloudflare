import type { OrderedPackSnapshot } from "@/worker/git/operations/fetch/types";
import type { Logger } from "@/worker/common/logger";

import { BinaryHeap } from "@/worker/common";
import { ofsDeltaDistanceLength } from "../packMeta";
import { compareSelectionSlots, type SelectionTable } from "./shared";

export function canPassthroughSinglePack(
  snapshot: OrderedPackSnapshot,
  table: SelectionTable
): boolean {
  if (snapshot.packs.length !== 1 || table.count !== snapshot.packs[0]?.idx.count) {
    return false;
  }

  for (let sel = 0; sel < table.count; sel++) {
    if (table.syntheticPayloads[sel]) return false;
  }
  return true;
}

/**
 * Populates `table.outputOrder` with a topologically valid output ordering
 * (bases before deltas). Returns false on cycle or incomplete graph.
 */
export function buildOutputOrder(table: SelectionTable, log: Logger): boolean {
  const n = table.count;

  // Each delta has exactly one physical base. Its children become ready as
  // soon as that base is emitted, so the lists need no per-entry counters.
  const childHead = new Int32Array(n).fill(-1);
  const childNext = new Int32Array(n).fill(-1);
  const roots: number[] = [];

  for (let sel = 0; sel < n; sel++) {
    const base = table.baseSlots[sel];
    if (base < 0) {
      roots.push(sel);
      continue;
    }
    childNext[sel] = childHead[base];
    childHead[base] = sel;
  }

  // A base in an older pack can unlock a delta behind the current read
  // position. Jumping there immediately can reload a large R2 window for
  // each child. Group those children into the next forward sweep. Both
  // queues contain only entries whose bases have already been emitted.
  const compare = (left: number, right: number) => compareSelectionSlots(table, left, right);
  let ready = new BinaryHeap<number>(compare, roots);
  let deferred = new BinaryHeap<number>(compare);

  let cursor = 0;
  while (!ready.isEmpty()) {
    const sel = ready.pop()!;
    table.outputOrder[cursor++] = sel;

    let child = childHead[sel];
    while (child >= 0) {
      if (compare(child, sel) < 0) deferred.push(child);
      else ready.push(child);
      child = childNext[child];
    }
    if (ready.isEmpty()) [ready, deferred] = [deferred, ready];
  }

  if (cursor !== n) {
    log.warn("rewrite:topology-incomplete", { selected: n, ordered: cursor });
    return false;
  }
  return true;
}

/**
 * OFS_DELTA measures from the start of the delta to the start of its base.
 * In topological order both offsets are known before sizing this header.
 * Even when a distance crosses a varint boundary, only later entries move.
 */
export function computeOutputOffsets(table: SelectionTable, log: Logger): boolean {
  let cursor = 12; // PACK header
  for (let i = 0; i < table.count; i++) {
    const sel = table.outputOrder[i];
    table.outputOffsets[sel] = cursor;
    let headerLength = table.sizeVarLens[sel];
    if (table.typeCodes[sel] === 6) {
      const base = table.baseSlots[sel];
      const baseOffset = table.outputOffsets[base];
      if (!baseOffset || baseOffset >= cursor) {
        log.warn("rewrite:invalid-output-base", { sel, base, baseOffset, cursor });
        return false;
      }
      headerLength += ofsDeltaDistanceLength(cursor - baseOffset);
    } else if (table.typeCodes[sel] === 7) {
      headerLength += 20; // REF_DELTA stores the raw base OID.
    }

    cursor += headerLength + table.payloadLens[sel];
    // The indexer and OFS distance encoder require 32-bit offsets.
    if (cursor > 0xffff_ffff) {
      log.warn("rewrite:output-pack-exceeds-32bit", { totalBytes: cursor });
      return false;
    }
  }
  return true;
}
