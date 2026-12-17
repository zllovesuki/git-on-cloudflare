import { OidLookup } from "@/worker/git/core/oidLookup";
import type { PackEntryTable, RefBaseOids, ScanResult } from "../types";

import { enqueueReadyDeferred, extendDeadlineChain } from "./dependencies";

export interface RefBaseLookup {
  slots: OidLookup;
  waitHeadBySlot: Int32Array;
  nextWait: Int32Array;
}

export function createRefBaseLookup(scanResult: ScanResult): RefBaseLookup {
  // Each distinct base gets one dense slot. Its waiters are linked by
  // pack entry number, independent of the OID table's hash layout.
  return {
    slots: new OidLookup(scanResult.refDeltaCount),
    waitHeadBySlot: new Int32Array(scanResult.refDeltaCount).fill(-1),
    nextWait: new Int32Array(scanResult.objectCount).fill(-1),
  };
}

export function enqueueWaitingRefDelta(
  lookup: RefBaseLookup,
  refBaseOids: RefBaseOids,
  entryIndex: number
): void {
  const slot = lookup.slots.intern(refBaseOids, entryIndex * 20);
  lookup.nextWait[entryIndex] = lookup.waitHeadBySlot[slot];
  lookup.waitHeadBySlot[slot] = entryIndex;
}

export function promoteWaitingRefDeltas(
  lookup: RefBaseLookup,
  resolvedIndex: number,
  table: PackEntryTable,
  baseIndexArr: Int32Array,
  deadlines: Uint32Array,
  readyDeferred?: number[],
  deferredQueued?: Uint8Array
): void {
  const slot = lookup.slots.get(table.oids, resolvedIndex * 20);
  if (slot < 0) return;

  let waiter = lookup.waitHeadBySlot[slot];
  if (waiter < 0) return;

  lookup.waitHeadBySlot[slot] = -1;
  while (waiter >= 0) {
    const next = lookup.nextWait[waiter];
    lookup.nextWait[waiter] = -1;
    if (baseIndexArr[waiter] < 0) {
      baseIndexArr[waiter] = resolvedIndex;
      extendDeadlineChain(
        deadlines,
        baseIndexArr,
        resolvedIndex,
        Math.max(table.offsets[waiter], deadlines[waiter])
      );
      if (readyDeferred && deferredQueued) {
        enqueueReadyDeferred(readyDeferred, deferredQueued, table, baseIndexArr, waiter);
      }
    }
    waiter = next;
  }
}
