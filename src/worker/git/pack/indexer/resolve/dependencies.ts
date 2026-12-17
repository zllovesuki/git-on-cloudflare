import type { PackEntryTable } from "../types";

export interface InPackDependencyQueue {
  waitHeadByBase: Int32Array;
  nextWaitByEntry: Int32Array;
}

export function createInPackDependencyQueue(objectCount: number): InPackDependencyQueue {
  return {
    waitHeadByBase: new Int32Array(objectCount).fill(-1),
    nextWaitByEntry: new Int32Array(objectCount).fill(-1),
  };
}

export function extendDeadlineChain(
  deadlines: Uint32Array,
  baseIndexArr: Int32Array,
  startIndex: number,
  neededUntil: number
): void {
  let cur = startIndex;
  for (let guard = 0; cur >= 0 && guard < baseIndexArr.length; guard++) {
    if (deadlines[cur] < neededUntil) {
      deadlines[cur] = neededUntil;
    }
    cur = baseIndexArr[cur];
  }
}

export function registerInPackDependency(
  queue: InPackDependencyQueue,
  baseIndex: number,
  entryIndex: number
): void {
  queue.nextWaitByEntry[entryIndex] = queue.waitHeadByBase[baseIndex];
  queue.waitHeadByBase[baseIndex] = entryIndex;
}

export function enqueueReadyDeferred(
  readyDeferred: number[],
  deferredQueued: Uint8Array,
  table: PackEntryTable,
  baseIndexArr: Int32Array,
  index: number
): void {
  if (deferredQueued[index] || table.resolved[index]) return;
  const bi = baseIndexArr[index];
  if (bi < 0 || !table.resolved[bi]) return;
  deferredQueued[index] = 1;
  readyDeferred.push(index);
}

export function promoteReadyInPackDependents(
  queue: InPackDependencyQueue,
  resolvedIndex: number,
  readyDeferred: number[],
  deferredQueued: Uint8Array,
  table: PackEntryTable,
  baseIndexArr: Int32Array
): void {
  let waitingEntry = queue.waitHeadByBase[resolvedIndex];
  if (waitingEntry < 0) return;

  queue.waitHeadByBase[resolvedIndex] = -1;
  while (waitingEntry >= 0) {
    const nextWaitingEntry = queue.nextWaitByEntry[waitingEntry];
    queue.nextWaitByEntry[waitingEntry] = -1;
    enqueueReadyDeferred(readyDeferred, deferredQueued, table, baseIndexArr, waitingEntry);
    waitingEntry = nextWaitingEntry;
  }
}
