import type { CacheContext } from "@/worker/cache";
import type { Logger } from "@/worker/common/logger";
import type {
  OrderedPackSnapshot,
  OrderedPackSnapshotEntry,
  SelectedPackEntries,
} from "@/worker/git/operations/fetch/types";

import { BinaryHeap } from "@/worker/common/heap";
import { loadActivePackCatalog, loadIdxView } from "@/worker/git/object-store";

export type SnapshotLoadResult =
  | {
      type: "Ready";
      snapshot: OrderedPackSnapshot;
    }
  | {
      type: "RepositoryNotReady";
      reason: "no-active-packs" | "snapshot-missing-idx";
    };

export async function loadOrderedPackSnapshot(
  env: Env,
  repoId: string,
  cacheCtx: CacheContext | undefined,
  log: Logger,
  incremental = false
): Promise<SnapshotLoadResult> {
  const rows = await loadActivePackCatalog(env, repoId, cacheCtx);
  if (rows.length === 0) {
    return {
      type: "RepositoryNotReady",
      reason: "no-active-packs",
    };
  }

  // The catalog is newest first. A fast-forward often needs only the pack
  // containing the new tip and the one containing its parent. Keep the rest
  // of this exact catalog available for older edges and physical delta bases.
  return extendPackSnapshot(
    env,
    { packs: [], remaining: rows },
    cacheCtx,
    log,
    incremental ? 2 : rows.length
  );
}

export async function extendPackSnapshot(
  env: Env,
  snapshot: OrderedPackSnapshot,
  cacheCtx: CacheContext | undefined,
  log: Logger,
  count: number,
  signal?: AbortSignal
): Promise<SnapshotLoadResult> {
  const remaining = snapshot.remaining ?? [];
  const packs = snapshot.packs.slice();
  const take = Math.min(count, remaining.length);
  let idxMemoHits = 0;
  for (let i = 0; i < take; i++) {
    signal?.throwIfAborted();
    const row = remaining[i];
    if (cacheCtx?.memo?.idxViews?.has(row.packKey)) idxMemoHits++;

    const idx = await loadIdxView(env, row.packKey, cacheCtx, row.packBytes);
    if (!idx) {
      log.warn("stream:plan:snapshot-missing-idx", { packKey: row.packKey });
      return {
        type: "RepositoryNotReady",
        reason: "snapshot-missing-idx",
      };
    }

    packs.push({
      packKey: row.packKey,
      packBytes: row.packBytes,
      idx,
    });
  }

  log.info("stream:plan:snapshot", {
    packs: packs.length,
    idxLoads: take,
    idxMemoHits,
    idxMemoMisses: take - idxMemoHits,
    deferred: remaining.length - take,
  });

  return {
    type: "Ready",
    snapshot: take === remaining.length ? { packs } : { packs, remaining: remaining.slice(take) },
  };
}

/**
 * Merge the sorted .idx name tables for compaction and legacy clones. Ties
 * keep the first source in snapshot order. During compaction the source packs
 * must be the leading slots, before any fallbacks used to resolve delta bases.
 */
export function selectUniquePackEntries(packs: OrderedPackSnapshotEntry[]): SelectedPackEntries {
  const cursors = new Uint32Array(packs.length);
  const heap = new BinaryHeap<number>(
    (left, right) =>
      compareRawOid(packs[left].idx, cursors[left], packs[right].idx, cursors[right]) ||
      left - right
  );
  let capacity = 0;
  for (let slot = 0; slot < packs.length; slot++) {
    const { count } = packs[slot].idx;
    if (count) heap.push(slot);
    capacity += count;
  }

  const packSlots = new Uint32Array(capacity);
  const entryIndices = new Uint32Array(capacity);
  let count = 0;
  while (!heap.isEmpty()) {
    const slot = heap.pop()!;
    const idx = packs[slot].idx;
    const index = cursors[slot]++;
    if (
      count === 0 ||
      compareRawOid(idx, index, packs[packSlots[count - 1]].idx, entryIndices[count - 1]) !== 0
    ) {
      packSlots[count] = slot;
      entryIndices[count] = index;
      count++;
    }
    if (cursors[slot] < idx.count) heap.push(slot);
  }
  return { packSlots, entryIndices, count };
}

function compareRawOid(
  leftView: OrderedPackSnapshotEntry["idx"],
  leftIndex: number,
  rightView: OrderedPackSnapshotEntry["idx"],
  rightIndex: number
): number {
  const leftStart = leftIndex * 20;
  const rightStart = rightIndex * 20;
  for (let byteIndex = 0; byteIndex < 20; byteIndex++) {
    const diff =
      leftView.rawNames[leftStart + byteIndex] - rightView.rawNames[rightStart + byteIndex];
    if (diff !== 0) return diff;
  }
  return 0;
}
