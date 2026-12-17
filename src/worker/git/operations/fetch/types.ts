import type { CacheContext } from "@/worker/cache";
import type { IndexedPackSource } from "@/worker/git/object-store/candidates";
import type { PackCatalogRow } from "@/worker/git/object-store/types";

export type OrderedPackSnapshotEntry = IndexedPackSource;

export type OrderedPackSnapshot = {
  packs: OrderedPackSnapshotEntry[];
  /** Older rows in the same immutable catalog, in order. Only fetch can defer them. */
  remaining?: readonly PackCatalogRow[];
};

/**
 * Unique logical objects in the order selected from one immutable snapshot.
 * Only the first `count` positions are live. A pack slot is relative to the
 * snapshot, so sorting or filtering that snapshot invalidates the selection.
 */
export type SelectedPackEntries = {
  packSlots: Uint32Array;
  entryIndices: Uint32Array;
  count: number;
};

export type ServeUploadPackPlan = {
  type: "Serve";
  repoId: string;
  snapshot: OrderedPackSnapshot;
  neededOids: string[];
  ackOids: string[];
  signal?: AbortSignal;
  cacheCtx?: CacheContext;
};

export type UploadPackPlan =
  | ServeUploadPackPlan
  | {
      type: "RepositoryNotReady";
    };
