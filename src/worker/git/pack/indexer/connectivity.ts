/**
 * Prove connectivity from updated tips across the staged and active packs.
 * Unreferenced objects can be incomplete even in a successfully received
 * pack. Only a completed walk or a saved proof for this exact row permits
 * skipping its descendants.
 *
 * Return one proof byte per staged idx row for the new reference index.
 * Existing sidecars are immutable throughout the receive.
 */

import type { CacheContext, RequestMemo } from "@/worker/cache";
import type { GitObjectType } from "@/worker/git/core/objects";
import type { IdxView, PackCatalogRow } from "@/worker/git/object-store/types";
import { bytesToHex, hexToBytes, zeroOid } from "@/worker/common/hex";
import { parseCommitRefs, parseTagTarget } from "@/worker/git/core/object-parse";
import { objTypeCode } from "@/worker/git/core/objects";
import { findOidIndex, getOidHexAt, loadIdxView } from "@/worker/git/object-store/idxView";
import { readObjectBounded } from "@/worker/git/object-store/store";
import { typeCodeToObjectType } from "@/worker/git/object-store/support";
import {
  getPackRefObjectType,
  getPackRefRawRefAt,
  isPackRefVerified,
  loadPackRefView,
  parseTreeClosureRefs,
  type PackRefViewLoadResult,
} from "@/worker/git/pack/refIndex";
import { isResolveAbortedError } from "./resolve/errors";

import type { ConnectivityCheckOptions } from "./types";

const MAX_TAG_DEPTH = 8;
const CONNECTED = 1;
const CHECKING_OR_FAILED = 2;

type ActivePack = {
  idx: IdxView;
  state: Uint8Array;
  refs?: PackRefViewLoadResult;
  legacyTypes?: Uint8Array;
};

type ActiveRow = {
  pack: ActivePack;
  index: number;
  type: GitObjectType;
  legacyRefs?: string[];
  stagedTarget?: number;
};

// Staged edges already carry local idx positions. Keep them numeric through
// the walk, allocating an active row only when crossing out of the new pack.
type WalkRow = number | ActiveRow;

function validChild(parent: GitObjectType, offset: number, child: GitObjectType): boolean {
  if (parent === "commit") return child === (offset === 0 ? "tree" : "commit");
  // The logical graph excludes gitlinks and records tree children as OIDs.
  return parent === "tree" && (child === "blob" || child === "tree");
}

export async function runPackConnectivityCheck(
  opts: ConnectivityCheckOptions
): Promise<Uint8Array> {
  const {
    env,
    repoId,
    newPackKey,
    newIdxView,
    newRefs,
    newPackSize,
    activeCatalog,
    commands,
    statuses,
    log,
    cacheCtx,
    signal,
  } = opts;

  const newRow: PackCatalogRow = {
    packKey: newPackKey,
    kind: "receive",
    state: "active",
    tier: 0,
    seqLo: 0,
    seqHi: 0,
    objectCount: newIdxView.count,
    packBytes: newPackSize,
    idxBytes: 0, // not needed for lookup
    createdAt: Date.now(),
    supersededBy: null,
  };

  // Keep staged-pack visibility scoped to this connectivity pass. The receive
  // path may reuse the caller cache context after a rejection, so leaking the
  // staged pack into the shared memo would make later reads observe an
  // uncommitted pack as if it were active.
  const scopedCacheCtx = createScopedConnectivityCacheContext(
    cacheCtx,
    repoId,
    [newRow, ...activeCatalog],
    newPackKey,
    newIdxView
  );

  const state = new Uint8Array(newIdxView.count);
  const activePacks: Array<ActivePack | undefined> = [];
  // A staged target may occur in thousands of versions of the same tree.
  // Cache its proven kind, so each use can still check its own edge type.
  const activeTargetTypes = new Uint8Array(newRefs.externalCount);

  async function readLegacyRow(pack: ActivePack, index: number): Promise<ActiveRow | undefined> {
    const knownType = typeCodeToObjectType(pack.legacyTypes?.[index] ?? 0);
    if (knownType && pack.state[index]) return { pack, index, type: knownType };

    // Pre-sidecar packs need an actual Git read. A blob has no children, so
    // even a nonempty blob's type-only preview is sufficient. Retain parsed
    // edges on the DFS stack instead of pinning all inflated legacy objects.
    const oid = getOidHexAt(pack.idx, index);
    signal?.throwIfAborted();
    const object = await readObjectBounded(env, repoId, oid, scopedCacheCtx, 0);
    scopedCacheCtx.memo?.packedObjects?.clear();
    signal?.throwIfAborted();
    if (!object) {
      log.warn("connectivity:legacy-object-missing", { packKey: pack.idx.packKey, oid });
      return undefined;
    }
    const { type } = object;
    pack.legacyTypes ??= new Uint8Array(pack.idx.count);
    pack.legacyTypes[index] = objTypeCode(type);
    if (object.type === "blob") return { pack, index, type };
    if (object.type === "tag") {
      const tag = parseTagTarget(object.payload);
      return tag ? { pack, index, type, legacyRefs: [tag.targetOid] } : undefined;
    }
    if (object.type === "commit") {
      const { tree, parents } = parseCommitRefs(object.payload);
      return tree ? { pack, index, type, legacyRefs: [tree, ...parents] } : undefined;
    }
    return { pack, index, type, legacyRefs: parseTreeClosureRefs(object.payload) };
  }

  // Open each active index on demand. Load its graph only on the first hit,
  // remembering a legacy miss as well so it costs one probe for the pack.
  async function findActive(oid: Uint8Array): Promise<ActiveRow | undefined> {
    for (let slot = 0; slot < activeCatalog.length; slot++) {
      const { packKey, packBytes } = activeCatalog[slot];
      if (slot === activePacks.length) {
        signal?.throwIfAborted();
        const idx = await loadIdxView(env, packKey, scopedCacheCtx, packBytes);
        signal?.throwIfAborted();
        if (idx) log.debug("connectivity:active-index", { packKey, objectCount: idx.count });
        else log.warn("connectivity:missing-active-index", { packKey });
        activePacks.push(idx ? { idx, state: new Uint8Array(idx.count) } : undefined);
      }
      const pack = activePacks[slot];
      if (!pack) continue;
      const index = findOidIndex(pack.idx, oid);
      if (index < 0) continue;
      if (!pack.refs) {
        pack.refs = await loadPackRefView(env, packKey, pack.idx, scopedCacheCtx, signal);
        signal?.throwIfAborted();
        if (pack.refs.type === "Invalid") {
          log.warn("connectivity:invalid-ref-index", { packKey, reason: pack.refs.reason });
        } else if (pack.refs.type === "Missing") {
          log.debug("connectivity:legacy-pack", { packKey });
        } else {
          log.debug("connectivity:active-graph", { packKey });
        }
      }
      if (pack.refs.type === "Invalid") return undefined;
      if (pack.refs.type === "Missing") return readLegacyRow(pack, index);
      const { view } = pack.refs;
      const type = getPackRefObjectType(view, index);
      if (!type) return undefined;
      if (isPackRefVerified(view, index)) pack.state[index] = CONNECTED;
      return { pack, index, type };
    }
    return undefined;
  }

  function objectType(row: WalkRow): GitObjectType | undefined {
    return typeof row === "number" ? newRefs.getObjectType(row) : row.type;
  }

  function rawRefAt(row: WalkRow, offset: number): Uint8Array | undefined {
    if (typeof row === "number") return newRefs.getRawRefAt(row, offset);
    if (row.pack.refs?.type === "Ready") {
      return getPackRefRawRefAt(row.pack.refs.view, row.index, offset);
    }
    const oid = row.legacyRefs?.[offset];
    return oid ? hexToBytes(oid) : undefined;
  }

  function rowState(row: WalkRow): number {
    return typeof row === "number" ? state[row] : row.pack.state[row.index];
  }

  function mark(row: WalkRow, value: number): void {
    if (typeof row === "number") {
      state[row] = value;
    } else {
      row.pack.state[row.index] = value;
      if (value === CONNECTED && row.stagedTarget !== undefined) {
        activeTargetTypes[row.stagedTarget] = objTypeCode(row.type);
      }
    }
  }

  // Depth can span several packs. Grow the DFS stacks with the path and
  // share completed rows across commands. A failed path stays failed, while
  // siblings which already finished are still valid for a different ref.
  async function checkGraph(root: WalkRow, ref: string): Promise<boolean> {
    if (rowState(root)) return rowState(root) === CONNECTED;
    const stack: WalkRow[] = [root];
    const nextEdge = [0];
    mark(root, CHECKING_OR_FAILED);
    while (stack.length > 0) {
      const top = stack.length - 1;
      const row = stack[top];
      const type = objectType(row);
      const offset = nextEdge[top]++;
      let child: WalkRow | undefined;
      let raw: Uint8Array | undefined;
      if (typeof row === "number") {
        const local = newRefs.getRefIndexAt(row, offset);
        if (local !== undefined && local < 0) {
          // External edges use the negative encoding of an interned target.
          const target = -1 - local;
          const known = typeCodeToObjectType(activeTargetTypes[target]);
          if (known) {
            if (type && validChild(type, offset, known)) continue;
            log.warn("connectivity:invalid-child", { ref, type, offset, childType: known });
            return false;
          }
          raw = newRefs.getRawRefAt(row, offset);
          if (!raw) return false;
          child = await findActive(raw);
          if (child) child.stagedTarget = target;
        } else {
          child = local;
        }
      } else {
        raw = rawRefAt(row, offset);
        if (raw) {
          // An earlier incomplete object can become valid when this push
          // supplies the missing descendant. Always consult the staged idx.
          const staged = findOidIndex(newIdxView, raw);
          child = staged >= 0 ? staged : await findActive(raw);
        }
      }

      if (child === undefined) {
        if (raw) {
          log.warn("connectivity:missing-child", { ref, child: bytesToHex(raw), offset });
          return false;
        }
        // Slot zero of a commit must be its tree. Blobs and empty trees
        // have no edges. Only command targets can be annotated tags.
        if (!type || type === "tag" || (type === "commit" && offset === 0)) {
          log.warn("connectivity:invalid-object", { ref, type });
          return false;
        }
        mark(row, CONNECTED);
        stack.pop();
        nextEdge.pop();
        continue;
      }

      const childType = objectType(child);
      if (!type || !childType || !validChild(type, offset, childType)) {
        log.warn("connectivity:invalid-child", { ref, type, offset, childType });
        return false;
      }
      if (rowState(child) === CONNECTED) {
        if (typeof child !== "number" && child.stagedTarget !== undefined) {
          activeTargetTypes[child.stagedTarget] = objTypeCode(childType);
        }
        continue;
      }
      if (rowState(child) === CHECKING_OR_FAILED) return false;
      mark(child, CHECKING_OR_FAILED);
      stack.push(child);
      nextEdge.push(0);
    }
    return true;
  }

  async function checkTarget(oid: string, ref: string): Promise<boolean> {
    // Even a proven tag has to be peeled. The eight-hop cap applies to the
    // entire chain across pack boundaries, independently for each command.
    const stagedTags: number[] = [];
    let raw = hexToBytes(oid);
    for (let hops = 0; hops <= MAX_TAG_DEPTH; hops++) {
      const index = findOidIndex(newIdxView, raw);
      const row = index >= 0 ? index : await findActive(raw);
      if (row === undefined) return false;
      if (objectType(row) !== "tag") {
        if (!(await checkGraph(row, ref))) return false;
        for (const tag of stagedTags) state[tag] = CONNECTED;
        return true;
      }
      if (typeof row === "number") stagedTags.push(row);
      const target = rawRefAt(row, 0);
      if (!target) return false;
      raw = target;
    }
    log.warn("connectivity:tag-depth-exceeded", { ref, oid });
    return false;
  }

  try {
    for (let i = 0; i < commands.length; i++) {
      signal?.throwIfAborted();
      const { ref, newOid } = commands[i];
      if (!statuses[i]?.ok || newOid === zeroOid()) continue;

      try {
        if (await checkTarget(newOid, ref)) continue;
        log.warn("connectivity:disconnected", { ref, oid: newOid });
      } catch (e) {
        // Disconnects cancel the whole receive. Do not translate them into a
        // missing-object result and continue loading the remaining indexes.
        signal?.throwIfAborted();
        if (isResolveAbortedError(e) || (e instanceof Error && e.name === "AbortError")) throw e;
        log.warn("connectivity:check-error", { ref, error: String(e) });
      }
      statuses[i] = { ref, ok: false, msg: "missing-objects" };
    }
  } finally {
    syncScopedSubrequestBudget(cacheCtx, scopedCacheCtx);
  }
  // An unfinished or rejected path must never be published as a proof.
  for (let index = 0; index < state.length; index++) {
    if (state[index] !== CONNECTED) state[index] = 0;
  }
  return state;
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function createScopedConnectivityCacheContext(
  cacheCtx: CacheContext,
  repoId: string,
  packCatalog: PackCatalogRow[],
  newPackKey: string,
  newIdxView: ConnectivityCheckOptions["newIdxView"]
): CacheContext {
  const parentMemo = cacheCtx.memo;
  const sameRepo = !parentMemo?.repoId || parentMemo.repoId === repoId;
  const childMemo: RequestMemo = {
    repoId,
    subreqBudget: parentMemo?.subreqBudget,
    limiter: parentMemo?.limiter,
    flags: parentMemo?.flags ? new Set(parentMemo.flags) : undefined,
    // Clone only the request-scoped idx memo. Packed object results and pack
    // catalog snapshots intentionally do not cross this boundary because those
    // would make later reads observe the staged pack after this validation
    // scope has ended.
    idxViews: sameRepo && parentMemo?.idxViews ? new Map(parentMemo.idxViews) : new Map(),
  };

  childMemo.packCatalog = packCatalog;
  childMemo.idxViews!.set(newPackKey, newIdxView);

  return {
    req: cacheCtx.req,
    ctx: cacheCtx.ctx,
    memo: childMemo,
  };
}

function syncScopedSubrequestBudget(parent: CacheContext, child: CacheContext): void {
  if (child.memo?.subreqBudget === undefined) return;
  parent.memo = parent.memo || {};
  // Only the soft budget is synchronized back out. The scoped pack catalog and
  // staged-pack idx view must stay isolated so a rejected receive cannot leak
  // uncommitted visibility into the caller's memo.
  parent.memo.subreqBudget = child.memo.subreqBudget;
}
