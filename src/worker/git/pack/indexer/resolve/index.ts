/**
 * Delta resolution and idx writing (Pass 2).
 *
 * Processes entries from the scan result in pack-offset order, resolves delta
 * chains, computes OIDs, and writes standard Git idx v2 plus logical-reference
 * sidecar artifacts to R2.
 *
 * Processing in offset order naturally satisfies the OFS_DELTA dependency
 * ordering (bases are always at lower offsets). REF_DELTA entries are first
 * given every chance to resolve against later in-pack deltas; only the
 * remaining unresolved roots fall back to the active pack snapshot.
 *
 * A byte-budgeted LRU holds expanded bases. Pure OFS packs can also keep
 * compressed ancestors for replay when their live spans fit the same budget.
 * Otherwise evicted bases are rebuilt through buffered pack reads.
 */

import type { MemoContext } from "@/worker/cache";
import { bytesEqual } from "@/worker/common/bytes";
import { bytesToHex } from "@/worker/common/hex";
import { computeOidBytes, objTypeCode } from "@/worker/git/core/objects";
import { applyGitDelta } from "@/worker/git/object-store/delta";
import { findOidRunInIdx } from "@/worker/git/object-store/candidates";
import { parseIdxView } from "@/worker/git/object-store/idxView";
import type { IdxView } from "@/worker/git/object-store/types";
import { ensureMemo, typeCodeToObjectType } from "@/worker/git/object-store/support";
import type { PreparedPackRefIndex } from "@/worker/git/pack/refIndex";
import { packIndexKey, packRefsKey } from "@/worker/keys";

import { searchOffsetIndex, getRefBaseOidAt } from "../types";
import type { PackEntryTable, ResolveOptions, ResolveResult } from "../types";
import { buildOidSortedEntryIndices, writeIdxV2 } from "../writeIdx";

import { drainReadyDeferredQueue } from "./deferred";
import {
  createInPackDependencyQueue,
  enqueueReadyDeferred,
  promoteReadyInPackDependents,
  registerInPackDependency,
} from "./dependencies";
import { throwIfAborted } from "./errors";
import { readExternalBaseObject } from "./externalBase";
import { resolveDeltaEntry, storeOid } from "./helpers";
import { PayloadLRU } from "./payloadCache";
import { inflateFromReader, SequentialReader, type OfsReplay } from "./reader";
import {
  createRefBaseLookup,
  enqueueWaitingRefDelta,
  promoteWaitingRefDeltas,
  type RefBaseLookup,
} from "./refLookup";
import type { InPackDependencyQueue } from "./dependencies";

const DEFAULT_LRU_BUDGET = 32 * 1024 * 1024; // 32 MiB
const DEFAULT_CHUNK_SIZE = 4_194_304; // 4 MiB — larger chunks reduce R2 reads during resolve
const RESOLVE_PROGRESS_STEPS = 20;

function emitResolveProgress(
  onProgress: ResolveOptions["onProgress"],
  resolved: number,
  total: number
): void {
  if (!onProgress || total <= 0) return;
  const percent = Math.round((resolved / total) * 100);
  if (resolved >= total) {
    onProgress(`Resolving deltas: 100% (${total}/${total}), done.\n`);
    return;
  }
  onProgress(`Resolving deltas: ${percent}% (${resolved}/${total})\r`);
}

export async function resolveDeltasAndWriteIdx(opts: ResolveOptions): Promise<ResolveResult> {
  const { env, packKey, packSize, log, scanResult, repoId, lruBudget } = opts;
  const { table, objectCount, packChecksum } = scanResult;
  const initialResolvedCount = scanResult.resolvedCount;
  const unresolvedCount = objectCount - initialResolvedCount;

  if (opts.existingIdxView) {
    validateExistingIdxView(opts.existingIdxView, objectCount, packSize, packChecksum);
    seedEntryOidsFromExistingIdx(scanResult, opts.existingIdxView);
  }

  const resolveCacheCtx = ensureResolveCacheContext(
    opts.cacheCtx,
    repoId,
    opts.activeCatalog,
    opts.limiter
  );
  // Keep lazy external-base state local even when the caller reuses its options.
  const resolveOpts: ResolveOptions = { ...opts, cacheCtx: resolveCacheCtx };

  log.info("resolve:start", { objectCount, unresolvedCount });
  throwIfAborted(opts.signal, log, "resolve:start");
  if (unresolvedCount === 0) {
    return await writeAndParseIdx(resolveOpts, packKey, packSize, table, objectCount, packChecksum);
  }
  opts.onProgress?.(`Resolving deltas: 0% (0/${unresolvedCount})\r`);

  const baseIndex = new Int32Array(objectCount).fill(-1);
  // All entries follow the pack header. A nonzero last-use offset therefore
  // also tells us which entries are bases, including late REF_DELTA promotions.
  const deadlines = new Uint32Array(objectCount);
  const ofsOnly = scanResult.refDeltaCount === 0;
  // Every OFS base is known before the first inflate, including mixed packs.
  for (let i = 0; i < objectCount; i++) {
    if (table.types[i] !== 6) continue;
    const base = searchOffsetIndex(table.offsets, table.ofsBaseOffsets[i]);
    if (base < 0) {
      throw new Error(
        `resolve: OFS_DELTA at offset ${table.offsets[i]} references unknown base offset ${table.ofsBaseOffsets[i]}`
      );
    }
    if (base >= i) throw new Error(`resolve: OFS_DELTA base is not ready for entry ${i}`);
    baseIndex[i] = base;
    deadlines[base] = table.offsets[i];
  }

  const chunkSize = opts.chunkSize ?? DEFAULT_CHUNK_SIZE;
  const payloadBudget = lruBudget ?? DEFAULT_LRU_BUDGET;
  // Without exact OFS replay, lend up to a quarter of the payload budget
  // to aligned replay pages. The two readers retain one window each.
  const pageReserve = Math.min(
    Math.floor(payloadBudget / 4),
    2 * chunkSize,
    Math.max(0, packSize - 2 * chunkSize)
  );
  // A single forward window already covers a small pack. Backfill can skip
  // blob bases and whole blob delta chains, so its live set differs too.
  const ofsReplay =
    ofsOnly && !opts.existingIdxView && packSize > chunkSize
      ? planOfsReplay(table, baseIndex, deadlines, payloadBudget, pageReserve)
      : undefined;
  const expandedBudget = payloadBudget - (ofsReplay?.peakBytes ?? pageReserve);
  const pageBytes = chunkSize + (ofsReplay ? 0 : pageReserve);
  const lru = new PayloadLRU(expandedBudget, objectCount);
  log.debug("resolve:replay-budget", {
    packKey,
    expandedBudget,
    compressedBytes: ofsReplay?.peakBytes ?? 0,
    pageBytes,
  });
  const progressInterval = Math.max(1, Math.floor(unresolvedCount / RESOLVE_PROGRESS_STEPS));
  // Two readers: one for the main sequential pass, one for rematerialization
  // and deferred work so cache misses do not trash the main pass window.
  const seqReader = new SequentialReader(
    env,
    packKey,
    packSize,
    chunkSize,
    opts.limiter,
    opts.countSubrequest,
    log,
    opts.signal,
    ofsReplay
  );
  const auxReader = seqReader.createReplayReader(pageBytes);

  if (ofsOnly) {
    // OFS bases always precede their children. Once the last direct child
    // has consumed a base, that child can stand on its own in the cache.
    // Pinning the entire ancestry until the final descendant would evict
    // the actual inputs for other, interleaved chains.
    lru.setDeadlines(deadlines);
    await seqReader.preload(table.offsets[0]);

    let resolved = initialResolvedCount;
    for (let i = 0; i < objectCount; i++) {
      throwIfAborted(opts.signal, log, "resolve:ofs-main");
      lru.setCurrentOffset(table.offsets[i]);
      if (table.resolved[i]) {
        await cacheResolvedBaseIfNeeded(
          table,
          i,
          deadlines,
          lru,
          seqReader,
          !!opts.existingIdxView
        );
        continue;
      }
      const bi = baseIndex[i];
      if (bi < 0 || !table.resolved[bi]) {
        throw new Error(`resolve: OFS_DELTA base is not ready for entry ${i}`);
      }
      await resolveDeltaEntry({
        index: i,
        resolveOpts,
        table,
        lru,
        deltaReader: seqReader,
        baseReader: auxReader,
        baseIndex,
        deadlines,
        refLookup: null,
      });
      if (ofsReplay) {
        releaseOfsAncestors(table, baseIndex, ofsReplay.lastUse, i, ofsReplay.entries);
      }
      resolved++;
      logResolveProgress(
        log,
        opts.onProgress,
        resolved,
        initialResolvedCount,
        unresolvedCount,
        progressInterval
      );
    }

    if (resolved !== objectCount) {
      throw new Error(`resolve: ${objectCount - resolved} objects could not be resolved`);
    }
    return await writeAndParseIdx(resolveOpts, packKey, packSize, table, objectCount, packChecksum);
  }

  // Mixed packs need two kinds of dependency bookkeeping:
  // 1) REF_DELTA entries whose base OID is not mapped to an in-pack entry yet.
  //    Those stay in `refLookup` until some later resolution publishes the OID.
  // 2) Deltas whose in-pack base entry is already known but not resolved yet.
  //    Those register in the dependency queue so a late base can wake them in
  //    O(children) time without rescanning the whole deferred set.
  const refLookup = createRefBaseLookup(scanResult);
  const dependencyQueue = createInPackDependencyQueue(objectCount);
  buildMixedDependencies(
    scanResult,
    baseIndex,
    deadlines,
    refLookup,
    dependencyQueue,
    opts.existingIdxView
  );
  // Use the same waiting lists for scanned and later-resolved bases. Visit
  // scanned entries backwards to preserve the last matching duplicate.
  for (let i = objectCount - 1; i >= 0; i--) {
    if (table.resolved[i]) promoteWaitingRefDeltas(refLookup, i, table, baseIndex, deadlines);
  }
  propagateDeadlines(table, objectCount, baseIndex, deadlines);
  lru.setDeadlines(deadlines);
  await seqReader.preload(table.offsets[0]);

  const deferred: number[] = [];
  const deferredQueued = new Uint8Array(objectCount);
  const readyDeferred: number[] = [];
  let resolved = initialResolvedCount;

  for (let i = 0; i < objectCount; i++) {
    throwIfAborted(opts.signal, log, "resolve:mixed-main");
    lru.setCurrentOffset(table.offsets[i]);

    if (table.resolved[i]) {
      await cacheResolvedBaseIfNeeded(table, i, deadlines, lru, seqReader, !!opts.existingIdxView);
      continue;
    }

    const bi = baseIndex[i];
    // An unknown REF base can still be a later in-pack entry. Defer external
    // lookup until the in-pack promotion path is done.
    if (bi < 0 || !table.resolved[bi]) {
      deferred.push(i);
      continue;
    }

    await resolveDeltaEntry({
      index: i,
      resolveOpts,
      table,
      lru,
      deltaReader: seqReader,
      baseReader: auxReader,
      baseIndex,
      deadlines,
      refLookup,
      dependencyQueue,
      readyDeferred,
      deferredQueued,
    });
    resolved++;
    logResolveProgress(
      log,
      opts.onProgress,
      resolved,
      initialResolvedCount,
      unresolvedCount,
      progressInterval
    );
  }

  for (const index of deferred) {
    enqueueReadyDeferred(readyDeferred, deferredQueued, table, baseIndex, index);
  }

  resolved = await drainReadyDeferredQueue({
    readyDeferred,
    deferredQueued,
    resolved,
    initialResolvedCount,
    totalUnresolved: unresolvedCount,
    log,
    resolveOpts,
    table,
    lru,
    reader: auxReader,
    refLookup,
    dependencyQueue,
    baseIndex,
    deadlines,
  });

  for (const index of deferred) {
    throwIfAborted(opts.signal, log, "resolve:external-fallback");
    if (table.resolved[index]) continue;

    const bi = baseIndex[index];
    if (bi >= 0) {
      // This entry now has an in-pack base and just needs the shared deferred
      // drain to pick it up. Re-enqueue it instead of treating it as a thin
      // pack external-base case.
      enqueueReadyDeferred(readyDeferred, deferredQueued, table, baseIndex, index);
      continue;
    }

    // Still no in-pack base after all promotions. At this point a REF_DELTA is
    // a true thin-pack external lookup, so fall back to the active catalog.
    const baseOid = bytesToHex(getRefBaseOidAt(scanResult.refBaseOids, index));
    const baseObj = await readExternalBaseObject(resolveOpts, baseOid);
    if (!baseObj) continue;

    lru.setCurrentOffset(table.offsets[index]);
    const deltaPayload = await inflateFromReader(auxReader, table, index);
    throwIfAborted(opts.signal, log, "resolve:external-fallback");
    const result = applyGitDelta(baseObj.payload, deltaPayload);
    if (result.length !== table.decompressedSizes[index]) {
      throw new Error(
        `resolve: deferred delta result size mismatch at offset ${table.offsets[index]} (expected ${table.decompressedSizes[index]}, got ${result.length})`
      );
    }

    if (opts.existingIdxView) {
      table.resolved[index] = 1;
    } else {
      storeOid(table, index, await computeOidBytes(baseObj.type, result));
    }
    table.objectTypes[index] = objTypeCode(baseObj.type);
    scanResult.refsBuilder?.recordObject(index, baseObj.type, result);
    promoteWaitingRefDeltas(
      refLookup,
      index,
      table,
      baseIndex,
      deadlines,
      readyDeferred,
      deferredQueued
    );
    promoteReadyInPackDependents(
      dependencyQueue,
      index,
      readyDeferred,
      deferredQueued,
      table,
      baseIndex
    );
    if (deadlines[index]) {
      lru.set(index, { type: baseObj.type, payload: result });
    }
    resolved++;
    logResolveProgress(
      log,
      opts.onProgress,
      resolved,
      initialResolvedCount,
      unresolvedCount,
      progressInterval
    );
    resolved = await drainReadyDeferredQueue({
      readyDeferred,
      deferredQueued,
      resolved,
      initialResolvedCount,
      totalUnresolved: unresolvedCount,
      log,
      resolveOpts,
      table,
      lru,
      reader: auxReader,
      refLookup,
      dependencyQueue,
      baseIndex,
      deadlines,
    });
  }

  resolved = await drainReadyDeferredQueue({
    readyDeferred,
    deferredQueued,
    resolved,
    initialResolvedCount,
    totalUnresolved: unresolvedCount,
    log,
    resolveOpts,
    table,
    lru,
    reader: auxReader,
    refLookup,
    dependencyQueue,
    baseIndex,
    deadlines,
  });

  if (resolved !== objectCount) {
    throw new Error(`resolve: ${objectCount - resolved} objects could not be resolved`);
  }

  return await writeAndParseIdx(resolveOpts, packKey, packSize, table, objectCount, packChecksum);
}

// Every OFS entry has at most one parent, always earlier in pack order.
// Only ancestors of the current entry can expire here. The same walk sizes
// the cache before resolution and releases the actual bytes after use.
function releaseOfsAncestors(
  table: PackEntryTable,
  baseIndex: Int32Array,
  lastUse: Uint32Array,
  index: number,
  entries?: OfsReplay["entries"]
): number {
  let released = 0;
  let parent = baseIndex[index];
  while (parent >= 0 && lastUse[parent] === table.offsets[index]) {
    released += table.spanEnds[parent] - table.offsets[parent] - table.headerLens[parent];
    if (entries) entries[parent] = undefined;
    parent = baseIndex[parent];
  }
  return released;
}

function planOfsReplay(
  table: PackEntryTable,
  baseIndex: Int32Array,
  deadlines: Uint32Array,
  payloadBudget: number,
  pageReserve: number
): OfsReplay | undefined {
  // Don't spend memory on compressed copies if all directly needed expanded
  // bases fit already. The last child consumes its parent before caching itself.
  let expanded = 0;
  for (let i = 0; i < table.count; i++) {
    const parent = baseIndex[i];
    if (parent >= 0 && deadlines[parent] === table.offsets[i]) {
      expanded -= table.decompressedSizes[parent];
    }
    if (deadlines[i]) expanded += table.decompressedSizes[i];
    if (expanded > payloadBudget - pageReserve) break;
  }
  if (expanded <= payloadBudget - pageReserve) return undefined;

  // A compressed delta is only useful with its entire chain. Keep ancestors
  // through their final descendant, independently of expanded LRU deadlines.
  // Reserve the exact peak and leave at least a quarter for hot expanded bases
  // so long chains need not be reinflated for every child.
  const lastUse = deadlines.slice();
  propagateDeadlines(table, table.count, baseIndex, lastUse);
  let live = 0;
  let peakBytes = 0;
  for (let i = 0; i < table.count; i++) {
    if (lastUse[i]) {
      live += table.spanEnds[i] - table.offsets[i] - table.headerLens[i];
      if (live > payloadBudget * 0.75) return undefined;
      peakBytes = Math.max(peakBytes, live);
    } else {
      live -= releaseOfsAncestors(table, baseIndex, lastUse, i);
    }
  }
  return { peakBytes, lastUse, entries: new Array<Uint8Array | undefined>(table.count) };
}

function buildMixedDependencies(
  scanResult: ResolveOptions["scanResult"],
  baseIndex: Int32Array,
  deadlines: Uint32Array,
  refLookup: RefBaseLookup,
  dependencyQueue: InPackDependencyQueue,
  existingIdxView?: IdxView
): void {
  const { table, objectCount } = scanResult;
  for (let i = 0; i < objectCount; i++) {
    if (table.resolved[i]) continue;

    if (table.types[i] === 7) {
      // Backfill can resolve a same-pack REF by its already known idx row.
      const base = existingIdxView ? findSamePackRefBaseEntry(scanResult, existingIdxView, i) : -1;
      if (base < 0) {
        enqueueWaitingRefDelta(refLookup, scanResult.refBaseOids, i);
        continue;
      }
      baseIndex[i] = base;
      deadlines[base] = Math.max(deadlines[base], table.offsets[i]);
    }

    // Each delta has one base and is registered once, in this pass only.
    const base = baseIndex[i];
    if (base >= 0 && !table.resolved[base]) registerInPackDependency(dependencyQueue, base, i);
  }
}

function findSamePackRefBaseEntry(
  scanResult: ResolveOptions["scanResult"],
  existingIdxView: IdxView,
  entryIndex: number
): number {
  const baseOid = getRefBaseOidAt(scanResult.refBaseOids, entryIndex);
  const run = findOidRunInIdx(existingIdxView, baseOid);
  if (!run) return -1;

  let firstDeltaBase = -1;
  let sawCurrentEntry = false;
  for (let scanIndex = run.startIndex; scanIndex <= run.endIndex; scanIndex++) {
    const baseOffset = existingIdxView.offsets[scanIndex];
    const baseEntry = searchOffsetIndex(scanResult.table.offsets, baseOffset);
    if (baseEntry < 0) continue;
    if (baseEntry === entryIndex) {
      sawCurrentEntry = true;
      continue;
    }
    if (scanResult.table.types[baseEntry] < 6) return baseEntry;
    if (firstDeltaBase < 0) firstDeltaBase = baseEntry;
  }

  // If the current REF_DELTA is itself in this duplicate-OID run, then the
  // base OID equals the entry's final OID. Without a full-object duplicate in
  // the target pack, another delta in the same run may still depend on the true
  // external base. Let external fallback resolve that acyclic base instead of
  // manufacturing a same-pack dependency cycle.
  return sawCurrentEntry ? -1 : firstDeltaBase;
}

function seedEntryOidsFromExistingIdx(
  scanResult: ResolveOptions["scanResult"],
  existingIdxView: IdxView
): void {
  const { table, objectCount } = scanResult;
  // The idx already has a permutation in pack order. A one-to-one comparison
  // also rejects duplicate offsets that would otherwise leave one row unset.
  for (let entryIndex = 0; entryIndex < objectCount; entryIndex++) {
    const oidIndex = existingIdxView.sortedOffsetIndices[entryIndex];
    if (existingIdxView.offsets[oidIndex] !== table.offsets[entryIndex]) {
      throw new Error("resolve: existing idx view mismatch with scanned pack offsets");
    }
    table.oids.set(
      existingIdxView.rawNames.subarray(oidIndex * 20, oidIndex * 20 + 20),
      entryIndex * 20
    );
  }
}

function propagateDeadlines(
  table: ResolveOptions["scanResult"]["table"],
  objectCount: number,
  baseIndex: Int32Array,
  deadlines: Uint32Array
): void {
  // The initial dependency graph only knows about OFS_DELTA edges and REF_DELTA
  // edges whose base already resolved during the scan pass. A reverse sweep is
  // enough to push each entry's last-needed offset into its in-pack base chain
  // without rewalking ancestors for every node.
  for (let i = objectCount - 1; i >= 0; i--) {
    if (table.resolved[i]) continue;
    const bi = baseIndex[i];
    if (bi < 0) continue;
    const neededUntil = Math.max(table.offsets[i], deadlines[i]);
    if (deadlines[bi] < neededUntil) deadlines[bi] = neededUntil;
  }
}

async function cacheResolvedBaseIfNeeded(
  table: PackEntryTable,
  index: number,
  deadlines: Uint32Array,
  lru: PayloadLRU,
  reader: SequentialReader,
  refsOnlyBackfill: boolean
): Promise<void> {
  if (!deadlines[index] || lru.get(index)) return;
  const t = typeCodeToObjectType(table.objectTypes[index]);
  if (!t) return;
  if (refsOnlyBackfill && t === "blob") return;
  const payload = await inflateFromReader(reader, table, index);
  lru.set(index, { type: t, payload });
}

function logResolveProgress(
  log: ResolveOptions["log"],
  onProgress: ResolveOptions["onProgress"],
  resolved: number,
  initialResolvedCount: number,
  unresolvedCount: number,
  progressInterval: number
): void {
  const newlyResolved = resolved - initialResolvedCount;
  if (newlyResolved > 0 && newlyResolved % 10000 === 0) {
    log.debug("resolve:progress", { resolved: newlyResolved, total: unresolvedCount });
  }
  if (
    newlyResolved > 0 &&
    (newlyResolved % progressInterval === 0 || newlyResolved === unresolvedCount)
  ) {
    emitResolveProgress(onProgress, newlyResolved, unresolvedCount);
  }
}

function ensureResolveCacheContext(
  cacheCtx: MemoContext | undefined,
  repoId: string,
  activeCatalog: ResolveOptions["activeCatalog"],
  limiter: ResolveOptions["limiter"]
): MemoContext {
  const resolvedCacheCtx: MemoContext = cacheCtx ?? {};

  ensureMemo(resolvedCacheCtx, repoId);
  resolvedCacheCtx.memo = resolvedCacheCtx.memo || {};
  if (!resolvedCacheCtx.memo.limiter) {
    // External-base reads must share the caller's limiter/budget. If they
    // silently allocate their own memo state here, the receive path can exceed
    // platform limits without the main request noticing.
    resolvedCacheCtx.memo.limiter = limiter;
  }
  if (activeCatalog) {
    // The caller-supplied snapshot is the authority for this resolve pass. If
    // the memo already holds older pack-catalog state, thin-pack validation
    // must not drift back to it when external bases are resolved.
    resolvedCacheCtx.memo.packCatalog = activeCatalog;
  }
  return resolvedCacheCtx;
}

function validateExistingIdxView(
  idxView: IdxView,
  objectCount: number,
  packSize: number,
  packChecksum: Uint8Array
): void {
  if (
    idxView.count !== objectCount ||
    idxView.packSize !== packSize ||
    !bytesEqual(idxView.packChecksum, packChecksum)
  ) {
    throw new Error("resolve: existing idx view mismatch with resolved pack");
  }
}

async function putPackIdx(opts: ResolveOptions, idxBuf: Uint8Array): Promise<void> {
  const idxKey = packIndexKey(opts.packKey);
  throwIfAborted(opts.signal, opts.log, "resolve:put-pack-idx");
  // Count the idx write under the same request budget as the pack reads. R2
  // writes are subject to the same platform request limits in practice, so
  // skipping them here makes the validation numbers too optimistic.
  opts.countSubrequest();
  await opts.limiter.run("r2:put-pack-idx", async () => {
    await opts.env.REPO_BUCKET.put(idxKey, idxBuf);
  });
}

async function putPackRefs(
  opts: ResolveOptions,
  refs: PreparedPackRefIndex,
  verified?: Uint8Array
): Promise<void> {
  const refsKey = packRefsKey(opts.packKey);
  throwIfAborted(opts.signal, opts.log, "resolve:put-pack-refs");
  opts.log.info("ref-index:write-start", {
    packKey: opts.packKey,
    refsKey,
    bytes: refs.refIndexBytes,
    refCount: refs.refCount,
  });
  opts.countSubrequest();
  try {
    await opts.limiter.run("r2:put-pack-refs", async () => {
      // R2 requires a known length. Keep the one put under the limiter and
      // let its reader apply backpressure before expanding another chunk.
      const stream = new FixedLengthStream(refs.refIndexBytes);
      const writer = stream.writable.getWriter();
      const upload = opts.env.REPO_BUCKET.put(refsKey, stream.readable);
      const write = (async () => {
        for (const chunk of refs.chunks(verified)) {
          throwIfAborted(opts.signal, opts.log, "resolve:put-pack-refs");
          await writer.write(chunk);
        }
        await writer.close();
      })();
      try {
        await Promise.all([upload, write]);
      } catch (error) {
        // A rejected put can strand a blocked writer. A failed writer must
        // also terminate the upload before staged-artifact cleanup can run.
        await Promise.allSettled([
          stream.readable.cancel(error),
          writer.abort(error),
          upload,
          write,
        ]);
        throw error;
      }
    });
  } catch (error) {
    opts.log.error("ref-index:write-error", {
      packKey: opts.packKey,
      refsKey,
      error: String(error),
    });
    throw error;
  }
  opts.log.info("ref-index:write-complete", {
    packKey: opts.packKey,
    refsKey,
    bytes: refs.refIndexBytes,
  });
}

async function writeAndParseIdx(
  opts: ResolveOptions,
  packKey: string,
  packSize: number,
  table: ResolveOptions["scanResult"]["table"],
  objectCount: number,
  packChecksum: Uint8Array
): Promise<ResolveResult> {
  throwIfAborted(opts.signal, opts.log, "resolve:write-idx");
  opts.onProgress?.("Writing pack index\n");
  let idxBytes = 0;
  let idxView = opts.existingIdxView;
  const sortedIndices = buildOidSortedEntryIndices(table, objectCount);
  const refsOnlyReceive = opts.checkConnectivity && objectCount === 0;

  if (opts.writeIdx !== false) {
    const idxBuf = await writeIdxV2(table, objectCount, packChecksum, sortedIndices);
    idxBytes = idxBuf.byteLength;
    throwIfAborted(opts.signal, opts.log, "resolve:write-idx");
    if (!refsOnlyReceive) await putPackIdx(opts, idxBuf);
    idxView = parseIdxView(packKey, idxBuf, packSize);
    if (!idxView) throw new Error("resolve: failed to parse generated idx");
  }

  if (!idxView) {
    throw new Error("resolve: existing idx view is required when idx writing is disabled");
  }
  validateExistingIdxView(idxView, objectCount, packSize, packChecksum);

  const refsBuilder = opts.scanResult.refsBuilder;
  if (!refsBuilder) {
    throw new Error("resolve: pack reference builder is required to write .refs");
  }

  const refsResult = refsBuilder.prepare({
    table,
    objectCount,
    sortedIndices,
    packBytes: packSize,
    packChecksum: idxView.packChecksum,
    idxChecksum: idxView.idxChecksum,
  });
  // Validate outside the upload's limiter slot. Checking older objects can
  // itself need R2. No proof is inferred from indexing or compaction alone.
  const verified = await opts.checkConnectivity?.(idxView, refsResult.newRefs);
  throwIfAborted(opts.signal, opts.log, "resolve:write-pack-refs");
  let refIndexBytes = 0;
  if (refsOnlyReceive || (opts.checkConnectivity && !verified)) {
    opts.log.debug("resolve:skip-staged-refs", { packKey, objectCount, rejected: !verified });
  } else {
    opts.onProgress?.("Writing pack reference index\n");
    await putPackRefs(opts, refsResult, verified);
    refIndexBytes = refsResult.refIndexBytes;
  }

  opts.log.info("resolve:done", {
    objectCount,
    idxBytes,
    refIndexBytes,
  });
  return {
    objectCount,
    idxBytes,
    refIndexBytes,
    idxView,
    newRefs: refsResult.newRefs,
  };
}
