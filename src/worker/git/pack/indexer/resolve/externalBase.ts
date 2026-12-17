import type { PackedObjectReadResult, PackedObjectResult } from "@/worker/git/object-store/types";

import { bytesToHex, hexToBytes } from "@/worker/common/hex";
import {
  candidateFromIndex,
  findOidRunInIdx,
  type IndexedPackSource,
  type PackedObjectCandidate,
} from "@/worker/git/object-store/candidates";
import { loadIdxView } from "@/worker/git/object-store/idxView";
import { materializePackedObjectCandidate } from "@/worker/git/object-store/materialize";
import { readObject } from "@/worker/git/object-store/store";

import type { ResolveOptions } from "../types";

import { throwIfAborted } from "./errors";

// The indexer's primary LRU is indexed by entry number in the incoming pack.
// Thin-pack bases have no such number. Keep a smaller OID cache for the resolve
// pass, and cap its entry count as well so tiny objects cannot grow it forever.
const EXTERNAL_BASE_CACHE_BYTES = 4 * 1024 * 1024;
const EXTERNAL_BASE_CACHE_ENTRIES = 512;

export type ExternalBaseCache = {
  /** Catalog slots are loaded on first use. A null slot has no usable index. */
  sources: Array<IndexedPackSource | null | undefined>;
  objects: Map<string, PackedObjectResult>;
  bytes: number;
};

function cacheExternalBase(cache: ExternalBaseCache, object: PackedObjectResult, budget: number) {
  const bytes = object.payload.byteLength;
  // An identity REF_DELTA may have populated this OID while resolving its base.
  if (bytes > budget || cache.objects.has(object.oid)) return;
  while (cache.bytes + bytes > budget || cache.objects.size >= EXTERNAL_BASE_CACHE_ENTRIES) {
    const oldest = cache.objects.values().next().value;
    if (!oldest) break;
    cache.objects.delete(oldest.oid);
    cache.bytes -= oldest.payload.byteLength;
  }
  cache.objects.set(object.oid, object);
  cache.bytes += bytes;
}

async function materializeExternalBaseCandidate(
  opts: ResolveOptions,
  candidate: PackedObjectCandidate,
  visited: Set<string>
): Promise<PackedObjectReadResult> {
  return await materializePackedObjectCandidate({
    env: opts.env,
    candidate,
    limiter: opts.limiter,
    countSubrequest: opts.countSubrequest,
    log: opts.log,
    cyclePolicy: "miss",
    resolveRefBase: async (baseOid, nextVisited) => {
      return await readExternalBaseObject(opts, baseOid, nextVisited);
    },
    visited,
    signal: opts.signal,
    checkAborted: (stage) => throwIfAborted(opts.signal, opts.log, stage),
  });
}

/**
 * Resolve a thin-pack base from the caller-supplied catalog snapshot.
 *
 * Backfill must exclude the target pack even when ordinary object reads could
 * resolve it. A newer duplicate may be an unusable REF_DELTA whose base lives
 * in the target pack being backfilled.
 * Try every duplicate candidate in snapshot order and accept the first one
 * whose delta chain materializes without crossing back into the excluded target.
 */
export async function readExternalBaseObject(
  opts: ResolveOptions,
  oid: string | Uint8Array,
  visited = new Set<string>()
): Promise<PackedObjectReadResult> {
  const oidHex = typeof oid === "string" ? oid.toLowerCase() : bytesToHex(oid);
  const catalog = opts.activeCatalog ?? opts.cacheCtx?.memo?.packCatalog;
  if (!catalog) {
    return await readObject(opts.env, opts.repoId, oidHex, opts.cacheCtx, visited);
  }

  // A normal request memo may contain an object from the excluded target.
  // Keep this snapshot's resolution policy and payloads local.
  const cache: ExternalBaseCache = (opts.externalBases ??= {
    sources: [],
    objects: new Map(),
    bytes: 0,
  });
  const cached = cache.objects.get(oidHex);
  if (cached) {
    cache.objects.delete(oidHex);
    cache.objects.set(oidHex, cached);
    return cached;
  }

  const oidBytes = typeof oid === "string" ? hexToBytes(oidHex) : oid;
  let candidates = 0;
  for (let packSlot = 0; packSlot < catalog.length; packSlot++) {
    const { packKey, packBytes } = catalog[packSlot];
    if (packKey === opts.packKey) continue;
    let source = cache.sources[packSlot];
    if (source === undefined) {
      throwIfAborted(opts.signal, opts.log, "resolve:external-base-idx");
      const idx = await loadIdxView(opts.env, packKey, opts.cacheCtx, packBytes);
      source = idx ? { packKey, packBytes, idx } : null;
      cache.sources[packSlot] = source;
      opts.log.debug("resolve:external-base-idx", { packKey, packSlot, found: !!idx });
    }
    if (!source) continue;

    const run = findOidRunInIdx(source.idx, oidBytes);
    if (!run) continue;
    for (let index = run.startIndex; index <= run.endIndex; index++) {
      const candidate = candidateFromIndex(source, packSlot, index, oidHex);
      if (!candidate) continue;
      candidates++;
      const object = await materializeExternalBaseCandidate(opts, candidate, visited);
      if (!object) continue;

      const budget = Math.min(
        opts.lruBudget ?? EXTERNAL_BASE_CACHE_BYTES,
        EXTERNAL_BASE_CACHE_BYTES
      );
      cacheExternalBase(cache, object, budget);
      opts.log.debug("resolve:external-base-hit", { oid: oidHex, packKey, packSlot, candidates });
      return object;
    }
  }

  opts.log.debug("resolve:external-base-miss", {
    oid: oidHex,
    candidates,
    excludedPackKey: opts.packKey,
  });
  return undefined;
}
