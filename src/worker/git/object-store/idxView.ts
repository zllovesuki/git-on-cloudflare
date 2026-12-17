import type { MemoContext } from "@/worker/cache";
import type { IdxView } from "./types";

import { bytesToHex, createLogger, hexToBytes } from "@/worker/common";
import { packIndexKey } from "@/worker/keys";
import { countSubrequest, getLimiter } from "@/worker/git/operations/limits";
import { readR2Bytes } from "@/worker/git/stream";
import { logOnce } from "./support";

const IDX_VIEW_CACHE_MAX_BYTES = 16 * 1024 * 1024;
const IDX_TRAILER_BYTES = 40;
const UINT32_SPAN = 0x1_0000_0000;
type CachedIdxView = {
  view: IdxView;
  bytes: number;
};

const idxViewCache = new Map<string, CachedIdxView>();
let idxViewCacheBytes = 0;

export function estimateIdxViewBytes(view: IdxView): number {
  return (
    view.fanout.byteLength +
    view.rawNames.byteLength +
    view.offsets.byteLength +
    view.nextOffsetByIndex.byteLength +
    view.sortedOffsetIndices.byteLength +
    view.packChecksum.byteLength +
    view.idxChecksum.byteLength
  );
}

function touchIdxViewCache(key: string, value: IdxView) {
  const existing = idxViewCache.get(key);
  if (existing) {
    idxViewCache.delete(key);
    idxViewCacheBytes -= existing.bytes;
  }

  const bytes = estimateIdxViewBytes(value);
  // The request-local memo already pins hot idx views for the lifetime of one
  // request. The global cache is only a cross-request accelerator, so cap it by
  // bytes instead of entry count to avoid a few large idx files crowding out the
  // worker heap.
  if (bytes > IDX_VIEW_CACHE_MAX_BYTES) return;

  idxViewCache.set(key, { view: value, bytes });
  idxViewCacheBytes += bytes;

  while (idxViewCacheBytes > IDX_VIEW_CACHE_MAX_BYTES) {
    const firstKey = idxViewCache.keys().next().value;
    if (!firstKey) break;
    const first = idxViewCache.get(firstKey);
    idxViewCache.delete(firstKey);
    idxViewCacheBytes -= first?.bytes ?? 0;
  }
}

export function getOidHexAt(view: IdxView, index: number): string {
  const start = index * 20;
  return bytesToHex(view.rawNames.subarray(start, start + 20));
}

function compareOidAt(view: IdxView, index: number, needle: Uint8Array, needleStart = 0): number {
  const start = index * 20;
  for (let i = 0; i < 20; i++) {
    const diff = view.rawNames[start + i] - needle[needleStart + i];
    if (diff !== 0) return diff;
  }
  return 0;
}

function readUint64AsNumber(dv: DataView, pos: number): number {
  const hi = dv.getUint32(pos, false);
  const lo = dv.getUint32(pos + 4, false);
  const value = hi * UINT32_SPAN + lo;
  if (!Number.isSafeInteger(value)) {
    throw new Error(
      `idx: 64-bit offset 0x${hi.toString(16)}${lo.toString(16).padStart(8, "0")} exceeds safe integer support`
    );
  }
  return value;
}

/**
 * Binary search for the entry index at a given pack byte offset.
 * Returns the entry index, or undefined if not found.
 */
export function findOffsetIndex(view: IdxView, offset: number): number | undefined {
  const { sortedOffsetIndices, offsets } = view;
  let lo = 0;
  let hi = sortedOffsetIndices.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const index = sortedOffsetIndices[mid];
    const position = offsets[index];
    if (position === offset) return index;
    if (position < offset) lo = mid + 1;
    else hi = mid - 1;
  }
  return undefined;
}

export function getNextOffsetByIndex(view: IdxView, index: number): number | undefined {
  if (index < 0 || index >= view.count) return undefined;
  return view.nextOffsetByIndex[index];
}

export function findOidIndexFromBytes(view: IdxView, needle: Uint8Array, needleStart = 0): number {
  if (needleStart < 0 || needleStart + 20 > needle.byteLength) return -1;

  const first = needle[needleStart];
  const lo = first === 0 ? 0 : view.fanout[first - 1] || 0;
  const hi = (view.fanout[first] || 0) - 1;
  if (hi < lo) return -1;

  let left = lo;
  let right = hi;
  while (left <= right) {
    const mid = (left + right) >> 1;
    const cmp = compareOidAt(view, mid, needle, needleStart);
    if (cmp === 0) return mid;
    if (cmp < 0) left = mid + 1;
    else right = mid - 1;
  }
  return -1;
}

/**
 * Canonicalize an existing idx hit. A local sidecar edge can name a different
 * duplicate row than binary search, but the graph must visit their OID once.
 * Unique entries need only the preceding comparison. A long duplicate run
 * uses a lower-bound search so repeated references never rescan that run.
 */
export function firstOidIndexInRun(view: IdxView, index: number): number {
  const start = index * 20;
  if (index === 0 || compareOidAt(view, index - 1, view.rawNames, start) !== 0) return index;

  let left = 0;
  let right = index - 1;
  while (left < right) {
    const mid = (left + right) >>> 1;
    if (compareOidAt(view, mid, view.rawNames, start) < 0) left = mid + 1;
    else right = mid;
  }
  return left;
}

export function findOidIndex(view: IdxView, oid: string | Uint8Array): number {
  const needle = typeof oid === "string" ? hexToBytes(oid.toLowerCase()) : oid;
  if (needle.length !== 20) return -1;
  return findOidIndexFromBytes(view, needle);
}

export function parseIdxView(
  packKey: string,
  idxBuf: Uint8Array,
  packSize: number
): IdxView | undefined {
  if (!Number.isSafeInteger(packSize) || packSize < 20) {
    throw new Error(`idx: unsupported pack size ${packSize}`);
  }
  if (idxBuf.byteLength < 8 + 256 * 4 + IDX_TRAILER_BYTES) return undefined;
  if (!(idxBuf[0] === 0xff && idxBuf[1] === 0x74 && idxBuf[2] === 0x4f && idxBuf[3] === 0x63)) {
    return undefined;
  }
  const dv = new DataView(idxBuf.buffer, idxBuf.byteOffset, idxBuf.byteLength);
  const version = dv.getUint32(4, false);
  if (version !== 2 && version !== 3) return undefined;

  const fanout = new Uint32Array(256);
  let pos = 8;
  for (let i = 0; i < 256; i++) {
    fanout[i] = dv.getUint32(pos, false);
    pos += 4;
  }

  const count = fanout[255] || 0;
  const namesStart = pos;
  const namesEnd = namesStart + count * 20;
  const crcsStart = namesEnd;
  const crcsEnd = crcsStart + count * 4;
  const offsetsStart = crcsEnd;
  const offsetsEnd = offsetsStart + count * 4;
  const largeOffsetsStart = offsetsEnd;
  const largeOffsetsLimit = idxBuf.byteLength - IDX_TRAILER_BYTES;
  if (namesEnd > idxBuf.byteLength || offsetsEnd > largeOffsetsLimit) return undefined;

  // Copy the name table into its own buffer so the cache does not keep the
  // full idx object alive just to service OID binary searches.
  const rawNames = idxBuf.slice(namesStart, namesEnd);
  const offsets = new Float64Array(count);
  for (let i = 0; i < count; i++) {
    const u32 = dv.getUint32(offsetsStart + i * 4, false);
    if (u32 & 0x80000000) {
      const li = u32 & 0x7fffffff;
      const largeOffsetPos = largeOffsetsStart + li * 8;
      if (largeOffsetPos + 8 > largeOffsetsLimit) return undefined;
      offsets[i] = readUint64AsNumber(dv, largeOffsetPos);
    } else {
      offsets[i] = u32 >>> 0;
    }
  }

  // Keep the offsets in OID order. A permutation of the rows also lets us
  // search in pack order without storing a second copy of each 64-bit offset.
  const sortedOffsetIndices = new Uint32Array(count);
  for (let i = 0; i < count; i++) sortedOffsetIndices[i] = i;
  sortedOffsetIndices.sort((a, b) => offsets[a] - offsets[b]);

  const nextOffsetByIndex = new Float64Array(count);
  for (let i = 0; i < count; i++) {
    const nextOffset = i + 1 < count ? offsets[sortedOffsetIndices[i + 1]] : packSize - 20;
    nextOffsetByIndex[sortedOffsetIndices[i]] = nextOffset;
  }

  return {
    packKey,
    count,
    fanout,
    rawNames,
    offsets,
    nextOffsetByIndex,
    sortedOffsetIndices,
    packSize,
    packChecksum: idxBuf.slice(idxBuf.byteLength - IDX_TRAILER_BYTES, idxBuf.byteLength - 20),
    idxChecksum: idxBuf.slice(idxBuf.byteLength - 20),
  };
}

export async function loadIdxView(
  env: Env,
  packKey: string,
  cacheCtx: MemoContext | undefined,
  packSize: number
): Promise<IdxView | undefined> {
  if (cacheCtx) cacheCtx.memo ??= {};
  const memo = cacheCtx?.memo;
  const memoView = memo?.idxViews?.get(packKey);
  if (memoView?.packSize === packSize) return memoView;
  if (memoView) memo?.idxViews?.delete(packKey);

  // The last entry ends at packSize - 20. A stale catalog size must never
  // displace the correct view or join a load for a different size.
  const key = `${packKey}\0${packSize}`;
  let view = idxViewCache.get(key)?.view;
  if (!view) {
    const pending = memo?.idxViewPromises?.get(key);
    if (pending) return pending;

    // Keep the connection slot through the body read. Concurrent membership
    // probes share both the R2 request and the parsed index.
    const log = createLogger(env.LOG_LEVEL, { service: "PackedIdxView" });
    const inflight = getLimiter(cacheCtx).run("r2:get-pack-idx", async () => {
      if (!countSubrequest(cacheCtx)) {
        logOnce(cacheCtx, "packed-idx-soft-budget-warned", () => {
          log.warn("soft-budget-exhausted", { op: "r2:get-pack-idx", packKey });
        });
      }
      const object = await env.REPO_BUCKET.get(packIndexKey(packKey));
      if (!object) return undefined;
      return parseIdxView(packKey, await readR2Bytes(object), packSize);
    });
    if (memo) {
      memo.idxViewPromises ??= new Map();
      memo.idxViewPromises.set(key, inflight);
    }
    try {
      view = await inflight;
    } finally {
      memo?.idxViewPromises?.delete(key);
    }
    if (!view) return undefined;
  }

  touchIdxViewCache(key, view);
  if (memo) {
    memo.idxViews ??= new Map();
    memo.idxViews.set(packKey, view);
  }
  return view;
}
