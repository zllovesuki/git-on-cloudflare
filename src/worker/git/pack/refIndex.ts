import type { CacheContext } from "@/worker/cache";
import type { GitObjectType } from "@/worker/git/core";
import type { IndexedPackSource } from "@/worker/git/object-store/candidates";
import type { IdxView } from "@/worker/git/object-store/types";

import { bytesEqual, bytesToHex, createLogger, hexToBytes } from "@/worker/common";
import { parseCommitRefs, parseTagTarget } from "@/worker/git/core/object-parse";
import { OidLookup } from "@/worker/git/core/oidLookup";
import { typeCodeToObjectType } from "@/worker/git/object-store/support";
import { countSubrequest, getLimiter } from "@/worker/git/operations/limits";
import { readR2Bytes, readR2Chunks } from "@/worker/git/stream";
import { packRefsKey } from "@/worker/keys";
import { CRC32_INIT, crc32Finish, crc32Update } from "./indexer/inflateCursor";
import { buildOidSortedEntryIndices } from "./indexer/writeIdx";
import type { PackEntryTable } from "./indexer/types";

const PACK_REF_MAGIC = 0x50524546; // "PREF"
const PACK_REF_VERSION = 2;
const PACK_REF_HEADER_BYTES = 4 + 4 + 4 + 8 + 20 + 20;
const VERIFIED = 0x80;
const EDGE_BYTES = 4;
const CRC_BYTES = 4;
const OID_BYTES = 20;
const PACK_REF_VIEW_CACHE_MAX_BYTES = 16 * 1024 * 1024;
const UINT32_SPAN = 0x1_0000_0000;
const UNRECORDED = UINT32_SPAN - 1;
const REFS_PER_PAGE = 4096;
const REFS_PER_CHUNK = 16_384;

type PackRefValidationKind = "corrupt" | "stale";
export type { PackRefIndexStatus } from "@/shared/git/types";

type PackRefInvalidResult = {
  type: "Invalid";
  kind: PackRefValidationKind;
  reason: string;
};

type PackRefMetadata = {
  packKey: string;
  objectCount: number;
  /** In v2 the high bit of each logical type byte records verified connectivity. */
  typeCodes: Uint8Array;
  /** Big-endian uint32 edge positions, in idx OID order. */
  refStartsView: DataView;
};

type CompactLayout = {
  refCount: number;
  externalCount: number;
};

type CompactRefs = {
  localOids: Uint8Array;
  edges: DataView[];
  external: Uint8Array[];
  byteLength: number;
};

type PackRefMetadataResult =
  | { type: "Ready"; metadata: PackRefMetadata; compact?: CompactLayout }
  | PackRefInvalidResult;

type RefPages = {
  pages: Array<Uint16Array | Uint32Array>;
  byteLength: number;
};

export type PackRefView = PackRefMetadata &
  (
    | { compact: CompactRefs }
    | {
        compact?: undefined;
        /** v1 has flat OIDs or a dictionary interned while streaming. */
        rawRefs: Uint8Array;
        interned?: RefPages;
      }
  );

export type PackRefBuildResult = {
  bytes: Uint8Array;
  objectCount: number;
  refCount: number;
  refIndexBytes: number;
};

type PackRefBuildOptions = {
  table: PackEntryTable;
  objectCount: number;
  sortedIndices?: Uint32Array;
  packBytes: number;
  packChecksum: Uint8Array;
  idxChecksum: Uint8Array;
};

/** Read logical edges during receive, before connectivity is known. */
export type StagedPackRefs = {
  readonly externalCount: number;
  getObjectType(oidIndex: number): GitObjectType | undefined;
  /**
   * Staged idx position, or undefined at end. External targets use -1 - target
   * so connectivity can memoize active-pack membership by distinct target.
   */
  getRefIndexAt(oidIndex: number, refOffset: number): number | undefined;
  getRawRefAt(oidIndex: number, refOffset: number): Uint8Array | undefined;
};

export type PreparedPackRefIndex = {
  refCount: number;
  refIndexBytes: number;
  newRefs: StagedPackRefs;
  /** One byte per idx row, with 1 for a proved row and 0 for unknown. */
  chunks(verified?: Uint8Array): Generator<Uint8Array>;
};

export type PackRefSnapshotEntry = IndexedPackSource & { refs: PackRefView };

export type PackRefSnapshotLoadResult =
  | {
      type: "Ready";
      packs: PackRefSnapshotEntry[];
    }
  | {
      type: "Missing";
      packs: Array<{
        packKey: string;
        packBytes: number;
        reason: "missing" | PackRefValidationKind;
        detail?: string;
      }>;
    };

export type PackRefViewLoadResult =
  | {
      type: "Ready";
      view: PackRefView;
    }
  | {
      type: "Missing";
      reason: "missing";
    }
  | PackRefInvalidResult;

type CachedPackRefView = {
  view: PackRefView;
  bytes: number;
};

const packRefViewCache = new Map<string, CachedPackRefView>();
let packRefViewCacheBytes = 0;

function getPackRefViewCacheKey(packKey: string, idx: IdxView): string {
  return `${packKey}\0${idx.packSize}\0${bytesToHex(idx.idxChecksum)}`;
}

function estimatePackRefViewBytes(view: PackRefView): number {
  if (view.compact) {
    // A cached v2 view can outlive the idx cache entry supplying its OIDs.
    return packRefMetadataBytes(view.objectCount) + view.compact.byteLength;
  }
  return (
    packRefMetadataBytes(view.objectCount) +
    view.rawRefs.byteLength +
    (view.interned?.byteLength ?? 0)
  );
}

function packRefMetadataBytes(objectCount: number): number {
  return PACK_REF_HEADER_BYTES + objectCount + (objectCount + 1) * 4;
}

function touchPackRefViewCache(cacheKey: string, view: PackRefView): void {
  const existing = packRefViewCache.get(cacheKey);
  if (existing) {
    packRefViewCache.delete(cacheKey);
    packRefViewCacheBytes -= existing.bytes;
  }

  const bytes = estimatePackRefViewBytes(view);
  if (bytes > PACK_REF_VIEW_CACHE_MAX_BYTES) return;

  packRefViewCache.set(cacheKey, { view, bytes });
  packRefViewCacheBytes += bytes;

  while (packRefViewCacheBytes > PACK_REF_VIEW_CACHE_MAX_BYTES) {
    const firstKey = packRefViewCache.keys().next().value;
    if (!firstKey) break;
    const first = packRefViewCache.get(firstKey);
    packRefViewCache.delete(firstKey);
    packRefViewCacheBytes -= first?.bytes ?? 0;
  }
}

function writeUint64(dv: DataView, pos: number, value: number): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`ref-index: unsupported 64-bit value ${value}`);
  }
  const hi = Math.floor(value / UINT32_SPAN);
  const lo = value >>> 0;
  dv.setUint32(pos, hi, false);
  dv.setUint32(pos + 4, lo, false);
}

function readUint64(dv: DataView, pos: number): number {
  const hi = dv.getUint32(pos, false);
  const lo = dv.getUint32(pos + 4, false);
  const value = hi * UINT32_SPAN + lo;
  if (!Number.isSafeInteger(value)) {
    throw new Error("ref-index: pack byte count exceeds safe integer support");
  }
  return value;
}

function invalid(kind: PackRefValidationKind, reason: string): PackRefInvalidResult {
  return { type: "Invalid", kind, reason };
}

function isValidObjectTypeCode(typeCode: number): boolean {
  return typeCodeToObjectType(typeCode) !== null;
}

function visitTreeClosureRawRefs(
  payload: Uint8Array,
  visit: (rawRefs: Uint8Array, oidStart: number) => void
): void {
  let cursor = 0;

  while (cursor < payload.length) {
    const modeStart = cursor;
    while (cursor < payload.length && payload[cursor] !== 0x20) cursor++;
    if (cursor >= payload.length || cursor === modeStart)
      throw new Error("ref-index: malformed tree mode");

    const modeEnd = cursor;
    cursor++;
    while (cursor < payload.length && payload[cursor] !== 0x00) cursor++;

    const oidStart = cursor + 1;
    if (oidStart + OID_BYTES > payload.length || cursor === modeEnd + 1)
      throw new Error("ref-index: malformed tree entry");

    if (!isGitlinkMode(payload, modeStart, modeEnd)) {
      visit(payload, oidStart);
    }
    cursor = oidStart + OID_BYTES;
  }
}

/**
 * Parse tree child references used by fetch closure planning. Gitlinks are
 * mode 160000 entries and point at commits in another repository, so they must
 * not become required objects in the superproject's pack closure.
 */
export function parseTreeClosureRefs(payload: Uint8Array): string[] {
  const out: string[] = [];
  visitTreeClosureRawRefs(payload, (rawRefs, offset) => {
    out.push(bytesToHex(rawRefs.subarray(offset, offset + OID_BYTES)));
  });
  return out;
}

function isGitlinkMode(payload: Uint8Array, modeStart: number, modeEnd: number): boolean {
  const gitlinkMode = "160000";
  if (modeEnd - modeStart !== gitlinkMode.length) return false;
  for (let index = 0; index < gitlinkMode.length; index++) {
    if (payload[modeStart + index] !== gitlinkMode.charCodeAt(index)) return false;
  }
  return true;
}

/** Shared children of successive trees cost one small integer per occurrence. */
class RefPool {
  private readonly pages: RefPages["pages"] = [];
  readonly targets = new OidLookup(0);
  edgeCount = 0;

  append(bytes: Uint8Array, offset: number): void {
    if (this.edgeCount >= UNRECORDED) throw new Error("ref-index: too many logical refs");
    const pageOffset = this.edgeCount % REFS_PER_PAGE;
    if (pageOffset === 0) {
      // A page can introduce at most one new ID per edge. Once a page could
      // cross 16 bits, use wider pages without copying any earlier edges.
      const fits = this.targets.count + REFS_PER_PAGE <= 0x1_0000;
      this.pages.push(fits ? new Uint16Array(REFS_PER_PAGE) : new Uint32Array(REFS_PER_PAGE));
    }
    this.pages[this.pages.length - 1][pageOffset] = this.targets.intern(bytes, offset);
    this.edgeCount++;
  }

  finish(): RefPages {
    let byteLength = 0;
    for (const page of this.pages) byteLength += page.byteLength;
    return { pages: this.pages, byteLength };
  }
}

function targetAt(refs: RefPages, edge: number): number {
  const page = refs.pages[Math.floor(edge / REFS_PER_PAGE)];
  return page[edge % REFS_PER_PAGE];
}

export class PackRefsBuilder {
  // Edges arrive in resolution order, which can differ from both pack and
  // OID order. Give each entry a span into the append-only pool.
  private readonly refStartsByEntry: Uint32Array;
  private readonly refCountsByEntry: Uint32Array;
  private readonly pool = new RefPool();

  constructor(objectCount: number) {
    this.refStartsByEntry = new Uint32Array(objectCount);
    this.refCountsByEntry = new Uint32Array(objectCount).fill(UNRECORDED);
  }

  recordObject(index: number, type: GitObjectType, payload: Uint8Array): void {
    const start = this.pool.edgeCount;
    if (type === "tree") {
      visitTreeClosureRawRefs(payload, (bytes, offset) => this.pool.append(bytes, offset));
    } else if (type === "commit") {
      // Use the same headers as legacy graph checks. Slot zero is always
      // the root tree. A malformed commit cannot substitute its first parent.
      const { tree, parents } = parseCommitRefs(payload);
      if (tree) {
        this.pool.append(hexToBytes(tree), 0);
        for (const parent of parents) this.pool.append(hexToBytes(parent), 0);
      }
    } else if (type === "tag") {
      const tag = parseTagTarget(payload);
      if (tag) this.pool.append(hexToBytes(tag.targetOid), 0);
    }
    this.refStartsByEntry[index] = start;
    this.refCountsByEntry[index] = this.pool.edgeCount - start;
  }

  recordBlob(index: number): void {
    this.refCountsByEntry[index] = 0;
  }

  /** Finalize the graph before receive verifies the rows reachable from updated refs. */
  prepare(args: PackRefBuildOptions): PreparedPackRefIndex {
    const { objectCount, table } = args;
    const sortedIndices = args.sortedIndices ?? buildOidSortedEntryIndices(table, objectCount);
    if (sortedIndices.length !== objectCount || this.refCountsByEntry.length !== objectCount) {
      throw new Error("ref-index: mismatched entry count");
    }
    const { refStartsByEntry, refCountsByEntry } = this;
    const header = new Uint8Array(packRefMetadataBytes(objectCount));
    const dv = new DataView(header.buffer);
    let pos = 0;

    dv.setUint32(pos, PACK_REF_MAGIC, false);
    pos += 4;
    dv.setUint32(pos, PACK_REF_VERSION, false);
    pos += 4;
    dv.setUint32(pos, objectCount, false);
    pos += 4;
    writeUint64(dv, pos, args.packBytes);
    pos += 8;
    header.set(args.packChecksum, pos);
    pos += OID_BYTES;
    header.set(args.idxChecksum, pos);
    pos += OID_BYTES;

    const typeCodes = header.subarray(pos, pos + objectCount);
    pos += objectCount;
    // Map a referenced OID to its first local idx row once. Connectivity can
    // then follow repeated edges without searching the idx or slicing an OID.
    const targets = this.pool.targets;
    const targetIndices = new Int32Array(targets.count).fill(-1);
    let refCount = 0;
    for (let oidIndex = 0; oidIndex < objectCount; oidIndex++) {
      const entryIndex = sortedIndices[oidIndex];
      const typeCode = table.objectTypes[entryIndex];
      if (!isValidObjectTypeCode(typeCode)) {
        throw new Error(`ref-index: unresolved object type for entry ${entryIndex}`);
      }
      const count = refCountsByEntry[entryIndex];
      if (count === UNRECORDED) {
        throw new Error(`ref-index: missing logical refs for entry ${entryIndex}`);
      }
      const target = targets.get(table.oids, entryIndex * OID_BYTES);
      if (target >= 0 && targetIndices[target] < 0) targetIndices[target] = oidIndex;
      typeCodes[oidIndex] = typeCode;
      dv.setUint32(pos, refCount, false);
      pos += 4;
      refCount += count;
    }
    dv.setUint32(pos, refCount, false);

    // Only pack-local positions are durable. Compaction can replace any
    // other pack, so retain its targets by OID in a dense external dictionary.
    let externalCount = 0;
    for (let target = 0; target < targetIndices.length; target++) {
      if (targetIndices[target] >= 0) continue;
      targetIndices[target] = -1 - externalCount;
      externalCount++;
    }
    const refIndexBytes =
      header.byteLength + refCount * EDGE_BYTES + externalCount * OID_BYTES + CRC_BYTES;

    const rawOids = targets.keys;
    const refs = this.pool.finish();
    function getTarget(oidIndex: number, refOffset: number): number | undefined {
      const entryIndex = sortedIndices[oidIndex];
      if (entryIndex === undefined || refOffset < 0 || refOffset >= refCountsByEntry[entryIndex]) {
        return undefined;
      }
      return targetAt(refs, refStartsByEntry[entryIndex] + refOffset);
    }

    // PREF v2 keeps the v1 prefix and edge order, including duplicate edges.
    // Each signed int32 is an idx row or -1 - external dictionary row. The
    // final start gives the edge count, so the remaining whole OIDs before
    // the CRC are the dictionary. No extra table is needed for verification.
    function* body(verified?: Uint8Array): Generator<Uint8Array> {
      let prefix = header;
      if (verified) {
        if (verified.length !== objectCount) throw new Error("ref-index: mismatched proof count");
        // Don't mutate the staged types or leak a previous write's proof.
        prefix = header.slice();
        for (let index = 0; index < objectCount; index++) {
          if (verified[index] > 1) throw new Error("ref-index: invalid proof byte");
          if (verified[index] === 1) prefix[PACK_REF_HEADER_BYTES + index] |= VERIFIED;
        }
      }
      const chunkBytes = REFS_PER_CHUNK * OID_BYTES;
      for (let start = 0; start < prefix.byteLength; start += chunkBytes) {
        yield prefix.subarray(start, start + chunkBytes);
      }

      // One wide tree can span chunks. Bound each allocation to one upload
      // write even when the final graph is larger than the isolate cache.
      let remaining = refCount;
      let edges = new DataView(new ArrayBuffer(Math.min(remaining, REFS_PER_CHUNK) * EDGE_BYTES));
      let cursor = 0;
      for (const entryIndex of sortedIndices) {
        const first = refStartsByEntry[entryIndex];
        const end = first + refCountsByEntry[entryIndex];
        for (let edge = first; edge < end; edge++) {
          edges.setInt32(cursor, targetIndices[targetAt(refs, edge)], false);
          cursor += EDGE_BYTES;
          if (cursor === edges.byteLength) {
            yield new Uint8Array(edges.buffer);
            remaining -= cursor / EDGE_BYTES;
            edges = new DataView(new ArrayBuffer(Math.min(remaining, REFS_PER_CHUNK) * EDGE_BYTES));
            cursor = 0;
          }
        }
      }

      if (!externalCount) return;
      remaining = externalCount;
      let dictionary = new Uint8Array(Math.min(remaining, REFS_PER_CHUNK) * OID_BYTES);
      for (let target = 0; target < targetIndices.length; target++) {
        if (targetIndices[target] >= 0) continue;
        const offset = target * OID_BYTES;
        dictionary.set(rawOids.subarray(offset, offset + OID_BYTES), cursor);
        cursor += OID_BYTES;
        if (cursor === dictionary.byteLength) {
          yield dictionary;
          remaining -= cursor / OID_BYTES;
          if (!remaining) return;
          dictionary = new Uint8Array(Math.min(remaining, REFS_PER_CHUNK) * OID_BYTES);
          cursor = 0;
        }
      }
    }

    return {
      refCount,
      refIndexBytes,
      newRefs: {
        externalCount,
        getObjectType(oidIndex) {
          return typeCodeToObjectType(typeCodes[oidIndex]) ?? undefined;
        },
        getRefIndexAt(oidIndex, refOffset) {
          const target = getTarget(oidIndex, refOffset);
          return target === undefined ? undefined : targetIndices[target];
        },
        getRawRefAt(oidIndex, refOffset) {
          const target = getTarget(oidIndex, refOffset);
          if (target === undefined) return undefined;
          const start = target * OID_BYTES;
          return rawOids.subarray(start, start + OID_BYTES);
        },
      },
      *chunks(verified) {
        let crc = CRC32_INIT;
        for (const chunk of body(verified)) {
          crc = crc32Update(crc, chunk);
          yield chunk;
        }
        const trailer = new Uint8Array(CRC_BYTES);
        new DataView(trailer.buffer).setUint32(0, crc32Finish(crc), false);
        yield trailer;
      },
    };
  }

  /** Materialize a contiguous sidecar without receive connectivity proofs. */
  build(args: PackRefBuildOptions): PackRefBuildResult {
    const { refCount, refIndexBytes, chunks } = this.prepare(args);
    const bytes = new Uint8Array(refIndexBytes);
    let pos = 0;
    for (const chunk of chunks()) {
      bytes.set(chunk, pos);
      pos += chunk.byteLength;
    }
    return { bytes, objectCount: args.objectCount, refCount, refIndexBytes };
  }
}

function parsePackRefMetadata(
  packKey: string,
  bytes: Uint8Array,
  idx: IdxView,
  refIndexBytes: number
): PackRefMetadataResult {
  if (bytes.byteLength < PACK_REF_HEADER_BYTES) {
    return invalid("corrupt", "truncated-header");
  }

  const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let pos = 0;
  if (dv.getUint32(pos, false) !== PACK_REF_MAGIC) return invalid("corrupt", "bad-magic");
  pos += 4;
  const version = dv.getUint32(pos, false);
  if (version !== 1 && version !== PACK_REF_VERSION) {
    return invalid("corrupt", "bad-version");
  }
  pos += 4;

  const objectCount = dv.getUint32(pos, false);
  pos += 4;
  if (objectCount !== idx.count) return invalid("stale", "object-count-mismatch");

  let packBytes: number;
  try {
    packBytes = readUint64(dv, pos);
  } catch {
    return invalid("corrupt", "pack-bytes-overflow");
  }
  pos += 8;
  if (packBytes !== idx.packSize) return invalid("stale", "pack-bytes-mismatch");

  const packChecksum = bytes.subarray(pos, pos + OID_BYTES);
  pos += OID_BYTES;
  if (!bytesEqual(packChecksum, idx.packChecksum)) {
    return invalid("stale", "pack-checksum-mismatch");
  }

  const idxChecksum = bytes.subarray(pos, pos + OID_BYTES);
  pos += OID_BYTES;
  if (!bytesEqual(idxChecksum, idx.idxChecksum)) {
    return invalid("stale", "idx-checksum-mismatch");
  }

  const typeCodesEnd = pos + objectCount;
  if (typeCodesEnd > bytes.byteLength) return invalid("corrupt", "truncated-type-codes");
  const typeCodes = bytes.subarray(pos, typeCodesEnd);
  pos = typeCodesEnd;
  for (let index = 0; index < typeCodes.length; index++) {
    // Legacy type bytes have no flags. Reject unknown bits in either version.
    const code = version === 1 ? typeCodes[index] : typeCodes[index] & ~VERIFIED;
    if (!isValidObjectTypeCode(code)) {
      return invalid("corrupt", "invalid-type-code");
    }
  }

  const startsBytes = (objectCount + 1) * 4;
  if (pos + startsBytes > bytes.byteLength) return invalid("corrupt", "truncated-ref-starts");
  const refStartsView = new DataView(bytes.buffer, bytes.byteOffset + pos, startsBytes);
  // Even monotonic starts can hide the first object's mandatory edges if
  // the initial offset skips over the beginning of the reference table.
  if (refStartsView.getUint32(0, false) !== 0) {
    return invalid("corrupt", "invalid-first-ref-offset");
  }
  let previous = 0;
  for (let index = 1; index < objectCount + 1; index++) {
    const value = dv.getUint32(pos + index * 4, false);
    if (value < previous) {
      return invalid("corrupt", "non-monotonic-ref-starts");
    }
    previous = value;
  }
  pos += startsBytes;

  const metadata = {
    packKey,
    objectCount,
    typeCodes,
    refStartsView,
  };
  const refCount = previous;
  if (version === 1) {
    if (pos + refCount * OID_BYTES !== refIndexBytes) {
      return invalid("corrupt", "invalid-final-ref-offset");
    }
    return { type: "Ready", metadata };
  }

  const externalBytes = refIndexBytes - pos - refCount * EDGE_BYTES - CRC_BYTES;
  const externalCount = externalBytes / OID_BYTES;
  if (!Number.isInteger(externalCount) || externalCount < 0 || externalCount > refCount) {
    return invalid("corrupt", "invalid-final-ref-offset");
  }
  return { type: "Ready", metadata, compact: { refCount, externalCount } };
}

/**
 * The compact form is already suitable for traversal. Keep complete pages
 * as views and copy only pages split across reads. An untrusted edge count
 * never drives a whole-body allocation. Flat and streamed reads share the
 * same target checks and CRC, including the type and verification bytes.
 */
class CompactRefReader {
  readonly refs: CompactRefs;
  private crc: number;
  private pending?: Uint8Array;
  private used = 0;

  constructor(
    idx: IdxView,
    private readonly layout: CompactLayout,
    prefix: Uint8Array
  ) {
    this.crc = crc32Update(CRC32_INIT, prefix);
    this.refs = {
      localOids: idx.rawNames,
      edges: [],
      external: [],
      byteLength:
        idx.rawNames.byteLength +
        layout.refCount * EDGE_BYTES +
        layout.externalCount * OID_BYTES +
        CRC_BYTES,
    };
  }

  append(bytes: Uint8Array, cursor: number): PackRefInvalidResult | undefined {
    const { edges, external, localOids } = this.refs;
    const { refCount, externalCount } = this.layout;
    while (cursor < bytes.length) {
      const edgesLeft = refCount - edges.length * REFS_PER_CHUNK;
      const externalLeft = externalCount - external.length * REFS_PER_CHUNK;
      let size = CRC_BYTES;
      if (edgesLeft > 0) size = Math.min(REFS_PER_CHUNK, edgesLeft) * EDGE_BYTES;
      else if (externalLeft > 0) size = Math.min(REFS_PER_CHUNK, externalLeft) * OID_BYTES;

      let page: Uint8Array;
      if (!this.pending && cursor + size <= bytes.length) {
        page = bytes.subarray(cursor, cursor + size);
        cursor += size;
      } else {
        this.pending ??= new Uint8Array(size);
        const take = Math.min(size - this.used, bytes.length - cursor);
        this.pending.set(bytes.subarray(cursor, cursor + take), this.used);
        cursor += take;
        this.used += take;
        if (this.used < size) return;
        page = this.pending;
        this.pending = undefined;
        this.used = 0;
      }

      if (edgesLeft > 0) {
        const positions = new DataView(page.buffer, page.byteOffset, size);
        for (let offset = 0; offset < size; offset += EDGE_BYTES) {
          const row = positions.getInt32(offset, false);
          if (row >= localOids.length / OID_BYTES || row < -externalCount) {
            return invalid("corrupt", "invalid-ref-target");
          }
        }
        edges.push(positions);
      } else if (externalLeft > 0) {
        external.push(page);
      } else {
        const expected = new DataView(page.buffer, page.byteOffset, size).getUint32(0, false);
        if (crc32Finish(this.crc) !== expected) return invalid("corrupt", "ref-checksum-mismatch");
        return;
      }
      this.crc = crc32Update(this.crc, page);
    }
  }
}

export function parsePackRefView(
  packKey: string,
  bytes: Uint8Array,
  idx: IdxView
): PackRefViewLoadResult {
  const parsed = parsePackRefMetadata(packKey, bytes, idx, bytes.byteLength);
  if (parsed.type === "Invalid") return parsed;
  const start = packRefMetadataBytes(idx.count);
  if (parsed.compact) {
    const reader = new CompactRefReader(idx, parsed.compact, bytes.subarray(0, start));
    const failure = reader.append(bytes, start);
    if (failure) return failure;
    return { type: "Ready", view: { ...parsed.metadata, compact: reader.refs } };
  }
  return {
    type: "Ready",
    view: { ...parsed.metadata, rawRefs: bytes.subarray(start) },
  };
}

/**
 * Retain compact pages as they arrive. Legacy artifacts repeat 20-byte OIDs
 * per edge, so intern them incrementally, carrying a split OID across reads.
 * The shared reader cancels the body on invalid input or a disconnected fetch.
 */
export async function parsePackRefStream(
  packKey: string,
  body: ReadableStream<Uint8Array>,
  idx: IdxView,
  refIndexBytes: number,
  signal?: AbortSignal
): Promise<PackRefViewLoadResult> {
  // Bound allocation by the trusted idx count, never the sidecar's count.
  const prefix = new Uint8Array(Math.min(refIndexBytes, packRefMetadataBytes(idx.count)));
  let prefixBytes = 0;
  let metadata: PackRefMetadata | undefined;
  let compact: CompactRefReader | undefined;
  const pool = new RefPool();
  const split = new Uint8Array(OID_BYTES);
  let splitBytes = 0;
  let received = 0;
  for await (const chunk of readR2Chunks(body.getReader(), signal)) {
    received += chunk.byteLength;
    if (received > refIndexBytes) return invalid("corrupt", "invalid-final-ref-offset");
    let cursor = 0;
    if (!metadata) {
      cursor = Math.min(chunk.byteLength, prefix.length - prefixBytes);
      prefix.set(chunk.subarray(0, cursor), prefixBytes);
      prefixBytes += cursor;
      if (prefixBytes < prefix.length) continue;
      const parsed = parsePackRefMetadata(packKey, prefix, idx, refIndexBytes);
      if (parsed.type === "Invalid") return parsed;
      metadata = parsed.metadata;
      if (parsed.compact) compact = new CompactRefReader(idx, parsed.compact, prefix);
    }

    if (compact) {
      const failure = compact.append(chunk, cursor);
      if (failure) return failure;
      continue;
    }

    if (splitBytes > 0) {
      const take = Math.min(OID_BYTES - splitBytes, chunk.byteLength - cursor);
      split.set(chunk.subarray(cursor, cursor + take), splitBytes);
      splitBytes += take;
      cursor += take;
      if (splitBytes < OID_BYTES) continue;
      pool.append(split, 0);
      splitBytes = 0;
    }
    while (cursor + OID_BYTES <= chunk.byteLength) {
      pool.append(chunk, cursor);
      cursor += OID_BYTES;
    }
    if (cursor < chunk.byteLength) {
      split.set(chunk.subarray(cursor));
      splitBytes = chunk.byteLength - cursor;
    }
  }
  signal?.throwIfAborted();
  if (!metadata) return parsePackRefView(packKey, prefix.subarray(0, prefixBytes), idx);
  if (received !== refIndexBytes || splitBytes !== 0) {
    return invalid("corrupt", "invalid-final-ref-offset");
  }
  if (compact) return { type: "Ready", view: { ...metadata, compact: compact.refs } };
  return {
    type: "Ready",
    view: { ...metadata, rawRefs: pool.targets.keys, interned: pool.finish() },
  };
}

export function getPackRefTypeCode(view: PackRefView, oidIndex: number): number | undefined {
  const code = view.typeCodes[oidIndex];
  return code === undefined ? undefined : code & ~VERIFIED;
}

/** v1 stores edges without proof, even when the pack itself was verified. */
export function isPackRefVerified(view: PackRefView, oidIndex: number): boolean {
  return view.compact !== undefined && (view.typeCodes[oidIndex] & VERIFIED) !== 0;
}

export function getPackRefObjectType(
  view: PackRefView,
  oidIndex: number
): GitObjectType | undefined {
  const typeCode = getPackRefTypeCode(view, oidIndex);
  if (typeCode === undefined) return undefined;
  return typeCodeToObjectType(typeCode) ?? undefined;
}

function getPackRefStart(view: PackRefView, oidIndex: number): number {
  return view.refStartsView.getUint32(oidIndex * 4, false);
}

/** Size a tree comparison without first walking its children. */
export function getPackRefCount(view: PackRefView, oidIndex: number): number {
  if (oidIndex < 0 || oidIndex >= view.objectCount) return 0;
  return getPackRefStart(view, oidIndex + 1) - getPackRefStart(view, oidIndex);
}

function readRawRef(
  view: PackRefView,
  edge: number,
  visit?: (rawRefs: Uint8Array, oidStart: number) => void
): Uint8Array | undefined {
  let bytes: Uint8Array;
  let offset: number;
  if (view.compact) {
    const page = view.compact.edges[Math.floor(edge / REFS_PER_CHUNK)];
    const row = page.getInt32((edge % REFS_PER_CHUNK) * EDGE_BYTES, false);
    if (row >= 0) {
      bytes = view.compact.localOids;
      offset = row * OID_BYTES;
    } else {
      const external = -1 - row;
      bytes = view.compact.external[Math.floor(external / REFS_PER_CHUNK)];
      offset = (external % REFS_PER_CHUNK) * OID_BYTES;
    }
  } else {
    bytes = view.rawRefs;
    const refs = view.interned;
    offset = (refs ? targetAt(refs, edge) : edge) * OID_BYTES;
  }
  // The bulk visitor can use the source buffer directly, avoiding a typed
  // array allocation for each child of every tree in the wanted closure.
  if (visit) {
    visit(bytes, offset);
    return;
  }
  return bytes.subarray(offset, offset + OID_BYTES);
}

export function getPackRefRawRefAt(
  view: PackRefView,
  oidIndex: number,
  refOffset: number
): Uint8Array | undefined {
  if (oidIndex < 0 || oidIndex >= view.objectCount || refOffset < 0) return undefined;
  const refStart = getPackRefStart(view, oidIndex);
  const refEnd = getPackRefStart(view, oidIndex + 1);
  const refIndex = refStart + refOffset;
  if (refIndex >= refEnd) return undefined;
  return readRawRef(view, refIndex);
}

export function visitPackRefRawRefsAt(
  view: PackRefView,
  oidIndex: number,
  visit: (rawRefs: Uint8Array, oidStart: number) => void
): void {
  if (oidIndex < 0 || oidIndex >= view.objectCount) return;
  const refStart = getPackRefStart(view, oidIndex);
  const refEnd = getPackRefStart(view, oidIndex + 1);

  for (let refIndex = refStart; refIndex < refEnd; refIndex++) {
    readRawRef(view, refIndex, visit);
  }
}

export function getPackRefRefsAt(view: PackRefView, oidIndex: number): string[] {
  if (oidIndex < 0 || oidIndex >= view.objectCount) return [];
  const refs: string[] = [];

  visitPackRefRawRefsAt(view, oidIndex, (rawRefs, byteStart) => {
    refs.push(bytesToHex(rawRefs.subarray(byteStart, byteStart + OID_BYTES)));
  });

  return refs;
}

export async function loadPackRefView(
  env: Env,
  packKey: string,
  idx: IdxView,
  cacheCtx?: CacheContext,
  signal?: AbortSignal
): Promise<PackRefViewLoadResult> {
  signal?.throwIfAborted();
  if (cacheCtx && !cacheCtx.memo) {
    cacheCtx.memo = {};
  }

  const cacheKey = getPackRefViewCacheKey(packKey, idx);
  const memoView = cacheCtx?.memo?.packRefViews?.get(cacheKey);
  if (memoView) return { type: "Ready", view: memoView };

  const cached = packRefViewCache.get(cacheKey);
  if (cached) {
    touchPackRefViewCache(cacheKey, cached.view);
    if (cacheCtx?.memo) {
      cacheCtx.memo.packRefViews = cacheCtx.memo.packRefViews || new Map();
      cacheCtx.memo.packRefViews.set(cacheKey, cached.view);
    }
    return { type: "Ready", view: cached.view };
  }

  const inflight = cacheCtx?.memo?.packRefViewPromises?.get(cacheKey);
  if (inflight) {
    const parsed = await inflight;
    signal?.throwIfAborted();
    return parsed;
  }

  const log = createLogger(env.LOG_LEVEL, { service: "PackRefIndex" });
  const limiter = getLimiter(cacheCtx);
  const promise = (async (): Promise<PackRefViewLoadResult> => {
    // Retain the connection slot until the R2 body has been read or cancelled.
    const parsed = await limiter.run<PackRefViewLoadResult>("r2:get-pack-refs", async () => {
      signal?.throwIfAborted();
      if (!countSubrequest(cacheCtx)) {
        log.warn("soft-budget-exhausted", { op: "r2:get-pack-refs" });
      }
      const obj = await env.REPO_BUCKET.get(packRefsKey(packKey));
      if (!obj) return { type: "Missing", reason: "missing" };
      if (obj.size <= PACK_REF_VIEW_CACHE_MAX_BYTES) {
        return parsePackRefView(packKey, await readR2Bytes(obj, signal), idx);
      }
      log.debug("ref-index:stream-read-start", { packKey, bytes: obj.size });
      const result = await parsePackRefStream(packKey, obj.body, idx, obj.size, signal);
      if (result.type === "Ready") {
        log.debug("ref-index:stream-read-complete", {
          packKey,
          bytes: obj.size,
          retainedBytes: estimatePackRefViewBytes(result.view),
        });
      }
      return result;
    });
    // Cancellation can race the final read and the limiter releasing its slot.
    signal?.throwIfAborted();
    if (parsed.type === "Invalid") {
      log.warn("ref-index:invalid", { packKey, kind: parsed.kind, reason: parsed.reason });
    }
    if (parsed.type !== "Ready") return parsed;

    touchPackRefViewCache(cacheKey, parsed.view);
    if (cacheCtx?.memo) {
      cacheCtx.memo.packRefViews = cacheCtx.memo.packRefViews || new Map();
      cacheCtx.memo.packRefViews.set(cacheKey, parsed.view);
    }
    return parsed;
  })();

  if (cacheCtx?.memo) {
    cacheCtx.memo.packRefViewPromises = cacheCtx.memo.packRefViewPromises || new Map();
    cacheCtx.memo.packRefViewPromises.set(cacheKey, promise);
  }

  try {
    return await promise;
  } catch (error) {
    if (signal?.aborted) {
      log.debug("ref-index:read-cancelled", { packKey });
      throw error;
    }
    log.error("ref-index:read-error", { packKey, error: String(error) });
    throw error;
  } finally {
    cacheCtx?.memo?.packRefViewPromises?.delete(cacheKey);
  }
}
