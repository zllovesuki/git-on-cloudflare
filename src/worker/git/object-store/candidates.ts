import type { IdxView } from "./types";

import { bytesToHex, hexToBytes } from "@/worker/common/hex";
import { findOidIndexFromBytes, getNextOffsetByIndex, getOidHexAt } from "./idxView";

export type IndexedPackSource = {
  packKey: string;
  packBytes: number;
  idx: IdxView;
};

export type PackedObjectCandidate = {
  source: IndexedPackSource;
  packSlot: number;
  objectIndex: number;
  offset: number;
  nextOffset: number;
  oid: string;
};

export type OidRun = {
  /** Inclusive first `.idx` row whose OID matches the lookup OID. */
  startIndex: number;
  /** Inclusive final `.idx` row whose OID matches the lookup OID. */
  endIndex: number;
};

export type CandidateCollectionOptions = {
  excludePackKey?: string;
};

function normalizeOidBytes(oid: string | Uint8Array): Uint8Array | undefined {
  if (typeof oid === "string") return oid.length === 40 ? hexToBytes(oid) : undefined;
  return oid.byteLength === 20 ? oid : undefined;
}

function oidAtIndexMatches(rawNames: Uint8Array, index: number, oidBytes: Uint8Array): boolean {
  const rawStart = index * 20;
  for (let offset = 0; offset < 20; offset++) {
    if (rawNames[rawStart + offset] !== oidBytes[offset]) return false;
  }
  return true;
}

export function candidateFromIndex(
  source: IndexedPackSource,
  packSlot: number,
  objectIndex: number,
  oidHex?: string
): PackedObjectCandidate | undefined {
  const nextOffset = getNextOffsetByIndex(source.idx, objectIndex);
  if (nextOffset === undefined) return undefined;

  return {
    source,
    packSlot,
    objectIndex,
    offset: source.idx.offsets[objectIndex],
    nextOffset,
    oid: oidHex ?? getOidHexAt(source.idx, objectIndex),
  };
}

/**
 * Locate the full contiguous duplicate-OID run in an idx view.
 *
 * Git idx files are sorted by object ID, so duplicate rows for the same OID
 * are adjacent. The binary-search hit can land anywhere inside that run; this
 * helper expands both directions so callers do not accidentally inspect only
 * one arbitrary duplicate.
 */
export function findOidRunInIdx(idx: IdxView, oid: string | Uint8Array): OidRun | undefined {
  const oidBytes = normalizeOidBytes(oid);
  if (!oidBytes) return undefined;

  const hitIndex = findOidIndexFromBytes(idx, oidBytes);
  if (hitIndex < 0) return undefined;

  let startIndex = hitIndex;
  while (startIndex > 0 && oidAtIndexMatches(idx.rawNames, startIndex - 1, oidBytes)) {
    startIndex--;
  }

  let endIndex = hitIndex;
  while (endIndex + 1 < idx.count && oidAtIndexMatches(idx.rawNames, endIndex + 1, oidBytes)) {
    endIndex++;
  }

  return { startIndex, endIndex };
}

/**
 * Enumerate every packed-object candidate for an OID in snapshot order.
 *
 * Within a pack this returns the entire duplicate run in idx row order. The
 * caller owns higher-level policy such as whether to accept the first material
 * object, prefer full objects, or skip a target pack during refs-only backfill.
 */
export function collectPackedObjectCandidates(
  sources: readonly IndexedPackSource[],
  oid: string | Uint8Array,
  options: CandidateCollectionOptions = {}
): PackedObjectCandidate[] {
  const oidBytes = normalizeOidBytes(oid);
  if (!oidBytes) return [];

  const candidates: PackedObjectCandidate[] = [];
  let oidHex: string | undefined;
  for (let packSlot = 0; packSlot < sources.length; packSlot++) {
    const source = sources[packSlot]!;
    if (source.packKey === options.excludePackKey) continue;

    const run = findOidRunInIdx(source.idx, oidBytes);
    if (!run) continue;

    oidHex ??= typeof oid === "string" ? oid.toLowerCase() : bytesToHex(oid);
    for (let objectIndex = run.startIndex; objectIndex <= run.endIndex; objectIndex++) {
      const candidate = candidateFromIndex(source, packSlot, objectIndex, oidHex);
      if (candidate) candidates.push(candidate);
    }
  }

  return candidates;
}

/**
 * Find the first snapshot pack that contains an OID, preserving the existing
 * binary-search hit semantics inside that pack.
 */
export function findFirstPackedObjectCandidate(
  sources: readonly IndexedPackSource[],
  oid: string | Uint8Array,
  options: CandidateCollectionOptions = {}
): PackedObjectCandidate | undefined {
  const oidBytes = normalizeOidBytes(oid);
  if (!oidBytes) return undefined;

  for (let packSlot = 0; packSlot < sources.length; packSlot++) {
    const source = sources[packSlot]!;
    if (source.packKey === options.excludePackKey) continue;

    const objectIndex = findOidIndexFromBytes(source.idx, oidBytes);
    if (objectIndex < 0) continue;

    return candidateFromIndex(source, packSlot, objectIndex);
  }

  return undefined;
}
