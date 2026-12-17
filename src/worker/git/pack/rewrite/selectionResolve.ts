import type { OrderedPackSnapshot } from "@/worker/git/operations/fetch/types";
import type { PackedObjectResult } from "@/worker/git/object-store/types";
import type { Logger } from "@/worker/common/logger";
import type { PackHeaderEx } from "../packMeta";

import { bytesToHex, deflate, hexToBytes } from "@/worker/common";
import { encodeObjHeader, objTypeCode } from "@/worker/git/core/objects";
import {
  collectPackedObjectCandidates,
  findOffsetIndex,
  findOidRunInIdx,
} from "@/worker/git/object-store";
import { materializePackedObjectCandidate } from "@/worker/git/object-store/materialize";
import { claimCanonicalOwner, clonePackHeader } from "./ownership";
import type { SelectionContext } from "./selection";
import {
  ensurePackReadState,
  growSelectionTable,
  readSelectedHeader,
  recordRewriteFailure,
  selectionDependsOn,
  selectionKey,
  setSelectionEntryIdentity,
  storeSelectionHeader,
  type RewriteOptions,
  type SelectionTable,
} from "./shared";

const SYNTHETIC_OBJECT_MAX_BYTES = 8 * 1024 * 1024;
const SYNTHETIC_PAYLOAD_TOTAL_MAX_BYTES = 32 * 1024 * 1024;

/**
 * Result of reading a single entry header and resolving its delta base.
 *
 * When `redirectTo` is set, `sel` was redirected to another already-selected
 * owner for the same OID. When `supersedeSel` is set, `sel` took ownership
 * back from an older duplicate and that previous owner should be compacted out
 * after resolving the physical base graph.
 */
export type HeaderResolveResult =
  | { ok: true; ofsBaseCanonicalized: boolean; redirectTo?: number; supersedeSel?: number }
  | { ok: false };

type RefDeltaBaseChoice = {
  baseSel: number;
  candidateCount: number;
};

/**
 * Add a (packSlot, entryIndex) pair to the selection table if not already
 * present. Returns the selection slot (new or existing).
 */
export function addEntry(
  selection: SelectionContext,
  packSlot: number,
  entryIndex: number
): number {
  const { table, positions, snapshot } = selection;
  const key = selectionKey(packSlot, entryIndex);
  const existing = positions.get(key);
  if (existing !== undefined) return existing;

  if (table.count >= table.capacity) growSelectionTable(table);

  const sel = table.count++;
  setSelectionEntryIdentity(table, sel, packSlot, entryIndex, snapshot.packs[packSlot].idx);
  table.baseSlots[sel] = -1;

  positions.set(key, sel);
  return sel;
}

/**
 * Read the header for a selection slot, store all fields into the table,
 * and immediately resolve any delta base. New bases are pushed to
 * `pendingBases` for the next pass.
 */
export async function readHeaderAndResolveBase(
  selection: SelectionContext,
  sel: number
): Promise<HeaderResolveResult> {
  const { table, snapshot, readerStates, env, log, warnedFlags, options } = selection;
  // Skip if already read (entry added as both needed and as a base)
  table.queuedForHeader[sel] = 0;
  if (table.typeCodes[sel] !== 0) return { ok: true, ofsBaseCanonicalized: false };

  const packSlot = table.packSlots[sel];
  const pack = snapshot.packs[packSlot];
  const readState = await ensurePackReadState(
    env,
    pack,
    packSlot,
    readerStates,
    log,
    warnedFlags,
    options
  );

  const offset = table.offsets[sel];
  const header = await readSelectedHeader(readState, offset);
  if (!header) {
    log.warn("rewrite:header-read-failed", { packKey: pack.packKey, offset });
    return { ok: false };
  }
  if (!storeSelectionHeader(table, sel, header)) {
    log.warn("rewrite:invalid-payload-length", { packKey: pack.packKey, offset });
    return { ok: false };
  }
  const ownership = await claimCanonicalOwner(selection, sel);
  if (ownership.kind === "error") {
    return { ok: false };
  }
  if (ownership.kind === "redirect") {
    // Only a redirected delta can need its skipped base edge repaired later.
    // Keep that header alive without cloning every entry in a large pack.
    if (header.type === 6 || header.type === 7) {
      selection.duplicateHeaders.set(
        selectionKey(packSlot, table.entryIndices[sel]),
        clonePackHeader(header)
      );
    }
    if (ownership.upgradedOwner) {
      log.debug("rewrite:duplicate-owner-upgraded", {
        fromPackKey: pack.packKey,
        offset,
        targetSel: ownership.targetSel,
      });
    } else {
      log.debug("rewrite:duplicate-owner-redirect", {
        fromPackKey: pack.packKey,
        offset,
        targetSel: ownership.targetSel,
      });
    }
    return {
      ok: true,
      ofsBaseCanonicalized: ownership.canonicalized,
      redirectTo: ownership.targetSel,
    };
  }
  if (ownership.kind === "takeover") {
    log.debug("rewrite:duplicate-owner-taken-over-by-ofs-base", {
      fromPackKey: pack.packKey,
      offset,
      previousOwnerSel: ownership.previousOwnerSel,
    });
  }
  if (ownership.kind === "swapped") {
    log.debug("rewrite:delta-canonicalized-to-full", {
      fromPackKey: pack.packKey,
      offset,
    });
    return { ok: true, ofsBaseCanonicalized: true };
  }
  // Both an unchanged owner and an OFS-pinned takeover need their base wired.
  if (!(await resolveDeltaBaseFromHeader(selection, sel, header))) {
    return { ok: false };
  }
  return {
    ok: true,
    ofsBaseCanonicalized: ownership.canonicalized,
    supersedeSel: ownership.kind === "takeover" ? ownership.previousOwnerSel : undefined,
  };
}

export async function resolveDeltaBaseFromHeader(
  selection: SelectionContext,
  sel: number,
  header: PackHeaderEx
): Promise<boolean> {
  const { table, snapshot, env, log, options } = selection;
  const packSlot = table.packSlots[sel];
  const pack = snapshot.packs[packSlot];
  const offset = table.offsets[sel];

  // Shared helper for both the first header-read pass and the retained-
  // redirect repair pass. Keeping this logic in one place avoids a second
  // implementation drifting on subtle rules like OFS pinning or REF_DELTA
  // base OID storage.

  // --- OFS_DELTA: base is at (same pack, offset - baseRel) ------------------
  if (header.type === 6 && header.baseRel !== undefined) {
    const baseOffset = offset - header.baseRel;
    const baseIndex = findOffsetIndex(pack.idx, baseOffset);
    if (baseIndex === undefined) {
      log.warn("rewrite:missing-ofs-base", { packKey: pack.packKey, offset, baseOffset });
      recordRewriteFailure(options, {
        reason: "missing-ofs-base",
        retryable: false,
        details: { packKey: pack.packKey, offset, baseOffset },
      });
      return false;
    }

    // OFS_DELTA bases stay pack-local. The source pack's offset ordering is
    // already acyclic; cross-pack canonicalization here can manufacture cycles
    // when a newer duplicate of the same OID is itself stored as a delta.
    const baseSel = addEntry(selection, packSlot, baseIndex);
    table.ofsPinned[baseSel] = 1;

    if (baseSel === sel) {
      // Self-referential OFS_DELTA (e.g. baseRel is zero or points back to
      // own offset). This indicates pack corruption — abort the selection so
      // the caller can retry or investigate.
      log.warn("rewrite:self-referential-delta", {
        packKey: pack.packKey,
        offset,
        deltaType: "ofs",
        baseRel: header.baseRel,
      });
      recordRewriteFailure(options, {
        reason: "self-referential-ofs-delta",
        retryable: false,
        details: { packKey: pack.packKey, offset, baseRel: header.baseRel },
      });
      return false;
    }
    table.baseSlots[sel] = baseSel;
    if (table.typeCodes[baseSel] === 0 && !table.queuedForHeader[baseSel]) {
      table.queuedForHeader[baseSel] = 1;
      selection.pendingBases.push(baseSel);
    }
  }

  // --- REF_DELTA: base identified by OID, may be in any pack ----------------
  if (header.type === 7 && header.baseOid) {
    const rawBytes = hexToBytes(header.baseOid);

    const choice = await chooseRefDeltaBase(selection, sel, rawBytes, header.baseOid);
    if (choice.baseSel < 0) {
      const reason = choice.candidateCount === 0 ? "missing-ref-base" : "ref-base-cycle-unresolved";
      log.warn(`rewrite:${reason}`, {
        sel,
        packKey: pack.packKey,
        offset,
        baseOid: header.baseOid,
        candidateCount: choice.candidateCount,
      });
      return await materializeSelectionAsFullObject({
        table,
        sel,
        snapshot,
        env,
        log,
        options,
        reason,
        baseOid: header.baseOid,
        candidateCount: choice.candidateCount,
      });
    }

    const baseSel = choice.baseSel;
    if (baseSel === sel) {
      // Self-referential REF_DELTA with no full-object duplicate available.
      // This pack cannot be rewritten into a topologically valid output.
      log.warn("rewrite:self-referential-delta", {
        packKey: pack.packKey,
        offset,
        deltaType: "ref",
        baseOid: header.baseOid,
      });
      return await materializeSelectionAsFullObject({
        table,
        sel,
        snapshot,
        env,
        log,
        options,
        reason: "self-referential-ref-delta",
        baseOid: header.baseOid,
        candidateCount: choice.candidateCount,
      });
    }

    table.baseSlots[sel] = baseSel;
    if (table.typeCodes[baseSel] === 0 && !table.queuedForHeader[baseSel]) {
      table.queuedForHeader[baseSel] = 1;
      selection.pendingBases.push(baseSel);
    }
  }

  return true;
}

type MaterializeSelectionArgs = {
  table: SelectionTable;
  sel: number;
  snapshot: OrderedPackSnapshot;
  env: Env;
  log: Logger;
  options?: RewriteOptions;
  reason: string;
  baseOid: string;
  candidateCount: number;
};

type MaterializeOidArgs = {
  snapshot: OrderedPackSnapshot;
  env: Env;
  log: Logger;
  options?: RewriteOptions;
  oid: string | Uint8Array;
  visited: Set<string>;
};

function selectedOidHex(table: SelectionTable, sel: number): string {
  return bytesToHex(table.oidsRaw.subarray(sel * 20, sel * 20 + 20));
}

function syntheticPayloadTotal(table: SelectionTable): number {
  let total = 0;
  for (let sel = 0; sel < table.syntheticPayloads.length; sel++) {
    total += table.syntheticPayloads[sel]?.byteLength ?? 0;
  }
  return total;
}

async function materializeOidFromSnapshot(
  args: MaterializeOidArgs
): Promise<PackedObjectResult | undefined> {
  const limiter = args.options?.limiter;
  const countSubrequest = args.options?.countSubrequest;
  if (!limiter || !countSubrequest) return undefined;

  const candidates = collectPackedObjectCandidates(args.snapshot.packs, args.oid);
  for (const candidate of candidates) {
    if (args.options?.signal?.aborted) return undefined;

    const object = await materializePackedObjectCandidate({
      env: args.env,
      candidate,
      limiter,
      countSubrequest,
      log: args.log,
      cyclePolicy: "miss",
      resolveRefBase: async (baseOid, nextVisited) => {
        return await materializeOidFromSnapshot({
          ...args,
          oid: baseOid,
          visited: nextVisited,
        });
      },
      visited: args.visited,
      signal: args.options?.signal,
    });
    if (object) return object;
  }

  return undefined;
}

async function materializeSelectionAsFullObject(args: MaterializeSelectionArgs): Promise<boolean> {
  const oid = selectedOidHex(args.table, args.sel);
  const object = await materializeOidFromSnapshot({
    snapshot: args.snapshot,
    env: args.env,
    log: args.log,
    options: args.options,
    oid,
    visited: new Set<string>(),
  });
  if (!object) {
    args.log.warn("rewrite:cycle-breaker-materialize-miss", {
      sel: args.sel,
      oid,
      reason: args.reason,
      baseOid: args.baseOid,
      candidateCount: args.candidateCount,
    });
    recordRewriteFailure(args.options, {
      reason: "cycle-breaker-materialize-miss",
      retryable: false,
      details: {
        sel: args.sel,
        oid,
        baseOid: args.baseOid,
        candidateCount: args.candidateCount,
      },
    });
    return false;
  }

  if (object.oid !== oid) {
    args.log.warn("rewrite:cycle-breaker-oid-mismatch", {
      sel: args.sel,
      oid,
      materializedOid: object.oid,
    });
    recordRewriteFailure(args.options, {
      reason: "cycle-breaker-oid-mismatch",
      retryable: false,
      details: { sel: args.sel, oid, materializedOid: object.oid },
    });
    return false;
  }

  if (object.payload.byteLength > SYNTHETIC_OBJECT_MAX_BYTES) {
    args.log.warn("rewrite:cycle-breaker-object-too-large", {
      sel: args.sel,
      oid,
      payloadBytes: object.payload.byteLength,
      maxBytes: SYNTHETIC_OBJECT_MAX_BYTES,
    });
    recordRewriteFailure(args.options, {
      reason: "synthetic-object-too-large",
      retryable: false,
      details: {
        sel: args.sel,
        oid,
        payloadBytes: object.payload.byteLength,
        maxBytes: SYNTHETIC_OBJECT_MAX_BYTES,
      },
    });
    return false;
  }

  const compressedPayload = await deflate(object.payload);
  const existingPayloadBytes = args.table.syntheticPayloads[args.sel]?.byteLength ?? 0;
  const nextSyntheticTotal =
    syntheticPayloadTotal(args.table) - existingPayloadBytes + compressedPayload.byteLength;
  if (nextSyntheticTotal > SYNTHETIC_PAYLOAD_TOTAL_MAX_BYTES) {
    args.log.warn("rewrite:cycle-breaker-total-too-large", {
      sel: args.sel,
      oid,
      compressedBytes: compressedPayload.byteLength,
      totalBytes: nextSyntheticTotal,
      maxBytes: SYNTHETIC_PAYLOAD_TOTAL_MAX_BYTES,
    });
    recordRewriteFailure(args.options, {
      reason: "synthetic-payload-budget-exceeded",
      retryable: false,
      details: {
        sel: args.sel,
        oid,
        compressedBytes: compressedPayload.byteLength,
        totalBytes: nextSyntheticTotal,
        maxBytes: SYNTHETIC_PAYLOAD_TOTAL_MAX_BYTES,
      },
    });
    return false;
  }

  const typeCode = objTypeCode(object.type);
  const headerBytes = encodeObjHeader(typeCode, object.payload.byteLength);
  if (headerBytes.byteLength > 5) {
    recordRewriteFailure(args.options, {
      reason: "synthetic-header-too-large",
      retryable: false,
      details: { sel: args.sel, oid, headerBytes: headerBytes.byteLength },
    });
    return false;
  }

  args.table.typeCodes[args.sel] = typeCode;
  args.table.headerLens[args.sel] = headerBytes.byteLength;
  args.table.payloadLens[args.sel] = compressedPayload.byteLength;
  args.table.sizeVarBuf.set(headerBytes, args.sel * 5);
  args.table.sizeVarLens[args.sel] = headerBytes.byteLength;
  args.table.baseSlots[args.sel] = -1;
  args.table.queuedForHeader[args.sel] = 0;
  args.table.syntheticPayloads[args.sel] = compressedPayload;

  args.log.info("rewrite:cycle-breaker-materialized", {
    sel: args.sel,
    oid,
    type: object.type,
    reason: args.reason,
    baseOid: args.baseOid,
    candidateCount: args.candidateCount,
    payloadBytes: object.payload.byteLength,
    compressedBytes: compressedPayload.byteLength,
    syntheticTotalBytes: nextSyntheticTotal,
  });
  return true;
}

/**
 * Choose a REF_DELTA base by scanning duplicate OID runs in snapshot order.
 *
 * If a duplicate candidate is already selected, adding
 * `sel -> candidateSel` must not make the selected base chain cycle back into
 * `sel`; otherwise the chooser falls through to the next duplicate candidate.
 */
async function chooseRefDeltaBase(
  selection: SelectionContext,
  sel: number,
  rawBytes: Uint8Array,
  baseOid: string
): Promise<RefDeltaBaseChoice> {
  const { table, positions, snapshot, options, log } = selection;
  const currentPackSlot = table.packSlots[sel];
  const currentEntryIndex = table.entryIndices[sel];
  let candidateCount = 0;

  for (let candidatePackSlot = 0; ; candidatePackSlot++) {
    if (candidatePackSlot === snapshot.packs.length) {
      // Source positions must stay stable. Extend this rewrite's private
      // list only after exhausting all loaded, acyclic candidate positions.
      if (!options.loadNextFallbackPack || options.signal?.aborted) break;
      const fallback = await options.loadNextFallbackPack();
      if (!fallback) break;
      snapshot.packs.push(fallback);
      log.debug("rewrite:fallback-index-loaded", {
        packKey: fallback.packKey,
        packSlot: candidatePackSlot,
        baseOid,
      });
    }
    const candidatePack = snapshot.packs[candidatePackSlot]!;
    const run = findOidRunInIdx(candidatePack.idx, rawBytes);
    if (!run) continue;

    for (let entryIndex = run.startIndex; entryIndex <= run.endIndex; entryIndex++) {
      candidateCount++;
      if (candidatePackSlot === currentPackSlot && entryIndex === currentEntryIndex) {
        continue;
      }

      const candidateKey = selectionKey(candidatePackSlot, entryIndex);
      const candidateSel = positions.get(candidateKey);
      if (candidateSel !== undefined) {
        if (candidateSel === sel || selectionDependsOn(table, candidateSel, sel)) {
          log.debug("rewrite:ref-base-candidate-cycle-skipped", {
            sel,
            baseOid,
            candidatePackSlot,
            candidateEntryIndex: entryIndex,
            selectedCandidateSel: candidateSel,
          });
          continue;
        }
        return { baseSel: candidateSel, candidateCount };
      }

      const baseSel = addEntry(selection, candidatePackSlot, entryIndex);
      return { baseSel, candidateCount };
    }
  }

  return { baseSel: -1, candidateCount };
}
