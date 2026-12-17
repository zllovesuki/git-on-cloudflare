import { findOidRunInIdx } from "@/worker/git/object-store";
import type { PackHeaderEx } from "../packMeta";
import type { SelectionContext } from "./selection";
import {
  copySelectionRow,
  ensurePackReadState,
  readSelectedHeader,
  selectionKey,
  setSelectionEntryIdentity,
  storeSelectionHeader,
  type PackReadState,
  type SelectionTable,
} from "./shared";

/**
 * Duplicate-run probes may re-read the same candidate entry header multiple
 * times while different rows converge onto the same OID. Cache a copied header
 * per pack position so those probes stay request-local and bounded.
 */
export type DuplicateHeaderCache = Map<number, PackHeaderEx | null>;

export type SelectionStats = {
  duplicateRedirects: number;
  duplicateOwnerUpgrades: number;
  duplicateOfsOwnerTakeovers: number;
  duplicateHeaderProbes: number;
};

export type ClaimOwnerResult =
  | { kind: "unchanged"; canonicalized: boolean }
  | { kind: "swapped" }
  | { kind: "error" }
  | { kind: "takeover"; canonicalized: boolean; previousOwnerSel: number }
  | { kind: "redirect"; canonicalized: boolean; targetSel: number; upgradedOwner: boolean };

type FullDuplicateCandidate =
  | { kind: "none" }
  | { kind: "redirect"; targetSel: number }
  | {
      kind: "swap";
      packSlot: number;
      entryIndex: number;
      header: PackHeaderEx;
    };

export function clonePackHeader(header: PackHeaderEx): PackHeaderEx {
  return {
    type: header.type,
    sizeVarBytes: header.sizeVarBytes.slice(),
    headerLen: header.headerLen,
    baseOid: header.baseOid,
    baseRel: header.baseRel,
  };
}

/**
 * Read and memoize a duplicate candidate header.
 *
 * The rewrite pass already reads the live row header once. This memo is only
 * for duplicate-run scans that would otherwise reread the same pack entry
 * header multiple times while deciding which OID owner should survive.
 */
async function readDuplicateCandidateHeader(
  cache: DuplicateHeaderCache,
  stats: SelectionStats,
  key: number,
  readState: PackReadState,
  offset: number
): Promise<PackHeaderEx | null> {
  const cached = cache.get(key);
  if (cached !== undefined) return cached;

  stats.duplicateHeaderProbes++;
  const header = await readSelectedHeader(readState, offset);
  const cloned = header ? clonePackHeader(header) : null;
  cache.set(key, cloned);
  return cloned;
}

export async function claimCanonicalOwner(
  selection: SelectionContext,
  sel: number
): Promise<ClaimOwnerResult> {
  const { table, snapshot, positions, owners, stats, log } = selection;
  // The rewrite output still prefers a single live row per OID, but OFS-pinned
  // rows may need to reclaim ownership so pack-local base chains stay valid.
  // Resolve that ownership before wiring any new base edges.
  const { rawNames } = snapshot.packs[table.packSlots[sel]].idx;
  const oidStart = table.entryIndices[sel] * 20;
  const ownerSel = owners.get(rawNames, oidStart);
  if (ownerSel >= 0) {
    const currentKey = selectionKey(table.packSlots[sel]!, table.entryIndices[sel]!);
    if (ownerSel === sel) {
      return { kind: "unchanged", canonicalized: false };
    }

    if (table.ofsPinned[sel] && table.typeCodes[sel] >= 6 && !table.ofsPinned[ownerSel]) {
      // OFS_DELTA children depend on the exact pack-local base position, not
      // just the resulting OID. Let that exact row take ownership back so the
      // later topology sort still sees the original acyclic within-pack chain.
      stats.duplicateOfsOwnerTakeovers++;
      owners.set(rawNames, sel, oidStart);
      return {
        kind: "takeover",
        canonicalized: false,
        previousOwnerSel: ownerSel,
      };
    }

    // Keep future exact pack-position lookups collapsed onto the current live
    // owner. Without this, later base resolution can recreate an extra row for
    // the same pack entry after ownership already converged.
    positions.set(currentKey, ownerSel);

    if (
      !table.ofsPinned[ownerSel] &&
      table.typeCodes[sel]! < 6 &&
      table.typeCodes[ownerSel]! >= 6 &&
      upgradeOwnerSelectionToFull(table, ownerSel, sel)
    ) {
      // Preserve the existing owner slot when a later full-object duplicate
      // arrives. This upgrades the owner in place and keeps any already-wired
      // `baseSlots` stable.
      stats.duplicateOwnerUpgrades++;
      return {
        kind: "redirect",
        canonicalized: true,
        targetSel: ownerSel,
        upgradedOwner: true,
      };
    }

    return {
      kind: "redirect",
      canonicalized: false,
      targetSel: ownerSel,
      upgradedOwner: false,
    };
  }

  if (!table.ofsPinned[sel] && (table.typeCodes[sel] === 6 || table.typeCodes[sel] === 7)) {
    // Delta rows get one extra chance to become the canonical owner by
    // locating a full-object duplicate anywhere in the snapshot.
    const oid = rawNames.subarray(oidStart, oidStart + 20);
    const candidate = await tryCanonicalizeDeltaSelectionToFull(selection, sel, oid);
    if (candidate.kind === "redirect") {
      // The best full-object duplicate is already selected elsewhere. Publish
      // that row as the owner immediately so later duplicates short-circuit.
      owners.set(rawNames, candidate.targetSel, oidStart);
      return {
        kind: "redirect",
        canonicalized: true,
        targetSel: candidate.targetSel,
        upgradedOwner: false,
      };
    }
    if (candidate.kind === "swap") {
      // No selected full owner exists yet, so mutate the current row in place
      // to the chosen full-object duplicate and keep this same `sel` alive.
      const altPack = snapshot.packs[candidate.packSlot]!;
      setSelectionEntryIdentity(table, sel, candidate.packSlot, candidate.entryIndex, altPack.idx);
      if (!storeSelectionHeader(table, sel, altPack.idx, candidate.header)) {
        log.warn("rewrite:invalid-payload-length", {
          packKey: altPack.packKey,
          offset: table.offsets[sel],
        });
        return { kind: "error" };
      }
      table.baseSlots[sel] = -1;
      owners.set(rawNames, sel, oidStart);
      return { kind: "swapped" };
    }
  }

  owners.set(rawNames, sel, oidStart);
  return { kind: "unchanged", canonicalized: false };
}

function upgradeOwnerSelectionToFull(
  table: SelectionTable,
  ownerSel: number,
  fullSel: number
): boolean {
  // Preserve the existing owner slot so previously wired `baseSlots` keep
  // pointing at the same `sel`. Only the owner's pack position and header
  // fields change to the newly observed full-object duplicate.
  if (table.typeCodes[fullSel] >= 6 || table.typeCodes[ownerSel] < 6) return false;

  // Keep the owner slot's pin state intact: children may already require this
  // exact selection slot to stay the canonical OFS-stable base.
  copySelectionRow(table, ownerSel, fullSel, { preserveTargetOfsPinned: true });
  table.baseSlots[ownerSel] = -1;
  return true;
}

async function tryCanonicalizeDeltaSelectionToFull(
  selection: SelectionContext,
  sel: number,
  oid: Uint8Array
): Promise<FullDuplicateCandidate> {
  const {
    table,
    snapshot,
    readerStates,
    positions,
    duplicateHeaders,
    stats,
    env,
    log,
    warnedFlags,
    options,
  } = selection;
  const packSlot = table.packSlots[sel]!;
  const entryIndex = table.entryIndices[sel]!;
  const currentKey = selectionKey(packSlot, entryIndex);

  // A full duplicate is an optimization. Only inspect indexes already in
  // the snapshot here. Compaction loads fallback indexes for required bases.
  for (let altSlot = 0; altSlot < snapshot.packs.length; altSlot++) {
    const altPack = snapshot.packs[altSlot];
    const run = findOidRunInIdx(altPack.idx, oid);
    if (!run) continue;
    for (let altIndex = run.startIndex; altIndex <= run.endIndex; altIndex++) {
      if (altSlot === packSlot && altIndex === entryIndex) continue;
      const altReadState = await ensurePackReadState(
        env,
        altPack,
        altSlot,
        readerStates,
        log,
        warnedFlags,
        options
      );
      const altKey = selectionKey(altSlot, altIndex);
      const altHeader = await readDuplicateCandidateHeader(
        duplicateHeaders,
        stats,
        altKey,
        altReadState,
        altPack.idx.offsets[altIndex]
      );
      if (!altHeader || altHeader.type === 6 || altHeader.type === 7) continue;

      // Keep both physical position keys pointing at the surviving row.
      // Later OFS lookups may still ask for either exact source position.
      const existingOwner = positions.get(altKey);
      if (existingOwner !== undefined && existingOwner !== sel) {
        positions.set(currentKey, existingOwner);
        return { kind: "redirect", targetSel: existingOwner };
      }
      positions.set(altKey, sel);
      return { kind: "swap", packSlot: altSlot, entryIndex: altIndex, header: altHeader };
    }
  }

  return { kind: "none" };
}
