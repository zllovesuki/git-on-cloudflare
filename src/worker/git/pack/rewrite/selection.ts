import type { OrderedPackSnapshot, SelectedPackEntries } from "@/worker/git/operations/fetch/types";
import type { Logger } from "@/worker/common/logger";

import { OidLookup } from "@/worker/git/core/oidLookup";
import type { DuplicateHeaderCache, SelectionStats } from "./ownership";
import { collapseUnsafeRedirectOwners, compactDeadSlots } from "./selectionCompact";
import {
  collectRetainedRedirectsNeedingBaseResolution,
  resolveRetainedRedirectBase,
} from "./selectionRetained";
import { addEntry, readHeaderAndResolveBase, type HeaderResolveResult } from "./selectionResolve";
import {
  allocateSelectionTable,
  sortSelectionSlots,
  type PackReadState,
  type RewriteOptions,
  type SelectionTable,
} from "./shared";

export type BuildSelectionResult = {
  table: SelectionTable;
  readerStates: Map<number, PackReadState>;
  addedDeltaBases: number;
};

/**
 * Physical source positions and logical object identity have different jobs.
 * OFS_DELTA needs an exact pack row, while the output must have one owner per
 * OID. A redirected row can therefore stay live until its bases are resolved.
 */
export type SelectionContext = {
  env: Env;
  snapshot: OrderedPackSnapshot;
  table: SelectionTable;
  positions: Map<number, number>;
  owners: OidLookup;
  readerStates: Map<number, PackReadState>;
  duplicateHeaders: DuplicateHeaderCache;
  pendingBases: number[];
  stats: SelectionStats;
  log: Logger;
  warnedFlags: Set<string>;
  options: RewriteOptions;
};

export async function buildSelection(
  env: Env,
  snapshot: OrderedPackSnapshot,
  needed: SelectedPackEntries,
  log: Logger,
  warnedFlags: Set<string>,
  options: RewriteOptions
): Promise<BuildSelectionResult | undefined> {
  const selection: SelectionContext = {
    env,
    snapshot,
    table: allocateSelectionTable(Math.max(needed.count, 16)),
    positions: new Map(),
    owners: new OidLookup(needed.count),
    readerStates: new Map(),
    duplicateHeaders: new Map(),
    pendingBases: [],
    stats: {
      duplicateRedirects: 0,
      duplicateOwnerUpgrades: 0,
      duplicateOfsOwnerTakeovers: 0,
      duplicateHeaderProbes: 0,
    },
    log,
    warnedFlags,
    options,
  };
  const { table, readerStates, stats } = selection;

  const resolveStart = Date.now();

  // Both fetch closure and compaction have already chosen a physical row
  // for each requested OID. Re-searching the catalog can change that choice.
  for (let index = 0; index < needed.count; index++) {
    if (options.signal?.aborted) return undefined;
    const packSlot = needed.packSlots[index];
    const entryIndex = needed.entryIndices[index];
    const pack = snapshot.packs[packSlot];
    if (!pack || entryIndex === undefined || entryIndex >= pack.idx.count) {
      log.warn("rewrite:invalid-selection-position", { index, packSlot, entryIndex });
      return undefined;
    }
    addEntry(selection, packSlot, entryIndex);
  }

  const initialResolvedCount = table.count;
  const resolveMs = Date.now() - resolveStart;

  const headerStart = Date.now();

  // Counter for selected delta entries replaced with a full-object duplicate
  // or redirected to an already-selected full owner for the same OID.
  let duplicateCanonicalizations = 0;

  // Duplicate-OID rows that will be compacted out after selection completes.
  // Most entries redirect current sel → owner sel; OFS-pinned takeovers invert
  // that and retire the previous owner instead.
  const deadSlots = new Map<number, number>();

  /** Collect the result of readHeaderAndResolveBase. Returns false on failure. */
  function collectResult(sel: number, result: HeaderResolveResult): boolean {
    if (!result.ok) return false;
    if (result.ofsBaseCanonicalized) duplicateCanonicalizations++;
    if (result.redirectTo !== undefined) {
      deadSlots.set(sel, result.redirectTo);
      stats.duplicateRedirects++;
    }
    if (result.supersedeSel !== undefined) {
      deadSlots.delete(sel);
      deadSlots.set(result.supersedeSel, sel);
      stats.duplicateRedirects++;
    }
    return true;
  }

  async function processHeaderBatch(batch: Uint32Array | number[]): Promise<boolean> {
    for (const sel of batch) {
      if (options.signal?.aborted) return false;
      const result = await readHeaderAndResolveBase(selection, sel);
      if (!collectResult(sel, result)) return false;
    }
    return true;
  }

  async function drainSecondaryQueue(): Promise<boolean> {
    while (selection.pendingBases.length > 0) {
      baseChaseIterations++;
      if (options.signal?.aborted) return false;

      const batch = selection.pendingBases;
      selection.pendingBases = [];

      // Keep each pass mostly forward-only within a pack so the reader can
      // stay on a small sliding window instead of bouncing around R2.
      sortSelectionSlots(table, batch);
      if (!(await processHeaderBatch(batch))) return false;
    }
    return true;
  }

  // Sort once, then read object headers in offset order.
  // Sorting by (packSlot, offset) maximizes SequentialReader locality.
  const sortedSels = new Uint32Array(table.count);
  for (let i = 0; i < table.count; i++) sortedSels[i] = i;
  sortSelectionSlots(table, sortedSels);

  if (!(await processHeaderBatch(sortedSels))) return undefined;

  // Chase delta bases until no new bases are discovered.
  let baseChaseIterations = 0;
  if (!(await drainSecondaryQueue())) return undefined;

  // Dead-slot pruning may keep some redirected duplicate deltas live when the
  // selected owner still depends on their exact row. Those redirected rows
  // returned early before resolving their own base chains, so finish that work
  // now before compaction decides which duplicates remain in the output.
  //
  // Footgun: "redirected" does not mean "safe to ignore". A redirected row is
  // only dead if compaction really removes it. Once dead-slot pruning decides
  // the row must stay live, streaming will visit it like any other row and
  // therefore requires `baseSlots[sel]` to be fully wired first.
  let retainedRedirectResolutions = 0;
  while (deadSlots.size > 0) {
    const retainedRedirects = collectRetainedRedirectsNeedingBaseResolution(table, deadSlots);
    if (retainedRedirects.length === 0) break;

    sortSelectionSlots(table, retainedRedirects);

    for (const sel of retainedRedirects) {
      if (options.signal?.aborted) return undefined;
      const resolved = await resolveRetainedRedirectBase(selection, sel);
      if (!resolved) return undefined;
      retainedRedirectResolutions++;
    }

    if (!(await drainSecondaryQueue())) return undefined;
  }

  // Some redirected duplicates only stayed live because the chosen owner still
  // depended on their exact row. Keeping both rows in the final pack makes the
  // rewrite fetchable again, but Git still rejects the output because the same
  // object OID appears twice. Collapse those cases back to one live row by
  // rewriting the owner slot to stream the retained duplicate's encoding.
  //
  // Footgun: the owner slot index must stay stable here because children may
  // already point at it. Only the row's source pack position and header/base
  // metadata change; the selection slot itself remains the canonical owner.
  let collapsedUnsafeRedirectOwners = 0;
  if (deadSlots.size > 0) {
    collapsedUnsafeRedirectOwners = collapseUnsafeRedirectOwners(table, deadSlots, log);
  }

  // --- Compact dead duplicate-OID slots out of the table. Most redirected
  //     duplicates can collapse onto their surviving owner. The retained-
  //     redirect repair above already rewrote the few topology-sensitive cases
  //     back to one live row before this final compaction pass runs.
  if (deadSlots.size > 0) {
    compactDeadSlots(table, deadSlots, log);
  }

  const headerReadMs = Date.now() - headerStart;
  const addedDeltaBases = table.count - initialResolvedCount;

  log.info("rewrite:selection", {
    requestedOids: needed.count,
    selectedEntries: table.count,
    addedDeltaBases,
    duplicateCanonicalizations,
    ownerLookupEntries: selection.owners.count,
    duplicateRedirects: stats.duplicateRedirects,
    duplicateOwnerUpgrades: stats.duplicateOwnerUpgrades,
    duplicateOfsOwnerTakeovers: stats.duplicateOfsOwnerTakeovers,
    duplicateHeaderProbes: stats.duplicateHeaderProbes,
    retainedRedirectResolutions,
    collapsedUnsafeRedirectOwners,
    resolveMs,
    headerReadMs,
    baseChaseIterations,
  });

  return { table, readerStates, addedDeltaBases };
}
