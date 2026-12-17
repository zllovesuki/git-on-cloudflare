import type { PackRefSnapshotEntry } from "@/worker/git/pack/refIndex";
import type { SelectedPackEntries } from "./types";

import { bytesToHex, hexToBytes, isValidOid } from "@/worker/common/hex";
import { createLogger } from "@/worker/common/logger";
import {
  findOidIndexFromBytes,
  firstOidIndexInRun,
  getOidHexAt,
} from "@/worker/git/object-store/idxView";
import {
  getPackRefCount,
  getPackRefObjectType,
  getPackRefRawRefAt,
  visitPackRefRawRefsAt,
} from "@/worker/git/pack/refIndex";

const MISSING_REF_CAP = 1024;

// Searching behind a have is optional. Spend a small initial allowance on
// divergent tips, then pay for further probes only as the wanted walk grows.
const COMMON_LOOKAHEAD = 16;
const COMMON_PROBES_PER_EDGE = 2;
// Each walk has this much fixed slack. For tree comparisons it covers files
// present only on the old side, even after a large deletion in one directory.
const MAX_COMMON_LOOKAHEAD = 4096;

export type RefClosureStats = {
  indexedObjects: number;
  queued: number;
  seen: number;
  needed: number;
  missing: number;
  edgeVisits: number;
  commonEdgeVisits: number;
  duplicateQueueSkips: number;
};

export type RefClosureResult =
  | {
      type: "Ready";
      neededEntries: SelectedPackEntries;
      ackOids: string[];
      stats: RefClosureStats;
    }
  | {
      type: "Missing";
      oid: string;
      stats: RefClosureStats;
    }
  | {
      type: "BudgetExceeded";
      reason: "missing-ref-budget";
      stats: RefClosureStats;
    };

type LocatedObject = {
  packSlot: number;
  entryIndex: number;
};

// The first matching pack in the immutable snapshot owns this logical OID.
// Duplicate encodings remain available to the separate delta-base planner.
function locateObject(
  packs: PackRefSnapshotEntry[],
  rawOid: Uint8Array,
  start = 0
): LocatedObject | undefined {
  for (let packSlot = 0; packSlot < packs.length; packSlot++) {
    // A v2 local edge points into its own idx. Only take the shortcut after
    // searching all higher-priority packs, and canonicalize duplicate rows
    // identically for local edges, external edges, and explicit wants.
    const { idx } = packs[packSlot];
    const hit = rawOid === idx.rawNames ? start / 20 : findOidIndexFromBytes(idx, rawOid, start);
    if (hit >= 0) return { packSlot, entryIndex: firstOidIndexInRun(idx, hit) };
  }
  return undefined;
}

// Store positions in the exact representation consumed by pack assembly.
// A small incremental fetch should grow with the visited frontier, without an
// object, map entry, or hex string retained for each node of the history.
class EntryQueue implements SelectedPackEntries {
  packSlots = new Uint32Array(16);
  entryIndices = new Uint32Array(16);
  count = 0;

  push(entry: LocatedObject): void {
    if (this.count === this.packSlots.length) {
      const nextSlots = new Uint32Array(this.count * 2);
      const nextIndices = new Uint32Array(this.count * 2);
      nextSlots.set(this.packSlots);
      nextIndices.set(this.entryIndices);
      this.packSlots = nextSlots;
      this.entryIndices = nextIndices;
    }
    this.packSlots[this.count] = entry.packSlot;
    this.entryIndices[this.count] = entry.entryIndex;
    this.count++;
  }

  at(index: number): LocatedObject {
    return { packSlot: this.packSlots[index], entryIndex: this.entryIndices[index] };
  }
}

const WANTED = 1;
const COMMON = 2;
const EXPANDED = 4;
const ADVERTISED = 8;
const BOUNDARY_TREE = 16;

type RefClosureOptions = {
  logLevel?: string;
  repoId: string;
  packs: PackRefSnapshotEntry[];
  wants: string[];
  haves: string[];
  signal?: AbortSignal;
};

/**
 * Plan full, unfiltered fetches from logical Git edges. Only a have or an
 * object reached from a have proves the client has an object. Exhausting
 * optional common-side work may send extra objects, never omit required data.
 * A missing required edge cannot yield a partial pack. Workers' clock does
 * not advance during this synchronous walk. Bound work by graph edges: each
 * wanted row is queued once, with at most one replay of commit and tag rows
 * after a late meeting. Common-side probes have separate limits below.
 */
export function computeNeededFromPackRefs(args: RefClosureOptions): RefClosureResult {
  const { packs, signal } = args;
  const log = createLogger(args.logLevel, { service: "RefClosure", repoId: args.repoId });
  signal?.throwIfAborted();

  const flags = packs.map((pack) => new Uint8Array(pack.idx.count));
  const history = new EntryQueue();
  const content = new EntryQueue();
  const commonHistory = new EntryQueue();
  const boundaryTrees = new EntryQueue();
  const commonTrees = new EntryQueue();
  const missing = new Set<string>();
  const ackOids: string[] = [];
  const stats: RefClosureStats = {
    indexedObjects: flags.reduce((count, pack) => count + pack.length, 0),
    queued: 0,
    seen: 0,
    needed: 0,
    missing: 0,
    edgeVisits: 0,
    commonEdgeVisits: 0,
    duplicateQueueSkips: 0,
  };

  let missingLimitExceeded = false;
  let lateMeeting = false;
  let commonCursor = 0;
  let commonRefOffset = 0;
  let ancestryProbes = 0;

  function recordMissing(oid: string): void {
    if (missing.size >= MISSING_REF_CAP && !missing.has(oid)) {
      missingLimitExceeded = true;
      return;
    }
    missing.add(oid);
    stats.missing = missing.size;
  }

  function isCommon(entry: LocatedObject): boolean {
    return (flags[entry.packSlot][entry.entryIndex] & COMMON) !== 0;
  }

  function markCommon(entry: LocatedObject, fromBoundary = false): void {
    const { packSlot, entryIndex } = entry;
    const packFlags = flags[packSlot];
    const kind = getPackRefObjectType(packs[packSlot].refs, entryIndex);
    // A tree can be both an unrelated have's root and a descendant of the
    // actual merge boundary. Promote it once and skip its lower-priority copy.
    if (fromBoundary && kind === "tree" && !(packFlags[entryIndex] & BOUNDARY_TREE)) {
      packFlags[entryIndex] |= COMMON | BOUNDARY_TREE;
      boundaryTrees.push(entry);
      return;
    }
    if (packFlags[entryIndex] & COMMON) return;
    if (packFlags[entryIndex] & EXPANDED) lateMeeting = true;
    packFlags[entryIndex] |= COMMON;
    if (kind === "tree") commonTrees.push(entry);
    else if (kind === "commit" || kind === "tag") commonHistory.push(entry);
  }

  function collectCommonRoots(): void {
    // Only after the history walk do we know which common commits the wants
    // actually reach. Compare those trees first, including at deeper levels.
    for (let index = 0; index < commonHistory.count; index++) {
      const { packSlot, entryIndex } = commonHistory.at(index);
      const { refs } = packs[packSlot];
      if (getPackRefObjectType(refs, entryIndex) !== "commit") continue;
      const treeOid = getPackRefRawRefAt(refs, entryIndex, 0);
      if (!treeOid) continue;
      stats.commonEdgeVisits++;
      const tree = locateObject(packs, treeOid);
      if (tree && getPackRefObjectType(packs[tree.packSlot].refs, tree.entryIndex) === "tree") {
        const reached = (flags[packSlot][entryIndex] & WANTED) !== 0;
        markCommon(tree, reached);
      }
    }
  }

  function enqueueWanted(entry: LocatedObject): void {
    const { packSlot, entryIndex } = entry;
    if (flags[packSlot][entryIndex] & WANTED) {
      stats.duplicateQueueSkips++;
      return;
    }
    flags[packSlot][entryIndex] |= WANTED;
    const kind = getPackRefObjectType(packs[packSlot].refs, entryIndex);
    if (kind === "commit" || kind === "tag") history.push(entry);
    else content.push(entry);
    stats.queued++;
  }

  function enqueueReference(raw: Uint8Array, start: number, treeChild = false): void {
    if (missingLimitExceeded) return;
    stats.edgeVisits++;
    const entry = locateObject(packs, raw, start);
    if (!entry) {
      recordMissing(bytesToHex(raw.subarray(start, start + 20)));
      return;
    }
    if (treeChild) {
      // Gitlinks are excluded by the sidecar writer. A remaining edge into
      // history would bypass the completed commit pass, so reject it.
      const kind = getPackRefObjectType(packs[entry.packSlot].refs, entry.entryIndex);
      if (kind !== "tree" && kind !== "blob") {
        recordMissing(bytesToHex(raw.subarray(start, start + 20)));
        return;
      }
    }
    enqueueWanted(entry);
  }

  function enqueueTreeChild(raw: Uint8Array, start: number): void {
    enqueueReference(raw, start, true);
  }

  // Inspect all parents, in breadth-first order. Counting each probe (even
  // an end-of-list) bounds optional work on octopus merges and many roots.
  function advanceCommonHistory(limit: number): void {
    while (commonCursor < commonHistory.count && ancestryProbes < limit) {
      const { packSlot, entryIndex } = commonHistory.at(commonCursor);
      const { refs } = packs[packSlot];
      const firstParent = getPackRefObjectType(refs, entryIndex) === "commit" ? 1 : 0;
      const raw = getPackRefRawRefAt(refs, entryIndex, firstParent + commonRefOffset);
      ancestryProbes++;
      if (!raw) {
        commonCursor++;
        commonRefOffset = 0;
        continue;
      }
      commonRefOffset++;
      stats.commonEdgeVisits++;
      const next = locateObject(packs, raw);
      if (next) markCommon(next);
    }
  }

  function walkHistory(searchCommon: boolean): void {
    for (const want of args.wants) {
      if (missingLimitExceeded) return;
      const entry = isValidOid(want) && locateObject(packs, hexToBytes(want));
      if (entry) enqueueWanted(entry);
      else recordMissing(want);
    }

    for (let index = 0; index < history.count; index++) {
      if (missingLimitExceeded) return;
      const entry = history.at(index);
      stats.seen++;
      if (isCommon(entry)) continue;

      const { packSlot, entryIndex } = entry;
      const { refs, idx } = packs[packSlot];
      flags[packSlot][entryIndex] |= EXPANDED;
      const before = history.count;
      const edgesBefore = stats.edgeVisits;
      // Commits store [root tree, ...all parents]. Tags store one target,
      // which may itself be an annotated tag, a tree, or a blob.
      visitPackRefRawRefsAt(refs, entryIndex, enqueueReference);
      if (stats.edgeVisits === edgesBefore) recordMissing(getOidHexAt(idx, entryIndex));

      // An ordinary fast-forward ending at an advertised parent requires no
      // ancestor expansion. Only search behind haves for unresolved branches.
      if (!searchCommon || commonCursor === commonHistory.count) continue;
      for (let parent = before; parent < history.count; parent++) {
        if (isCommon(history.at(parent))) continue;
        const limit = Math.min(
          MAX_COMMON_LOOKAHEAD,
          COMMON_LOOKAHEAD + stats.edgeVisits * COMMON_PROBES_PER_EDGE
        );
        advanceCommonHistory(limit);
        break;
      }
    }
  }

  function compareTreeLevel(
    queue: EntryQueue,
    start: number,
    end: number,
    roots: boolean,
    probes: number
  ): number {
    const fromBoundary = queue === boundaryTrees;
    function compareChild(raw: Uint8Array, offset: number): void {
      stats.commonEdgeVisits++;
      const next = locateObject(packs, raw, offset);
      if (next) markCommon(next, fromBoundary);
    }

    for (let index = start; index < end && probes > 0; index++) {
      const { packSlot, entryIndex } = queue.at(index);
      const state = flags[packSlot][entryIndex];
      if (!fromBoundary && state & BOUNDARY_TREE) continue;
      // An incoming merge can reuse the boundary root while its other parent
      // changes files relative to it. Below the roots, skip equal subtrees.
      if (!roots && state & WANTED) continue;
      const { refs } = packs[packSlot];
      const children = getPackRefCount(refs, entryIndex);
      if (children <= probes) {
        visitPackRefRawRefsAt(refs, entryIndex, compareChild);
        probes -= children;
        continue;
      }

      // For exceptionally wide deletions the retained entries can be at
      // either end. Never infer a match from the uninspected middle.
      const prefix = Math.ceil(probes / 2);
      for (let child = 0; child < probes; child++) {
        const offset = child < prefix ? child : children - probes + child;
        const raw = getPackRefRawRefAt(refs, entryIndex, offset);
        if (raw) compareChild(raw, 0);
      }
      return 0;
    }
    return probes;
  }

  function walkContent(): void {
    collectCommonRoots();
    let start = 0;
    let boundaryStart = 0;
    let commonStart = 0;
    let deletionAllowance = MAX_COMMON_LOOKAHEAD;
    while (start < content.count) {
      const end = content.count;
      const edgesBefore = stats.edgeVisits;
      for (let index = start; index < end; index++) {
        if (missingLimitExceeded) return;
        const entry = content.at(index);
        stats.seen++;
        if (isCommon(entry)) continue;
        const { refs } = packs[entry.packSlot];
        if (getPackRefObjectType(refs, entry.entryIndex) === "tree") {
          visitPackRefRawRefsAt(refs, entry.entryIndex, enqueueTreeChild);
        }
      }

      // Mark matching children before descending. Only the reached roots
      // and their descendants can use the extra allowance for deleted files.
      const wantedEdges = stats.edgeVisits - edgesBefore;
      if (!wantedEdges || missingLimitExceeded) return;
      const boundaryEnd = boundaryTrees.count;
      const commonEnd = commonTrees.count;
      const probes = wantedEdges * COMMON_PROBES_PER_EDGE;
      const remaining = compareTreeLevel(
        boundaryTrees,
        boundaryStart,
        boundaryEnd,
        start === 0,
        probes + deletionAllowance
      );
      deletionAllowance = Math.min(deletionAllowance, remaining);
      compareTreeLevel(
        commonTrees,
        commonStart,
        commonEnd,
        start === 0,
        remaining - deletionAllowance
      );
      start = end;
      boundaryStart = boundaryEnd;
      commonStart = commonEnd;
    }
  }

  const seeds: LocatedObject[] = [];
  for (const have of args.haves) {
    if (!isValidOid(have)) continue;
    const entry = locateObject(packs, hexToBytes(have));
    if (!entry || flags[entry.packSlot][entry.entryIndex] & ADVERTISED) continue;
    flags[entry.packSlot][entry.entryIndex] |= ADVERTISED;
    ackOids.push(have.toLowerCase());
    seeds.push(entry);
  }
  // Preserve ACK order, but make bounded exploration independent of the order
  // in which the client happened to advertise its commits.
  seeds.sort((a, b) => a.packSlot - b.packSlot || a.entryIndex - b.entryIndex);
  for (const seed of seeds) markCommon(seed);
  log.info("stream:plan:closure-start", {
    wants: args.wants.length,
    haves: args.haves.length,
    ackOids: ackOids.length,
    indexedObjects: stats.indexedObjects,
  });

  signal?.throwIfAborted();
  walkHistory(true);
  if (!missingLimitExceeded && lateMeeting) {
    // A rewind or uneven merge can reach a previously expanded wanted node
    // from the have side. Revisit only the touched graph with those proven
    // boundaries fixed, so its already-queued ancestors and trees drop out.
    for (const queue of [history, content]) {
      for (let index = 0; index < queue.count; index++) {
        flags[queue.packSlots[index]][queue.entryIndices[index]] &= COMMON;
      }
      queue.count = 0;
    }
    missing.clear();
    stats.missing = 0;
    stats.queued = 0;
    stats.seen = 0;
    walkHistory(false);
  }
  if (!missingLimitExceeded) walkContent();
  if (missingLimitExceeded) {
    return {
      type: "BudgetExceeded",
      reason: "missing-ref-budget",
      stats,
    };
  }
  for (const oid of missing) return { type: "Missing", oid, stats };

  // Preserve one row per logical OID and hand pack positions directly to the
  // physical rewrite. It may still need to add bases for self-contained deltas.
  let write = 0;
  for (let index = 0; index < history.count; index++) {
    const entry = history.at(index);
    if (isCommon(entry)) continue;
    history.packSlots[write] = entry.packSlot;
    history.entryIndices[write] = entry.entryIndex;
    write++;
  }
  history.count = write;
  for (let index = 0; index < content.count; index++) {
    const entry = content.at(index);
    if (!isCommon(entry)) history.push(entry);
  }
  stats.needed = history.count;
  log.info("stream:plan:closure-complete", {
    ...stats,
    ackOids: ackOids.length,
  });
  return { type: "Ready", neededEntries: history, ackOids, stats };
}
