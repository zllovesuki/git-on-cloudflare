import type { CacheContext } from "@/worker/cache";
import type { Logger } from "@/worker/common/logger";
import type { SnapshotLoadResult } from "@/worker/git/pack/snapshot";
import type { OrderedPackSnapshot, ServeUploadPackPlan } from "./types";
import type { PackRefSnapshotEntry } from "@/worker/git/pack/refIndex";

import { createLogger, isValidOid } from "@/worker/common";
import { findFirstPackedObjectCandidate } from "@/worker/git/object-store/candidates";
import {
  extendPackSnapshot,
  loadOrderedPackSnapshot,
  selectUniquePackEntries,
} from "@/worker/git/pack/snapshot";
import { getDoIdFromPath } from "@/worker/keys";
import { readReachabilityBitmap, rememberReachabilityBitmap } from "./bitmaps";
import { computeNeededFromPackRefs } from "./refClosure";
import { loadPackRefView } from "@/worker/git/pack/refIndex";

type FetchPlanRetryReason =
  | "missing-ref-index"
  | "snapshot-missing-idx"
  | "closure-budget-exceeded"
  | "missing-referenced-object";

export class FetchPlanRetryError extends Error {
  readonly retryAfterSeconds = 10;

  constructor(readonly reason: FetchPlanRetryReason) {
    super(reason);
    this.name = "FetchPlanRetryError";
  }
}

export class FetchWantError extends Error {
  constructor(readonly oid: string) {
    super(`upload-pack: not our ref ${oid}`);
    this.name = "FetchWantError";
  }
}

// A v2 want can name a commit, tag, tree, or blob. Check the actual snapshot
// even for legacy clones, where the index union would otherwise hide a miss.
function firstUnknownWant(snapshot: OrderedPackSnapshot, wants: string[]): string | undefined {
  return wants.find(
    (oid) => !isValidOid(oid) || !findFirstPackedObjectCandidate(snapshot.packs, oid)
  );
}

export async function loadUploadPackSnapshot(
  env: Env,
  repoId: string,
  cacheCtx?: CacheContext,
  incremental = false
): Promise<SnapshotLoadResult> {
  // Snapshot readiness stays outside the streaming response so callers can
  // still convert "not ready" into an HTTP retry signal before headers commit.
  const log = createLogger(env.LOG_LEVEL, { service: "StreamPlan", repoId });
  const snapshotLoad = await loadOrderedPackSnapshot(env, repoId, cacheCtx, log, incremental);
  if (snapshotLoad.type === "RepositoryNotReady") {
    log.warn("stream:plan:repository-not-ready", { reason: snapshotLoad.reason });
  }
  return snapshotLoad;
}

function schedulePackRefBackfill(args: {
  env: Env;
  repoId: string;
  packKey: string;
  cacheCtx?: CacheContext;
  log: Logger;
  reason: string;
}): void {
  const doId = getDoIdFromPath(args.packKey);
  if (!doId) {
    args.log.warn("stream:fetch:ref-index-backfill-skipped", {
      packKey: args.packKey,
      reason: "missing-do-id",
    });
    return;
  }

  const send = args.env.REPO_TASKS_QUEUE.send({
    kind: "pack-ref-backfill",
    doId,
    repoId: args.repoId,
    packKey: args.packKey,
  })
    .then(() => {
      args.log.info("stream:fetch:ref-index-backfill-queued", {
        packKey: args.packKey,
        reason: args.reason,
      });
    })
    .catch((error) => {
      args.log.warn("stream:fetch:ref-index-backfill-enqueue-failed", {
        packKey: args.packKey,
        reason: args.reason,
        error: String(error),
      });
    });

  if (args.cacheCtx) {
    args.cacheCtx.ctx.waitUntil(send);
  } else {
    send.catch(() => {});
  }
}

export async function buildServeUploadPackPlan(
  env: Env,
  repoId: string,
  initial: OrderedPackSnapshot,
  wants: string[],
  haves: string[],
  signal?: AbortSignal,
  cacheCtx?: CacheContext
): Promise<ServeUploadPackPlan> {
  const log = createLogger(env.LOG_LEVEL, { service: "StreamPlan", repoId });

  let snapshot = initial;
  const packs: PackRefSnapshotEntry[] = [];
  // Resolve against an ordered prefix. Appending older packs cannot displace
  // an existing logical owner. A complete walk may ignore unknown haves, but
  // never a missing want or required edge. Double the prefix on a miss so
  // even a long history does not restart the walk once per pack.
  while (true) {
    signal?.throwIfAborted();
    const unknown = firstUnknownWant(snapshot, wants);
    if (unknown !== undefined) {
      if (!snapshot.remaining?.length) throw new FetchWantError(unknown);
    } else {
      const plan = await planKnownWants(snapshot);
      if (plan) return plan;
    }
    log.debug("stream:plan:extend-snapshot", {
      loaded: snapshot.packs.length,
      remaining: snapshot.remaining?.length,
      unknown,
    });
    const extended = await extendPackSnapshot(
      env,
      snapshot,
      cacheCtx,
      log,
      snapshot.packs.length,
      signal
    );
    if (extended.type !== "Ready") throw new FetchPlanRetryError("snapshot-missing-idx");
    snapshot = extended.snapshot;
  }

  async function planKnownWants(
    snapshot: OrderedPackSnapshot
  ): Promise<ServeUploadPackPlan | undefined> {
    const complete = !snapshot.remaining?.length;
    if (complete) {
      const neededEntries = readReachabilityBitmap(snapshot, wants, haves);
      if (neededEntries) {
        log.info("stream:plan:bitmap-hit", {
          packs: snapshot.packs.length,
          needed: neededEntries.count,
        });
        return { type: "Serve", repoId, snapshot, neededEntries, cacheCtx };
      }
    }
    // Read each graph once, even when we extend the catalog several times.
    // Backfill all missing or damaged sidecars in the loaded prefix together.
    let missing = 0;
    let invalid = false;
    for (let slot = packs.length; slot < snapshot.packs.length; slot++) {
      signal?.throwIfAborted();
      const pack = snapshot.packs[slot];
      const { packKey, idx } = pack;
      const load = await loadPackRefView(env, packKey, idx, cacheCtx, signal);
      if (load.type === "Ready") {
        packs.push({ ...pack, refs: load.view });
        continue;
      }
      missing++;
      if (load.type === "Invalid") invalid = true;
      const reason = load.type === "Missing" ? "missing" : load.kind;
      log.warn("stream:fetch:ref-index-missing", { packKey, reason, detail: load.reason });
      schedulePackRefBackfill({ env, repoId, packKey, cacheCtx, log, reason });
    }
    signal?.throwIfAborted();
    log.debug("stream:plan:ref-snapshot", { loaded: packs.length, missing });
    if (missing) {
      // Legacy clones can use the complete index union while missing graphs
      // are rebuilt. Never do this for a corrupt graph or an incremental fetch.
      if (!complete || haves.length || invalid) throw new FetchPlanRetryError("missing-ref-index");
      const neededEntries = selectUniquePackEntries(snapshot.packs);
      log.info("stream:plan:legacy-clone", {
        packs: snapshot.packs.length,
        missing,
        needed: neededEntries.count,
      });
      return { type: "Serve", repoId, snapshot, neededEntries, cacheCtx };
    }

    const closure = computeNeededFromPackRefs({
      logLevel: env.LOG_LEVEL,
      repoId,
      packs,
      wants,
      haves,
      signal,
    });
    if (closure.type === "Missing") {
      if (!complete) return undefined;
      log.warn("stream:plan:missing-referenced-object", { oid: closure.oid, ...closure.stats });
      throw new FetchPlanRetryError("missing-referenced-object");
    }
    if (closure.type === "BudgetExceeded") {
      if (!complete) return undefined;
      log.warn("stream:plan:closure-budget-exceeded", {
        reason: closure.reason,
        ...closure.stats,
      });
      throw new FetchPlanRetryError("closure-budget-exceeded");
    }

    if (complete) rememberReachabilityBitmap(snapshot, wants, haves, closure.neededEntries);
    log.info("stream:plan:serve", {
      packs: snapshot.packs.length,
      needed: closure.neededEntries.count,
      commonHaves: closure.ackOids.length,
    });

    return {
      type: "Serve",
      repoId,
      snapshot,
      neededEntries: closure.neededEntries,
      cacheCtx,
    };
  }
}
