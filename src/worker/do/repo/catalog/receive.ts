import type { Logger } from "@/worker/common/logger";
import type { Head, Ref, RepoStateSchema } from "../repoState";
import type { StagedPack } from "./shared";

import { asTypedStorage } from "../repoState";
import {
  applyReceiveCommands,
  isValidRefName,
  type ReceiveCommand,
  type ReceiveStatus,
  validateReceiveCommands,
} from "@/worker/git/operations/validation";
import { receivePackKey } from "@/worker/keys";
import { getDb, getPackCatalogRow, listActivePackCatalog, upsertPackCatalogRow } from "../db";
import { activeLeaseOrUndefined } from "./activity";
import { DEFAULT_HEAD, bumpPacksetVersion, ensureRepoMetadataDefaults } from "./shared";
import { scheduleCompactionWake, selectCompactionWork } from "./compaction/plan";

export type ReceivePublication = {
  status: "committed";
  changed: boolean;
  empty: boolean;
  shouldQueueCompaction: boolean;
};

export type FinalizeReceiveResult =
  | (ReceivePublication & { statuses: ReceiveStatus[] })
  | {
      status: "ref_conflict";
      statuses: ReceiveStatus[];
      message: string;
    }
  | {
      status: "lease_mismatch";
      cleanupAllowed: boolean;
      message: string;
    };

function resolveHeadAfterReceive(args: { storedHead: Head | undefined; refs: Ref[] }): Head {
  const target = args.storedHead?.target || DEFAULT_HEAD.target;
  const match = args.refs.find((ref) => ref.name === target);
  if (match) {
    return { target, oid: match.oid } as const;
  }
  return { target, unborn: true } as const;
}

export async function finalizeReceiveState(args: {
  ctx: DurableObjectState;
  env: Env;
  token: string;
  commands: ReceiveCommand[];
  stagedPack?: StagedPack;
  logger?: Logger;
}): Promise<FinalizeReceiveResult> {
  const store = asTypedStorage<RepoStateSchema>(args.ctx.storage);
  await ensureRepoMetadataDefaults(store);

  // Alarms can be delayed. Ownership expires at the deadline even when the
  // stored token has not yet been swept.
  const lease = activeLeaseOrUndefined(await store.get("receiveLease"), Date.now());
  if (!lease || lease.token !== args.token) {
    // A stale token can also be a replay of a successful publication.
    const packKey = args.stagedPack?.packKey;
    const cleanupAllowed =
      packKey === receivePackKey(args.ctx.id.toString(), args.token) &&
      !(await getPackCatalogRow(getDb(args.ctx.storage), packKey));
    args.logger?.warn("receive:finalize-lease-mismatch", { packKey, cleanupAllowed });
    return {
      status: "lease_mismatch",
      cleanupAllowed,
      message: "Receive lease is no longer active for this request.",
    };
  }

  const currentRefs = (await store.get("refs")) || [];
  const invalidStatuses = args.commands
    .filter((command) => !isValidRefName(command.ref))
    .map((command) => ({ ref: command.ref, ok: false, msg: "invalid" satisfies string }));
  if (invalidStatuses.length > 0) {
    await store.delete("receiveLease");
    args.logger?.warn("receive:finalize-invalid-ref", {
      invalidCount: invalidStatuses.length,
    });
    return {
      status: "ref_conflict",
      statuses: invalidStatuses,
      message: "Receive finalization rejected invalid refs.",
    };
  }

  const statuses = validateReceiveCommands(currentRefs, args.commands);
  if (!statuses.every((status) => status.ok)) {
    await store.delete("receiveLease");
    args.logger?.warn("receive:finalize-ref-conflict", {
      conflictCount: statuses.filter((status) => !status.ok).length,
    });
    return {
      status: "ref_conflict",
      statuses,
      message: "Ref expectations changed before the receive could be committed.",
    };
  }

  const nextRefs = applyReceiveCommands(currentRefs, args.commands);
  const storedHead = await store.get("head");
  const nextHead = resolveHeadAfterReceive({ storedHead, refs: nextRefs });
  const nextRefsVersion = ((await store.get("refsVersion")) || 0) + 1;

  let shouldQueueCompaction = false;
  if (args.stagedPack) {
    const nextPackSeq = (await store.get("nextPackSeq")) || 1;
    const db = getDb(args.ctx.storage);
    await upsertPackCatalogRow(db, {
      packKey: args.stagedPack.packKey,
      kind: "receive",
      state: "active",
      tier: 0,
      seqLo: nextPackSeq,
      seqHi: nextPackSeq,
      objectCount: args.stagedPack.objectCount,
      packBytes: args.stagedPack.packBytes,
      idxBytes: args.stagedPack.idxBytes,
      createdAt: Date.now(),
      supersededBy: null,
    });
    await store.put("nextPackSeq", nextPackSeq + 1);
    const activeCatalog = await listActivePackCatalog(db);
    await bumpPacksetVersion(store);
    const compactionSelection = selectCompactionWork(activeCatalog);
    shouldQueueCompaction = compactionSelection.status === "ready";
    if (shouldQueueCompaction) {
      await store.put("compactionWantedAt", Date.now());
      await scheduleCompactionWake(args.ctx, args.env);
    } else if (compactionSelection.status === "blocked") {
      await store.delete("compactionWantedAt");
      args.logger?.warn("receive:compaction-blocked", {
        reason: compactionSelection.blocked.reason,
        sourceTier: compactionSelection.blocked.sourceTier,
        activePackCount: compactionSelection.blocked.activePackCount,
        maxSourceObjects: compactionSelection.blocked.maxSourceObjects,
        maxSourceBytes: compactionSelection.blocked.maxSourceBytes,
        smallestWindowObjects: compactionSelection.blocked.smallestWindowObjects,
        smallestWindowBytes: compactionSelection.blocked.smallestWindowBytes,
      });
    }
  }

  await store.put("refs", nextRefs);
  await store.put("head", nextHead);
  await store.put("refsVersion", nextRefsVersion);
  // A caller that lost the RPC reply must be able to recover even a refs-only
  // commit. Retain one small receipt, independent of the number of ref updates.
  const result: ReceivePublication = {
    status: "committed",
    changed: args.commands.length > 0,
    empty: nextRefs.length === 0,
    shouldQueueCompaction,
  };
  await store.put("lastReceivePublication", {
    token: args.token,
    packKey: args.stagedPack?.packKey,
    result,
  });
  await store.delete("receiveLease");

  args.logger?.info("receive:finalize-committed", {
    commandCount: args.commands.length,
    refCount: nextRefs.length,
    empty: nextRefs.length === 0,
    stagedPackKey: args.stagedPack?.packKey,
    shouldQueueCompaction,
  });

  return { ...result, statuses };
}
