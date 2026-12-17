import type { Logger } from "@/worker/common/logger";

import { asTypedStorage } from "../repoState";
import type { RepoLease, RepoStateSchema } from "../repoState";
import { getActivePackCatalogSnapshot } from "./state";
import type { BeginReceiveResult } from "./shared";
import {
  DEFAULT_HEAD,
  LEASE_RETRY_AFTER_SECONDS,
  ensureRepoMetadataDefaults,
  RECEIVE_LEASE_TTL_MS,
} from "./shared";

export async function clearExpiredLeases(
  ctx: DurableObjectState,
  logger?: Logger,
  now: number = Date.now()
): Promise<void> {
  const store = asTypedStorage<RepoStateSchema>(ctx.storage);
  const receiveLease = await store.get("receiveLease");
  if (receiveLease && receiveLease.expiresAt <= now) {
    await store.delete("receiveLease");
    logger?.debug("lease:expired", { kind: "receive" });
  }

  const compactLease = await store.get("compactLease");
  if (compactLease && compactLease.expiresAt <= now) {
    await store.delete("compactLease");
    logger?.debug("lease:expired", { kind: "compact" });
  }
}

export async function beginReceiveLease(
  ctx: DurableObjectState,
  logger?: Logger
): Promise<BeginReceiveResult> {
  const store = asTypedStorage<RepoStateSchema>(ctx.storage);
  await clearExpiredLeases(ctx, logger);
  const existing = await store.get("receiveLease");
  if (existing) return { ok: false, retryAfter: LEASE_RETRY_AFTER_SECONDS };

  const now = Date.now();
  const lease: RepoLease = {
    token: crypto.randomUUID(),
    createdAt: now,
    expiresAt: now + RECEIVE_LEASE_TTL_MS,
  };
  await store.put("receiveLease", lease);

  const activeCatalog = await getActivePackCatalogSnapshot(ctx);
  await ensureRepoMetadataDefaults(store);
  const refs = (await store.get("refs")) ?? [];
  const head = (await store.get("head")) ?? DEFAULT_HEAD;

  return {
    ok: true,
    lease,
    refs,
    head,
    refsVersion: (await store.get("refsVersion")) || 0,
    packsetVersion: (await store.get("packsetVersion")) || 0,
    nextPackSeq: (await store.get("nextPackSeq")) || 1,
    activeCatalog,
  };
}

export async function abortReceiveLease(ctx: DurableObjectState, token: string): Promise<boolean> {
  const store = asTypedStorage<RepoStateSchema>(ctx.storage);
  const existing = await store.get("receiveLease");
  if (!existing || existing.token !== token) return false;
  await store.delete("receiveLease");
  return true;
}

export async function abortCompactionLease(
  ctx: DurableObjectState,
  token: string,
  blockedPacksetVersion?: number,
  logger?: Logger
): Promise<boolean> {
  const store = asTypedStorage<RepoStateSchema>(ctx.storage);
  const existing = await store.get("compactLease");
  if (!existing || existing.token !== token) return false;
  if (blockedPacksetVersion !== undefined) {
    // A receive may have queued a different window while this rewrite ran.
    // Consume only the request that was actually found to be blocked.
    const wantedAt = await store.get("compactionWantedAt");
    const currentVersion = await store.get("packsetVersion");
    if (
      wantedAt !== undefined &&
      wantedAt <= existing.createdAt &&
      existing.expiresAt > Date.now() &&
      currentVersion === blockedPacksetVersion
    ) {
      await store.delete("compactionWantedAt");
      logger?.warn("compaction:blocked-cleared", { blockedPacksetVersion });
    } else {
      logger?.debug("compaction:blocked-stale", { currentVersion, blockedPacksetVersion });
    }
  }
  await store.delete("compactLease");
  return true;
}
