import type { TokensIslandSummary } from "@/client/islands/tokens";
import type { AppContext } from "./hono";
import type { RouteCacheSyncMessage } from "@/worker/tasks/queue";

import { listPatGrantsByIds, type PersonalAccessTokenRow } from "@/worker/db/d1/dal";
import type { Db } from "@/worker/db/d1/client";
import type { Logger } from "@/worker/common";
import { reconcileRouteCache } from "@/worker/repositories/routeCache";

// D1 has already committed. Anonymous reads need a ROUTES candidate, so on
// enqueue failure run the same D1-backed repair in this request's waitUntil.
export function enqueueRouteCacheSync(
  c: AppContext,
  log: Logger,
  payload: Pick<RouteCacheSyncMessage, "repositoryId" | "namespaceSlug" | "repoSlug">
): void {
  const message: RouteCacheSyncMessage = {
    kind: "route-cache-sync",
    ...payload,
    enqueuedAt: Date.now(),
  };
  const env = c.env;
  const db = c.var.db;
  async function publish(): Promise<void> {
    try {
      await env.REPO_TASKS_QUEUE.send(message);
      log.debug("route-cache-sync:enqueued", payload);
      return;
    } catch (error) {
      log.warn("route-cache-sync:enqueue-failed", { ...payload, error: String(error) });
    }
    try {
      await reconcileRouteCache(
        env,
        db,
        payload.namespaceSlug,
        payload.repoSlug,
        payload.repositoryId
      );
      log.info("route-cache-sync:repaired", payload);
    } catch (error) {
      log.error("route-cache-sync:repair-failed", { ...payload, error: String(error) });
    }
  }
  c.executionCtx.waitUntil(publish());
}

// Build the wire-shape summary that the management UI consumes. Grants are
// fetched in two batched queries (one per grant table) and grouped by PAT
// id, so an arbitrary number of tokens still costs the same fixed number
// of round trips.
export async function summarizeTokens(
  db: Db,
  tokens: PersonalAccessTokenRow[]
): Promise<TokensIslandSummary[]> {
  if (tokens.length === 0) return [];
  const ids = tokens.map((row) => row.id);
  const grants = await listPatGrantsByIds(db, ids);
  const namespaceByPatId = new Map<string, TokensIslandSummary["namespaceGrants"]>();
  for (const grant of grants.namespaceGrants) {
    const list = namespaceByPatId.get(grant.patId) ?? [];
    list.push({
      namespaceSlug: grant.namespaceSlug,
      level: grant.level,
    });
    namespaceByPatId.set(grant.patId, list);
  }
  const repoByPatId = new Map<string, TokensIslandSummary["repoGrants"]>();
  for (const grant of grants.repoGrants) {
    const list = repoByPatId.get(grant.patId) ?? [];
    list.push({
      namespaceSlug: grant.namespaceSlug,
      repoSlug: grant.repoSlug,
      level: grant.level,
    });
    repoByPatId.set(grant.patId, list);
  }
  return tokens.map((token) => ({
    id: token.id,
    name: token.name,
    prefix: token.prefix,
    createdAt: token.createdAt,
    expiresAt: token.expiresAt ?? undefined,
    revokedAt: token.revokedAt ?? undefined,
    lastUsedAt: token.lastUsedAt ?? undefined,
    namespaceGrants: namespaceByPatId.get(token.id) ?? [],
    repoGrants: repoByPatId.get(token.id) ?? [],
  }));
}

export function safeRedirect(c: AppContext, url: string, status: 302 | 303 = 302): Response {
  // Hono's c.redirect uses 302 by default. Sign-out uses 303 to force a GET on
  // the target after a same-origin POST.
  return c.redirect(url, status);
}

export function errorRedirect(c: AppContext, code: string): Response {
  return safeRedirect(c, `/auth?error=${encodeURIComponent(code)}`);
}
