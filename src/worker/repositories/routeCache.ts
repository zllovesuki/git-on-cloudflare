import { createLogger } from "@/worker/common";
import type { Db } from "@/worker/db/d1/client";
import { findRepositoryListing, type RepositoryListing } from "@/worker/db/d1/dal";
import { z } from "zod";

// Anonymous repository reads need a ROUTES candidate before checking D1.
// The payload deliberately omits visibility because KV is eventually
// consistent and must never authorize a read.

export const RouteCacheRecordSchema = z.object({
  repositoryId: z.string(),
  namespaceId: z.string(),
  doName: z.string(),
  updatedAt: z.number(),
});

export type RouteCacheRecord = z.infer<typeof RouteCacheRecordSchema>;

export function routeCacheKey(namespaceSlug: string, repoSlug: string): string {
  return `repo-route:v1:${namespaceSlug}/${repoSlug}`;
}

// Callers handle failures so the queue can retry with the original task.
export async function putRouteCacheRecord(
  env: Env,
  namespaceSlug: string,
  repoSlug: string,
  record: RouteCacheRecord
): Promise<void> {
  await env.ROUTES.put(routeCacheKey(namespaceSlug, repoSlug), JSON.stringify(record));
  const log = createLogger(env.LOG_LEVEL, { service: "RouteCache" });
  log.debug("routes:put-ok", {
    namespaceSlug,
    repoSlug,
    repositoryId: record.repositoryId,
  });
}

export async function getRouteCacheRecord(
  env: Env,
  namespaceSlug: string,
  repoSlug: string
): Promise<RouteCacheRecord | null> {
  const raw = await env.ROUTES.get(routeCacheKey(namespaceSlug, repoSlug));
  if (!raw) return null;
  try {
    const parsed = RouteCacheRecordSchema.safeParse(JSON.parse(raw));
    if (parsed.success) return parsed.data;
  } catch {}
  return null;
}

export async function deleteRouteCacheRecord(
  env: Env,
  namespaceSlug: string,
  repoSlug: string
): Promise<void> {
  await env.ROUTES.delete(routeCacheKey(namespaceSlug, repoSlug));
  const log = createLogger(env.LOG_LEVEL, { service: "RouteCache" });
  log.debug("routes:delete-ok", { namespaceSlug, repoSlug });
}

async function publishRepositoryRoute(env: Env, listing: RepositoryListing): Promise<void> {
  const { namespace, repository } = listing;
  if (repository.visibility === "private") {
    await deleteRouteCacheRecord(env, namespace.slug, repository.slug);
    return;
  }
  await putRouteCacheRecord(env, namespace.slug, repository.slug, {
    repositoryId: repository.id,
    namespaceId: repository.namespaceId,
    doName: repository.doName,
    updatedAt: repository.updatedAt,
  });
}

// Slugs are reusable. A delayed sync or purge for the old repository must
// publish the current occupant of the captured path, even if its KV entry
// is missing or still names the old repository.
export async function reconcileRouteCache(
  env: Env,
  db: Db,
  namespaceSlug: string,
  repoSlug: string,
  repositoryId?: string
): Promise<void> {
  const occupant = await findRepositoryListing(db, { namespaceSlug, repoSlug });
  if (occupant) {
    await publishRepositoryRoute(env, occupant);
  } else {
    await deleteRouteCacheRecord(env, namespaceSlug, repoSlug);
  }

  // Sync jobs also follow a renamed repository to its new path. A purge
  // already removed the original row, so it only reconciles the old path.
  if (repositoryId && occupant?.repository.id !== repositoryId) {
    const original = await findRepositoryListing(db, { id: repositoryId });
    if (original) await publishRepositoryRoute(env, original);
    const log = createLogger(env.LOG_LEVEL, { service: "RouteCache" });
    log.info("routes:reconciled-stale-path", {
      repositoryId,
      namespaceSlug,
      repoSlug,
      currentRepositoryId: occupant?.repository.id,
      canonicalNamespaceSlug: original?.namespace.slug,
      canonicalRepoSlug: original?.repository.slug,
    });
  }
}
