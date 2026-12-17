import { createLogger, type Logger } from "@/worker/common";
import { createDb, type Db } from "@/worker/db/d1/client";
import type { RepositoryVisibility } from "@/worker/db/d1/schema";
import { findRepositoryListing } from "@/worker/db/d1/dal";
import { getRouteCacheRecord } from "./routeCache";

// A route resolves only when D1 confirms the namespace slug, repo slug,
// namespace id, repository id, and `doName` all describe the same row. KV
// is a candidate cache; a stale entry from before a rename or visibility
// flip must never authorize itself.

export type RepositoryRoute = {
  routeNamespaceSlug: string;
  routeRepoSlug: string;
  namespaceId: string;
  repositoryId: string;
  doName: string;
  visibility: RepositoryVisibility;
  source: "kv" | "d1";
};

export type RepositoryRouteResolutionMode = "route-cache-only" | "allow-d1-fallback";

export type RepositoryRouteResolutionOptions = {
  // Anonymous repository serving uses only the ROUTES candidate cache so a
  // scanner cannot force namespace/repo D1 lookups by walking arbitrary URLs.
  // Authenticated browser and PAT paths can fall back to D1 because they
  // already carry a principal that can be checked before data is served.
  mode: RepositoryRouteResolutionMode;
  db?: Db;
  log?: Logger;
};

export async function resolveRepositoryRoute(
  env: Env,
  namespaceSlug: string,
  repoSlug: string,
  options: RepositoryRouteResolutionOptions = { mode: "allow-d1-fallback" }
): Promise<RepositoryRoute | null> {
  const log = options.log ?? createLogger(env.LOG_LEVEL, { service: "RepoRoute" });
  const cached = await getRouteCacheRecord(env, namespaceSlug, repoSlug);
  if (!cached && options.mode === "route-cache-only") {
    log.debug("route:resolve-cache-only-miss", { namespaceSlug, repoSlug });
    return null;
  }

  const db = options.db ?? createDb(env.DB);
  const listing = await findRepositoryListing(db, { namespaceSlug, repoSlug });
  if (!listing) {
    log.debug("route:resolve-repo-not-found", { namespaceSlug, repoSlug });
    return null;
  }

  // A stale candidate must never admit the current occupant anonymously.
  // Git also requires a verified PAT whenever resolution used D1 fallback.
  const { repository } = listing;
  const matchesCandidate =
    cached !== null &&
    cached.repositoryId === repository.id &&
    cached.namespaceId === repository.namespaceId &&
    cached.doName === repository.doName;
  if (cached && !matchesCandidate) {
    log.debug("route:resolve-kv-stale", {
      namespaceSlug,
      repoSlug,
      cachedRepositoryId: cached.repositoryId,
      cachedNamespaceId: cached.namespaceId,
      cachedDoName: cached.doName,
      repositoryId: repository.id,
    });
    if (options.mode === "route-cache-only") return null;
  }
  log.debug(matchesCandidate ? "route:resolve-kv-hit" : "route:resolve-d1-hit", {
    namespaceSlug,
    repoSlug,
    repositoryId: repository.id,
  });
  return {
    routeNamespaceSlug: namespaceSlug,
    routeRepoSlug: repoSlug,
    namespaceId: repository.namespaceId,
    repositoryId: repository.id,
    doName: repository.doName,
    visibility: repository.visibility,
    source: matchesCandidate ? "kv" : "d1",
  };
}
