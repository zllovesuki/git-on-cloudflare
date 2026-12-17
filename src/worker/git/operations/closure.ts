import type { CacheContext } from "@/worker/cache";

import { createLogger } from "@/worker/common";
import { hasObjectsBatch } from "@/worker/git/object-store";

/**
 * Finds the subset of client-advertised haves that the server can already
 * satisfy from the active pack snapshot.
 */
export async function findCommonHaves(
  env: Env,
  repoId: string,
  haves: string[],
  cacheCtx?: CacheContext
): Promise<string[]> {
  // parseFetchArgs already normalized and deduplicated this round. A common
  // base may occur late in the list, especially after a long divergence.
  const present = await hasObjectsBatch(env, repoId, haves, cacheCtx);
  const found = haves.filter((_, index) => present[index]);

  const log = createLogger(env.LOG_LEVEL, { service: "FindCommonHaves", repoId });
  log.debug("common:haves", {
    requested: haves.length,
    found: found.length,
  });
  return found;
}
