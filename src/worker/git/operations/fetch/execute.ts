import type { OrderedPackSnapshotEntry, ServeUploadPackPlan } from "./types";
import type { RewriteOptions } from "@/worker/git/pack/rewrite/shared";

import { rewritePackResult, type PackRewriteResult } from "@/worker/git/pack/rewrite";
import { createLogger } from "@/worker/common/logger";
import { loadIdxView } from "@/worker/git/object-store/idxView";

export async function resolvePackStreamResult(
  env: Env,
  plan: ServeUploadPackPlan,
  options: RewriteOptions
): Promise<PackRewriteResult> {
  const { snapshot, cacheCtx, neededEntries, repoId } = plan;
  const remaining = snapshot.remaining;
  if (!remaining?.length) return rewritePackResult(env, snapshot, neededEntries, options);

  // A logical fast-forward can still be stored as a thin delta against a
  // much older pack. Resolve only the physical bases needed for this client,
  // using the original catalog order even if a push raced the response.
  const log = createLogger(env.LOG_LEVEL, { service: "StreamFetchV2", repoId });
  let cursor = 0;
  return rewritePackResult(env, snapshot, neededEntries, {
    ...options,
    async loadNextFallbackPack(): Promise<OrderedPackSnapshotEntry | undefined> {
      options.signal?.throwIfAborted();
      const row = remaining[cursor++];
      if (!row) return undefined;
      const { packKey, packBytes } = row;
      const idx = await loadIdxView(env, packKey, cacheCtx, packBytes);
      if (!idx) {
        log.warn("stream:fetch:missing-fallback-index", { packKey });
        throw new Error("Missing index for delta-base lookup");
      }
      log.debug("stream:fetch:load-fallback-index", { packKey, objectCount: idx.count });
      return { packKey, packBytes, idx };
    },
  });
}
