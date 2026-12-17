import { type RepoQueueMessageHandle, type RouteCacheSyncMessage } from "./types";

import { reconcileRouteCache } from "@/worker/repositories/routeCache";
import { createQueueTaskContext, retryQueueMessage } from "./context";

const SYNC_RETRY_DELAY_SECONDS = 30;

export async function handleRouteCacheSyncMessage(
  message: Omit<RepoQueueMessageHandle<RouteCacheSyncMessage>, "body">,
  body: RouteCacheSyncMessage,
  env: Env,
  ctx: ExecutionContext
): Promise<void> {
  const task = createQueueTaskContext({
    env,
    ctx,
    repoLabel: body.repositoryId,
    operation: "route-cache-sync",
    subrequestBudget: 25,
  });
  const log = task.logFor({ service: "RouteCacheSync" });
  log.debug("route-sync:start", {
    repositoryId: body.repositoryId,
    namespaceSlug: body.namespaceSlug,
    repoSlug: body.repoSlug,
    enqueuedAt: body.enqueuedAt,
  });

  try {
    await reconcileRouteCache(env, task.db, body.namespaceSlug, body.repoSlug, body.repositoryId);
    log.info("route-sync:end", {
      repositoryId: body.repositoryId,
      namespaceSlug: body.namespaceSlug,
      repoSlug: body.repoSlug,
    });
    message.ack();
  } catch (error) {
    log.warn("route-sync:retry", { repositoryId: body.repositoryId, error: String(error) });
    retryQueueMessage(message, SYNC_RETRY_DELAY_SECONDS);
  }
}
