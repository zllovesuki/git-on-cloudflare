import type { Logger } from "@/worker/common/logger";
import { COMPACTION_DELETE_PREFIX, type PendingCompactionDelete } from "../../repoState";
import { scheduleAlarmIfSooner } from "../../scheduler";
import { COMPACTION_REARM_DELAY_MS } from "../shared";

/**
 * Recover missed deletion messages and lost acknowledgements. An early alarm
 * (for example, one scheduled by a push) must respect the reader grace period.
 * Retry only a small batch per alarm, even after a prolonged queue outage.
 */
export async function retryPendingCompactionDeletes(
  ctx: DurableObjectState,
  env: Env,
  logger: Logger
): Promise<boolean> {
  const pending = await ctx.storage.list<PendingCompactionDelete>({
    prefix: COMPACTION_DELETE_PREFIX,
    limit: 16,
  });
  if (pending.size === 0) return false;

  const now = Date.now();
  const retryAt = now + COMPACTION_REARM_DELAY_MS;
  let nextAlarm = Infinity;
  const doId = ctx.id.toString();
  for (const [key, record] of pending) {
    // An acknowledgement may arrive during queue I/O. Never write this key
    // back after sending, or a successful delete could be retried forever.
    if (record.retryAt <= now) {
      await ctx.storage.put(key, { ...record, retryAt });
      nextAlarm = Math.min(nextAlarm, retryAt);
    } else {
      nextAlarm = Math.min(nextAlarm, record.retryAt);
    }
  }
  await scheduleAlarmIfSooner(ctx, env, nextAlarm);

  for (const [key, record] of pending) {
    if (record.retryAt > now) continue;
    const cleanupId = key.slice(COMPACTION_DELETE_PREFIX.length);
    try {
      await env.REPO_TASKS_QUEUE.send({
        kind: "compaction-delete",
        doId,
        cleanupId,
        packKeys: record.result.supersededPackKeys,
      });
      logger.info("compaction:delete-requeued", { cleanupId });
    } catch (error) {
      logger.warn("compaction:delete-requeue-failed", { cleanupId, error: String(error) });
    }
  }
  return true;
}
