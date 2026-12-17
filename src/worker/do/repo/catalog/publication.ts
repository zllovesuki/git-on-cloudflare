import { compactionPackKey, receivePackKey } from "@/worker/keys";
import { asTypedStorage, compactionDeleteKey, type RepoStateSchema } from "../repoState";
import { abortCompactionLease, abortReceiveLease } from "./leases";
import type { ReceivePublication } from "./receive";
import type { CompactionPublication } from "./compaction/plan";

export type PublicationResolution<T> = T | { status: "aborted" } | { status: "unknown" };

// A dropped reply leaves two possibilities. The publish transaction either
// consumed the lease and wrote its receipt, or the lease can still be revoked.
// Revoke under the same DO transaction as the receipt check so even a late
// finalize cannot publish a pack after we authorize its deletion.
export async function resolveReceivePublication(
  ctx: DurableObjectState,
  token: string,
  packKey?: string
): Promise<PublicationResolution<ReceivePublication>> {
  if (packKey !== undefined && packKey !== receivePackKey(ctx.id.toString(), token)) {
    return { status: "unknown" };
  }
  const store = asTypedStorage<RepoStateSchema>(ctx.storage);
  const receipt = await store.get("lastReceivePublication");
  if (receipt?.token === token && receipt.packKey === packKey) return receipt.result;

  // A newer push may have replaced this receipt. A missing lease alone is
  // never proof that a previous publication failed.
  if (await abortReceiveLease(ctx, token)) return { status: "aborted" };
  return { status: "unknown" };
}

export async function resolveCompactionPublication(
  ctx: DurableObjectState,
  token: string,
  packKey: string
): Promise<PublicationResolution<CompactionPublication>> {
  if (packKey !== compactionPackKey(ctx.id.toString(), token)) return { status: "unknown" };
  const store = asTypedStorage<RepoStateSchema>(ctx.storage);
  // The durable cleanup record is also a receipt for the catalog swap.
  const pending = await store.get(compactionDeleteKey(token));
  if (pending?.result.targetPackKey === packKey) return pending.result;
  if (await abortCompactionLease(ctx, token)) return { status: "aborted" };
  return { status: "unknown" };
}
