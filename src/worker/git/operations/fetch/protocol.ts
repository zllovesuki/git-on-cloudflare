import type { CacheContext } from "@/worker/cache";

import { asBodyInit } from "@/worker/common";
import { responseCacheControl } from "@/worker/cache/policy";
import { pktLine, flushPkt, concatChunks } from "@/worker/git/core";

/**
 * This v2 response ends the negotiation round with a flush. `ready` is a
 * separate line reserved for a response that also contains a packfile.
 */
export function buildAckOnlyResponse(ackOids: string[], cacheCtx?: CacheContext): Response {
  const chunks = [pktLine("acknowledgments\n")];
  if (ackOids.length === 0) chunks.push(pktLine("NAK\n"));
  for (const oid of ackOids) chunks.push(pktLine(`ACK ${oid}\n`));
  chunks.push(flushPkt());

  return new Response(asBodyInit(concatChunks(chunks)), {
    status: 200,
    headers: {
      "Content-Type": "application/x-git-upload-pack-result",
      "Cache-Control": responseCacheControl(cacheCtx),
    },
  });
}
