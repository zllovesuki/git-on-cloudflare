import { asBodyInit } from "@/worker/common";
import { concatChunks, flushPkt } from "@/worker/git/core/pktline";
import {
  createSidebandPacketChunks,
  enqueueSidebandPayload,
} from "@/worker/git/operations/fetch/sideband";

export type ReceiveResponseMode = "plain" | "side-band-64k";

// Preflight and streamed results use the same framing. Channel 1 requires
// report-status. Without it a rejection must still reach the client on 3.
function* receiveResultPackets(reportStatusBody?: Uint8Array, rejection?: string) {
  if (reportStatusBody) {
    yield* createSidebandPacketChunks(1, reportStatusBody);
  } else if (rejection) {
    yield* createSidebandPacketChunks(3, new TextEncoder().encode(`fatal: ${rejection}\n`));
  }
  yield flushPkt();
}

export function buildReceiveResultResponse(args: {
  mode: ReceiveResponseMode;
  reportStatusBody?: Uint8Array;
  rejection?: string;
  changed: boolean;
  empty: boolean;
}): Response {
  if (args.mode === "plain" && !args.reportStatusBody && args.rejection) {
    return new Response(`${args.rejection}\n`, {
      status: 400,
      headers: { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store" },
    });
  }
  const body =
    args.mode === "side-band-64k"
      ? concatChunks([...receiveResultPackets(args.reportStatusBody, args.rejection)])
      : (args.reportStatusBody ?? new Uint8Array(0));

  return new Response(asBodyInit(body), {
    status: 200,
    headers: {
      "Content-Type": "application/x-git-receive-pack-result",
      // Receive-pack is credentialed and mutating; never sit in shared
      // caches regardless of repo visibility.
      "Cache-Control": "no-store",
      "X-Repo-Changed": args.changed ? "1" : "0",
      "X-Repo-Empty": args.empty ? "1" : "0",
    },
  });
}

export class ReceiveSidebandWriter {
  private readonly controller: ReadableStreamDefaultController<Uint8Array>;

  constructor(controller: ReadableStreamDefaultController<Uint8Array>) {
    this.controller = controller;
  }

  progress(message: string): void {
    enqueueSidebandPayload(this.controller, 2, new TextEncoder().encode(message));
  }

  finish(reportStatusBody?: Uint8Array, rejection?: string): void {
    for (const packet of receiveResultPackets(reportStatusBody, rejection)) {
      this.controller.enqueue(packet);
    }
  }
}
