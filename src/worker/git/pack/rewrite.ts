import type { OrderedPackSnapshot, SelectedPackEntries } from "@/worker/git/operations/fetch/types";

import { createLogger } from "@/worker/common";
import {
  buildSelection,
  buildOutputOrder,
  canPassthroughSinglePack,
  computeOutputOffsets,
} from "./rewrite/plan";
import {
  ensurePackReadState,
  type PackReadState,
  type RewriteFailure,
  type RewriteFailureRecorder,
  type RewriteOptions,
} from "./rewrite/shared";
import { createPassthroughStream, createRewriteStream } from "./rewrite/stream";

export type PackRewriteResult =
  | { status: "ok"; stream: ReadableStream<Uint8Array> }
  | { status: "failed"; failure: RewriteFailure };

export async function rewritePackResult(
  env: Env,
  source: OrderedPackSnapshot,
  needed: SelectedPackEntries,
  options: RewriteOptions
): Promise<PackRewriteResult> {
  const log = createLogger(env.LOG_LEVEL, { service: "PackRewrite" });
  const startedAt = Date.now();
  const warnedFlags = new Set<string>();
  const failure: RewriteFailureRecorder = options.failure ?? {};
  const rewriteOptions: RewriteOptions = { ...options, failure };
  // A compaction may append fallback indexes to its working order. The
  // caller's source snapshot stays immutable, including on failed rewrites.
  const snapshot = options.loadNextFallbackPack ? { packs: [...source.packs] } : source;

  function failed(reason: string, retryable: boolean, details?: Record<string, unknown>) {
    return {
      status: "failed" as const,
      failure: failure.value || { reason, retryable, details },
    };
  }

  if (rewriteOptions.signal?.aborted) {
    return failed("aborted", true);
  }

  async function passthrough(readerStates: Map<number, PackReadState>): Promise<PackRewriteResult> {
    const readState = await ensurePackReadState(
      env,
      snapshot.packs[0]!,
      0,
      readerStates,
      log,
      warnedFlags,
      rewriteOptions
    );

    log.info("rewrite:passthrough", {
      packKey: snapshot.packs[0]?.packKey,
      objects: snapshot.packs[0].idx.count,
    });

    return {
      status: "ok",
      stream: createPassthroughStream({
        env,
        snapshotPack: snapshot.packs[0]!,
        readState,
        log,
        warnedFlags,
        options: rewriteOptions,
        onComplete: () => {
          log.info("rewrite:stream-complete", {
            passthrough: true,
            wholePackLoads: countWholePackLoads(readerStates),
            timeMs: Date.now() - startedAt,
          });
        },
      }),
    };
  }

  // The planner emits one position per distinct OID. If a complete catalog
  // has only this pack and every row was selected, it needs no rewrite table.
  // A source-only compaction snapshot can still have external REF_DELTA bases.
  const allowPassthrough = !options.loadNextFallbackPack && options.allowOfsDelta !== false;
  if (
    allowPassthrough &&
    snapshot.packs.length === 1 &&
    needed.count === snapshot.packs[0].idx.count
  ) {
    return passthrough(new Map());
  }

  const selection = await buildSelection(env, snapshot, needed, log, warnedFlags, rewriteOptions);
  if (!selection) {
    return failed("selection-failed", true, { needed: needed.count });
  }
  const { table, readerStates } = selection;
  // A partial selection can become complete when resolving delta bases.
  if (allowPassthrough && canPassthroughSinglePack(snapshot, table)) {
    return passthrough(readerStates);
  }

  if (!buildOutputOrder(table, log)) {
    return failed("topology-incomplete", false, { selected: table.count });
  }
  if (options.allowOfsDelta === false) {
    // OFS and REF carry the same compressed delta program. Once all base
    // slots are final, only the output type and base reference need changing.
    // Preserve the original header length for the source payload offset.
    for (let sel = 0; sel < table.count; sel++) {
      if (table.typeCodes[sel] === 6) {
        table.typeCodes[sel] = 7;
        table.sizeVarBuf[sel * 5] |= 0x10;
      }
    }
  }
  if (!computeOutputOffsets(table, log)) {
    return failed("invalid-output-layout", false, { selected: table.count });
  }

  return {
    status: "ok",
    stream: createRewriteStream(table, snapshot, readerStates, log, rewriteOptions, () => {
      log.info("rewrite:stream-complete", {
        passthrough: false,
        wholePackLoads: countWholePackLoads(readerStates),
        timeMs: Date.now() - startedAt,
      });
    }),
  };
}

function countWholePackLoads(readerStates: Map<number, PackReadState>): number {
  let count = 0;
  for (const state of readerStates.values()) {
    if (state.wholePack) count++;
  }
  return count;
}
