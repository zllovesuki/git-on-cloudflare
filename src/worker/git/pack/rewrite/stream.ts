import type { OrderedPackSnapshot } from "@/worker/git/operations/fetch/types";
import type { Logger } from "@/worker/common/logger";
import type { PassthroughPack } from "./layout";

import { bytesEqual, createDigestStream } from "@/worker/common";
import { createByteStream, readR2Chunks } from "@/worker/git/stream";
import { encodeOfsDeltaDistance } from "../packMeta";
import {
  PACK_TRAILER_BYTES,
  buildPackHeader,
  countRewriteSubrequest,
  type PackReadState,
  type RewriteOptions,
  type SelectionTable,
} from "./shared";

// ---------------------------------------------------------------------------
// Entry header construction
// ---------------------------------------------------------------------------

function buildEntryHeaderBytes(
  table: SelectionTable,
  sel: number,
  snapshot: OrderedPackSnapshot
): Uint8Array | undefined {
  const type = table.typeCodes[sel];
  const svStart = sel * 5;
  const svLen = table.sizeVarLens[sel];
  if (svLen === 0) return undefined;

  if (type === 6) {
    const base = table.baseSlots[sel];
    if (base < 0) return undefined;
    const distance = table.outputOffsets[sel] - table.outputOffsets[base];
    const distBytes = encodeOfsDeltaDistance(distance);
    const out = new Uint8Array(svLen + distBytes.length);
    out.set(table.sizeVarBuf.subarray(svStart, svStart + svLen), 0);
    out.set(distBytes, svLen);
    return out;
  }

  if (type === 7) {
    // The finalized base slot always identifies the same OID, including
    // when a duplicate had to be redirected or written as a full object.
    const base = table.baseSlots[sel];
    if (base < 0 || base >= table.count) return undefined;
    const { rawNames } = snapshot.packs[table.packSlots[base]].idx;
    const oidStart = table.entryIndices[base] * 20;
    const out = new Uint8Array(svLen + 20);
    out.set(table.sizeVarBuf.subarray(svStart, svStart + svLen), 0);
    out.set(rawNames.subarray(oidStart, oidStart + 20), svLen);
    return out;
  }

  // Non-delta: just the size varint (subarray is safe — table is immutable during streaming)
  return table.sizeVarBuf.subarray(svStart, svStart + svLen);
}

// ---------------------------------------------------------------------------
// Pack output and checksum
// ---------------------------------------------------------------------------

function streamWithDigest(
  body: (signal: AbortSignal) => AsyncGenerator<Uint8Array, void>,
  log: Logger,
  options: RewriteOptions,
  onComplete?: () => void
): ReadableStream<Uint8Array> {
  return createByteStream(
    async function* (signal) {
      const digestStream = createDigestStream("SHA-1");
      const writer = digestStream.getWriter();
      let finished = false;
      try {
        for await (const chunk of body(signal)) {
          signal.throwIfAborted();
          await writer.write(chunk);
          yield chunk;
        }

        signal.throwIfAborted();
        await writer.close();
        const trailer = new Uint8Array(await digestStream.digest);
        finished = true;
        onComplete?.();
        yield trailer;
      } finally {
        if (!finished) {
          // Aborting the writer also rejects the digest that would normally be
          // read above. Consume that rejection on cancellation or source failure.
          void digestStream.digest.catch(() => {});
          await writer.abort();
        }
      }
    },
    log,
    options.signal
  );
}

// ---------------------------------------------------------------------------
// Complete pack reuse
// ---------------------------------------------------------------------------

export function createPassthroughStream(args: {
  env: Env;
  packs: PassthroughPack[];
  objectCount: number;
  wholePack?: Uint8Array;
  log: Logger;
  warnedFlags: Set<string>;
  options: RewriteOptions;
  startedAt: number;
}): ReadableStream<Uint8Array> {
  const { env, packs, objectCount, wholePack, log, warnedFlags, options } = args;
  const single = packs.length === 1;
  log.info("rewrite:passthrough", {
    packKey: single ? packs[0].packKey : undefined,
    packs: packs.length,
    objects: objectCount,
  });

  function onComplete() {
    log.info("rewrite:stream-complete", {
      passthrough: true,
      packs: packs.length,
      wholePackLoads: wholePack ? 1 : 0,
      timeMs: Date.now() - args.startedAt,
    });
  }

  async function* readPack(pack: PassthroughPack, signal: AbortSignal) {
    if (single && wholePack) {
      yield wholePack;
      return;
    }
    const { packKey, packBytes } = pack;
    // Hand off the reader as soon as R2 responds, keeping its limiter slot
    // until EOF or cancellation. Read directly so a stalled read can be
    // cancelled without waiting for a transform's pending pipe to drain.
    const reader = await new Promise<ReadableStreamDefaultReader<Uint8Array>>((resolve, reject) => {
      options.limiter
        .run("r2:get-pack", async () => {
          signal.throwIfAborted();
          countRewriteSubrequest(log, warnedFlags, options, `rewrite-passthrough:${packKey}`, {
            op: "r2:get-pack",
            packKey,
          });
          log.debug("rewrite:passthrough-read", { packKey, packBytes });
          const packObject = await env.REPO_BUCKET.get(packKey);
          if (!packObject?.body) throw new Error("rewrite: passthrough pack stream unavailable");
          const reader = packObject.body.getReader();
          resolve(reader);
          await reader.closed;
        })
        .catch(reject);
    });
    yield* readR2Chunks(reader, signal);
  }

  async function* body(signal: AbortSignal) {
    options.onProgress?.(`Enumerating objects: ${objectCount}, from ${packs.length} packs\n`);
    if (!single) yield buildPackHeader(objectCount);

    // Ingest verified each immutable pack's digest. Bind the framing to the
    // same index before completing the response, even if a read splits the
    // header or checksum. Only the source trailer needs a separate buffer.
    const trailer = new Uint8Array(PACK_TRAILER_BYTES);
    for (const pack of packs) {
      signal.throwIfAborted();
      const header = buildPackHeader(pack.count);
      const trailerStart = pack.packBytes - trailer.length;
      let offset = 0;
      try {
        for await (const chunk of readPack(pack, signal)) {
          const end = offset + chunk.length;
          if (end > pack.packBytes) throw new Error("rewrite: oversized passthrough pack");
          const headerBytes = Math.max(0, header.length - offset);
          if (
            headerBytes &&
            !bytesEqual(chunk.subarray(0, headerBytes), header.subarray(offset, end))
          ) {
            throw new Error("rewrite: passthrough pack header mismatch");
          }
          const bodyEnd = Math.max(0, trailerStart - offset);
          if (end > trailerStart) {
            trailer.set(chunk.subarray(bodyEnd), Math.max(0, offset - trailerStart));
          }
          offset = end;
          const data = chunk.subarray(single ? 0 : headerBytes, bodyEnd);
          if (data.length) yield data;
        }
        if (offset !== pack.packBytes) throw new Error("rewrite: truncated passthrough pack");
        if (!bytesEqual(trailer, pack.packChecksum)) {
          throw new Error("rewrite: passthrough pack checksum mismatch");
        }
      } catch (error) {
        if (!signal.aborted) {
          log.error("rewrite:passthrough-failed", {
            packKey: pack.packKey,
            offset,
            error: String(error),
          });
        }
        throw error;
      }
    }
    signal.throwIfAborted();
    options.onProgress?.(`Counting objects: 100% (${objectCount}/${objectCount}), done.\n`);
    if (single) {
      onComplete();
      yield trailer;
    }
  }

  // A single pack keeps its original header and SHA-1. In a combined pack
  // only the new header and each intact entry region contribute to the hash.
  return single
    ? createByteStream(body, log, options.signal)
    : streamWithDigest(body, log, options, onComplete);
}

// ---------------------------------------------------------------------------
// Rewrite stream (partial selections, duplicates or incompatible encodings)
// ---------------------------------------------------------------------------

async function* packPayload(
  table: SelectionTable,
  sel: number,
  state: PackReadState | undefined,
  signal: AbortSignal
) {
  const syntheticPayload = table.syntheticPayloads[sel];
  if (syntheticPayload) {
    yield syntheticPayload;
    return;
  }

  if (!state) {
    throw new Error(
      `rewrite: missing read state for pack#${table.packSlots[sel]} entry#${table.entryIndices[sel]}`
    );
  }

  let offset = table.offsets[sel] + table.headerLens[sel];
  let bytesLeft = table.payloadLens[sel];
  if (bytesLeft <= 0) return;

  if (state.wholePack) {
    yield state.wholePack.subarray(offset, offset + bytesLeft);
    return;
  }

  while (bytesLeft > 0) {
    signal.throwIfAborted();
    let window = await state.reader.readWindow(offset, bytesLeft);
    if (window.length === 0) {
      signal.throwIfAborted();
      window = await state.reader.readRange(offset, 1);
    }
    if (window.length === 0) {
      throw new Error(
        `rewrite: unexpected EOF while streaming pack#${table.packSlots[sel]} entry#${table.entryIndices[sel]}`
      );
    }

    yield window;
    offset += window.length;
    bytesLeft -= window.length;
  }
}

export function createRewriteStream(
  table: SelectionTable,
  snapshot: OrderedPackSnapshot,
  readStates: Map<number, PackReadState>,
  log: Logger,
  options: RewriteOptions,
  onComplete?: () => void
): ReadableStream<Uint8Array> {
  async function* body(signal: AbortSignal) {
    yield buildPackHeader(table.count);
    options.onProgress?.(`Enumerating objects: ${table.count}, from ${readStates.size} packs\n`);

    const progressInterval = Math.max(1, Math.floor(table.count / 10));
    for (let i = 0; i < table.count; i++) {
      const sel = table.outputOrder[i];
      const packSlot = table.packSlots[sel];
      const readState = readStates.get(packSlot);
      const headerBytes = buildEntryHeaderBytes(table, sel, snapshot);
      if (!readState && !table.syntheticPayloads[sel]) {
        const pack = snapshot.packs[packSlot];
        log.error("rewrite:missing-read-state", {
          sel,
          packSlot,
          entryIndex: table.entryIndices[sel],
          packKey: pack?.packKey,
          typeCode: table.typeCodes[sel],
          baseSel: table.baseSlots[sel],
        });
        throw new Error(
          `rewrite: missing read state for ${pack?.packKey}#${table.entryIndices[sel]}`
        );
      }

      if (!headerBytes) {
        const pack = snapshot.packs[packSlot];
        const baseSel = table.baseSlots[sel];
        log.error("rewrite:invalid-header-state", {
          sel,
          packSlot,
          entryIndex: table.entryIndices[sel],
          packKey: pack?.packKey,
          typeCode: table.typeCodes[sel],
          sizeVarLen: table.sizeVarLens[sel],
          baseSel,
          basePackSlot: baseSel >= 0 ? table.packSlots[baseSel] : undefined,
          baseEntryIndex: baseSel >= 0 ? table.entryIndices[baseSel] : undefined,
        });
        throw new Error(
          `rewrite: invalid header state for ${pack?.packKey}#${table.entryIndices[sel]}`
        );
      }

      yield headerBytes;
      yield* packPayload(table, sel, readState, signal);

      const streamed = i + 1;
      if (streamed === table.count) {
        options.onProgress?.(`Counting objects: 100% (${table.count}/${table.count}), done.\n`);
      } else if (streamed % progressInterval === 0) {
        const percent = Math.round((streamed / table.count) * 100);
        options.onProgress?.(`Counting objects: ${percent}% (${streamed}/${table.count})\r`);
      }
    }
  }

  return streamWithDigest(body, log, options, onComplete);
}
