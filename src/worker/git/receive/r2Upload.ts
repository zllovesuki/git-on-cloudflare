import { bytesEqual, createDigestStream, type Logger } from "@/worker/common";
import { packIndexKey, packRefsKey } from "@/worker/keys";
import type { Limiter } from "../operations/limits";
import { appendBytes } from "./bytes";

const MULTIPART_PART_BYTES = 8 * 1024 * 1024;
const PACK_HEADER_BYTES = 12;
const PACK_TRAILER_BYTES = 20;
const UPLOAD_PROGRESS_STEPS = 20;

export type StagedPackUpload = {
  packKey: string;
  packBytes: number;
  cleanup(): Promise<void>;
};

function formatProgressBytes(bytes: number): string {
  if (bytes >= 1024 * 1024) {
    return `${(bytes / 1024 / 1024).toFixed(1)} MiB`;
  }
  if (bytes >= 1024) {
    return `${(bytes / 1024).toFixed(1)} KiB`;
  }
  return `${bytes} B`;
}

function emitKnownLengthUploadProgress(args: {
  onProgress?: (message: string) => void;
  uploadedBytes: number;
  totalBytes: number;
  progressInterval: number;
  lastReportedStep: number;
}): number {
  if (!args.onProgress || args.totalBytes <= 0) return args.lastReportedStep;

  const percent = Math.floor((args.uploadedBytes / args.totalBytes) * 100);
  const nextStep = Math.min(
    UPLOAD_PROGRESS_STEPS,
    Math.floor(args.uploadedBytes / args.progressInterval)
  );
  if (nextStep <= args.lastReportedStep && args.uploadedBytes < args.totalBytes) {
    return args.lastReportedStep;
  }

  if (args.uploadedBytes >= args.totalBytes) {
    args.onProgress(
      `Uploading pack to object storage: 100% (${formatProgressBytes(args.totalBytes)}/${formatProgressBytes(args.totalBytes)}), done.\n`
    );
    return UPLOAD_PROGRESS_STEPS;
  }

  args.onProgress(
    `Uploading pack to object storage: ${percent}% (${formatProgressBytes(args.uploadedBytes)}/${formatProgressBytes(args.totalBytes)})\r`
  );
  return nextStep;
}

function emitStreamingUploadProgress(args: {
  onProgress?: (message: string) => void;
  uploadedBytes: number;
  reportEveryBytes: number;
  lastReportedBytes: number;
}): number {
  if (!args.onProgress) return args.lastReportedBytes;
  if (args.uploadedBytes < args.reportEveryBytes) return args.lastReportedBytes;
  if (args.uploadedBytes - args.lastReportedBytes < args.reportEveryBytes) {
    return args.lastReportedBytes;
  }
  args.onProgress(
    `Uploading pack to object storage: ${formatProgressBytes(args.uploadedBytes)} uploaded\r`
  );
  return args.uploadedBytes;
}

function parseContentLength(request: Request): number | undefined {
  const raw = request.headers.get("Content-Length");
  if (!raw) return undefined;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed < 0) return undefined;
  return parsed;
}

export function getRemainingBodyLength(
  request: Request,
  bytesConsumed: number
): number | undefined {
  const contentLength = parseContentLength(request);
  if (contentLength === undefined || contentLength < bytesConsumed) return undefined;
  return contentLength - bytesConsumed;
}

function validatePackHeader(prefix: Uint8Array<ArrayBufferLike>): void {
  if (prefix.byteLength < PACK_HEADER_BYTES) return;
  if (prefix[0] !== 0x50 || prefix[1] !== 0x41 || prefix[2] !== 0x43 || prefix[3] !== 0x4b) {
    throw new Error("receive-pack body did not begin with a valid PACK header.");
  }
  const version = (prefix[4] << 24) | (prefix[5] << 16) | (prefix[6] << 8) | prefix[7];
  if (version !== 2) {
    throw new Error(`Unsupported pack version ${version}.`);
  }
}

type StagePackOptions = {
  env: Env;
  log: Logger;
  packKey: string;
  packStream: ReadableStream<Uint8Array>;
  expectedLength?: number;
  limiter: Limiter;
  countSubrequest(op: string, n?: number): void;
  onProgress?: (message: string) => void;
};

async function updateTrailerWindow(
  digestWriter: WritableStreamDefaultWriter<Uint8Array>,
  tail: Uint8Array,
  chunk: Uint8Array
): Promise<Uint8Array> {
  // Retain just the possible checksum. Large input chunks can go straight
  // into the digest without allocating a combined copy of the payload.
  if (chunk.byteLength >= PACK_TRAILER_BYTES) {
    const end = chunk.byteLength - PACK_TRAILER_BYTES;
    if (tail.byteLength) await digestWriter.write(tail);
    if (end) await digestWriter.write(chunk.subarray(0, end));
    return chunk.slice(end);
  }

  const combined = appendBytes(tail, chunk);
  if (combined.byteLength <= PACK_TRAILER_BYTES) return combined;
  const end = combined.byteLength - PACK_TRAILER_BYTES;
  await digestWriter.write(combined.subarray(0, end));
  return combined.subarray(end);
}

// Both the fixed-length and multipart writers must see exactly the bytes we
// validate. Await each write to keep backpressure on the request body.
async function copyPack(
  args: StagePackOptions,
  reader: ReadableStreamDefaultReader<Uint8Array>,
  write: (chunk: Uint8Array) => Promise<void>
): Promise<number> {
  const digest = createDigestStream("SHA-1");
  const writer = digest.getWriter();
  let header: Uint8Array = new Uint8Array(0);
  let tail: Uint8Array = new Uint8Array(0);
  let totalBytes = 0;
  const progressInterval = Math.max(
    1,
    Math.floor((args.expectedLength ?? 0) / UPLOAD_PROGRESS_STEPS)
  );
  let lastReported = 0;

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value.byteLength) continue;
      totalBytes += value.byteLength;
      if (header.byteLength < PACK_HEADER_BYTES) {
        header = appendBytes(header, value.subarray(0, PACK_HEADER_BYTES - header.byteLength));
        validatePackHeader(header);
      }
      tail = await updateTrailerWindow(writer, tail, value);
      await write(value);
      if (args.expectedLength === undefined) {
        lastReported = emitStreamingUploadProgress({
          onProgress: args.onProgress,
          uploadedBytes: totalBytes,
          reportEveryBytes: MULTIPART_PART_BYTES,
          lastReportedBytes: lastReported,
        });
      } else {
        lastReported = emitKnownLengthUploadProgress({
          onProgress: args.onProgress,
          uploadedBytes: totalBytes,
          totalBytes: args.expectedLength,
          progressInterval,
          lastReportedStep: lastReported,
        });
      }
    }

    if (args.expectedLength !== undefined && totalBytes !== args.expectedLength) {
      throw new Error("Received pack length did not match Content-Length.");
    }
    if (totalBytes < PACK_HEADER_BYTES + PACK_TRAILER_BYTES) {
      throw new Error("Received pack body was too short.");
    }

    await writer.close();
    if (!bytesEqual(new Uint8Array(await digest.digest), tail)) {
      throw new Error("Received pack trailer SHA-1 did not match the streamed body.");
    }
    return totalBytes;
  } catch (error) {
    // Aborting the writer can also reject the digest promise.
    await Promise.allSettled([writer.abort(error), digest.digest]);
    throw error;
  } finally {
    writer.releaseLock();
  }
}

async function stageKnownLengthPack(
  args: StagePackOptions,
  reader: ReadableStreamDefaultReader<Uint8Array>,
  expectedLength: number
): Promise<number> {
  if (expectedLength <= 0) {
    throw new Error("Streaming receive expected a non-empty pack body.");
  }
  args.onProgress?.(
    `Uploading pack to object storage: 0% (0 B/${formatProgressBytes(expectedLength)})\r`
  );
  const fixed = new FixedLengthStream(expectedLength);
  const writer = fixed.writable.getWriter();
  args.countSubrequest("r2:put-pack");
  const put = args.limiter.run("r2:put-pack", () =>
    args.env.REPO_BUCKET.put(args.packKey, fixed.readable)
  );
  const pump = copyPack(args, reader, (chunk) => writer.write(chunk)).then(async (bytes) => {
    await writer.close();
    return bytes;
  });

  try {
    // Observe both promises immediately. R2 can fail before it starts reading,
    // and a bad checksum can fail the producer while the put is still running.
    const [bytes] = await Promise.all([pump, put]);
    return bytes;
  } catch (error) {
    // Settle the put before deleting its key so a late write cannot resurrect it.
    await Promise.allSettled([
      reader.cancel(error),
      fixed.readable.cancel(error),
      writer.abort(error),
      pump,
      put,
    ]);
    throw error;
  } finally {
    writer.releaseLock();
  }
}

async function stageMultipartPack(
  args: StagePackOptions,
  reader: ReadableStreamDefaultReader<Uint8Array>
): Promise<number> {
  args.onProgress?.("Uploading pack to object storage: streaming upload started\n");
  args.countSubrequest("r2:create-pack-multipart");
  const upload = await args.limiter.run("r2:create-pack-multipart", () =>
    args.env.REPO_BUCKET.createMultipartUpload(args.packKey)
  );

  try {
    const uploadedParts: R2UploadedPart[] = [];
    const part = new Uint8Array(MULTIPART_PART_BYTES);
    let filled = 0;

    async function flushPart() {
      const partNumber = uploadedParts.length + 1;
      args.countSubrequest("r2:upload-pack-part");
      const uploaded = await args.limiter.run("r2:upload-pack-part", () =>
        upload.uploadPart(partNumber, part.subarray(0, filled))
      );
      uploadedParts.push(uploaded);
      // R2 has consumed this slice. It is now safe to reuse the buffer.
      filled = 0;
    }

    const totalBytes = await copyPack(args, reader, async (chunk) => {
      let offset = 0;
      while (offset < chunk.byteLength) {
        const length = Math.min(chunk.byteLength - offset, part.byteLength - filled);
        part.set(chunk.subarray(offset, offset + length), filled);
        offset += length;
        filled += length;
        if (filled === part.byteLength) await flushPart();
      }
    });

    // An exact multiple of the part size already ended with a full part.
    if (filled > 0) await flushPart();
    args.countSubrequest("r2:complete-pack-multipart");
    await args.limiter.run("r2:complete-pack-multipart", () => upload.complete(uploadedParts));
    args.onProgress?.(
      `Uploading pack to object storage: done (${formatProgressBytes(totalBytes)})\n`
    );
    return totalBytes;
  } catch (error) {
    args.countSubrequest("r2:abort-pack-multipart");
    try {
      await args.limiter.run("r2:abort-pack-multipart", () => upload.abort());
      args.log.debug("receive:multipart-aborted", { packKey: args.packKey });
    } catch (abortError) {
      args.log.warn("receive:multipart-abort-failed", {
        packKey: args.packKey,
        error: String(abortError),
      });
    }
    throw error;
  }
}

export async function stagePackToR2(args: StagePackOptions): Promise<StagedPackUpload> {
  const { env, packKey, limiter, countSubrequest, log, expectedLength } = args;
  const reader = args.packStream.getReader();

  async function cleanup() {
    // These immutable artifacts share one publication decision. A single
    // idempotent delete also leaves more request budget for abort recovery.
    const keys = [packKey, packIndexKey(packKey), packRefsKey(packKey)];
    countSubrequest("r2:delete-staged-pack");
    await limiter.run("r2:delete-staged-pack", () => env.REPO_BUCKET.delete(keys));
    log.debug("receive:staged-pack-deleted", { packKey, artifactCount: keys.length });
  }

  try {
    const packBytes =
      expectedLength === undefined
        ? await stageMultipartPack(args, reader)
        : await stageKnownLengthPack(args, reader, expectedLength);
    log.debug("receive:pack-staged", {
      packKey,
      packBytes,
      multipart: expectedLength === undefined,
    });
    return { packKey, packBytes, cleanup };
  } catch (error) {
    await reader.cancel(error).catch((cancelError) => {
      log.warn("receive:cancel-pack-failed", { packKey, error: String(cancelError) });
    });
    await cleanup().catch((cleanupError) => {
      log.warn("receive:staged-pack-cleanup-failed", { packKey, error: String(cleanupError) });
    });
    throw error;
  } finally {
    reader.releaseLock();
  }
}

export async function deleteStagedPack(upload: StagedPackUpload | undefined): Promise<void> {
  if (!upload) return;
  await upload.cleanup();
}
