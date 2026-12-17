import { DELIM, FLUSH, MAX_PKT_LINE_BYTES, RESPONSE_END } from "@/worker/git/core/pktline";

const MAX_COMMAND_SECTION_BYTES = 256 * 1024;

export async function readPktSectionStream(
  body: ReadableStream<Uint8Array>,
  signal?: AbortSignal
): Promise<{
  lines: string[];
  bytesConsumed: number;
  packStream: ReadableStream<Uint8Array>;
}> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  const lines: string[] = [];
  let remaining: Uint8Array = new Uint8Array(0);
  let bytesConsumed = 0;

  // A disconnect can arrive while read() is waiting for the next chunk.
  // Wake that read even if the producer never sends another byte.
  function onAbort() {
    void reader.cancel(signal?.reason).catch(() => {});
  }
  function releaseReader() {
    signal?.removeEventListener("abort", onAbort);
    reader.releaseLock();
  }
  signal?.addEventListener("abort", onAbort, { once: true });

  // Commands can span many transport chunks. Count only the bytes requested
  // by pkt-line framing, since a chunk may also contain most of the pack.
  async function readCommandBytes(length: number): Promise<Uint8Array> {
    if (bytesConsumed + length > MAX_COMMAND_SECTION_BYTES) {
      throw new Error("Receive-pack command section exceeded the supported size.");
    }
    bytesConsumed += length;
    const bytes = new Uint8Array(length);
    let offset = 0;
    while (offset < length) {
      if (!remaining.byteLength) {
        const next = await reader.read();
        signal?.throwIfAborted();
        if (next.done) {
          throw new Error("Receive-pack command section ended before the flush packet.");
        }
        remaining = next.value;
      }
      const count = Math.min(length - offset, remaining.byteLength);
      bytes.set(remaining.subarray(0, count), offset);
      remaining = remaining.subarray(count);
      offset += count;
    }
    return bytes;
  }

  try {
    signal?.throwIfAborted();
    while (true) {
      const header = decoder.decode(await readCommandBytes(4));
      if (header === FLUSH) break;
      if (header === DELIM || header === RESPONSE_END) {
        throw new Error("Unexpected protocol delimiter in receive-pack command section.");
      }

      const length = Number.parseInt(header, 16);
      if (!/^[0-9a-f]{4}$/i.test(header) || length < 4 || length > MAX_PKT_LINE_BYTES) {
        throw new Error("Malformed pkt-line header in receive-pack command section.");
      }
      const payload = await readCommandBytes(length - 4);
      lines.push(decoder.decode(payload).replace(/\r?\n$/, ""));
    }
  } catch (error) {
    await reader.cancel(error).catch(() => {});
    releaseReader();
    throw error;
  }

  // Hand off the unread suffix exactly once. The pack consumer owns the
  // initial request reader until it reaches EOF or cancels the upload.
  const packStream = new ReadableStream<Uint8Array>({
    start(controller) {
      if (remaining.byteLength) controller.enqueue(remaining);
      remaining = new Uint8Array(0);
    },
    async pull(controller) {
      try {
        const next = await reader.read();
        signal?.throwIfAborted();
        if (next.done) {
          releaseReader();
          controller.close();
          return;
        }
        controller.enqueue(next.value);
      } catch (error) {
        releaseReader();
        throw error;
      }
    },
    async cancel(reason) {
      try {
        await reader.cancel(reason);
      } finally {
        releaseReader();
      }
    },
  });
  return { lines, bytesConsumed, packStream };
}
