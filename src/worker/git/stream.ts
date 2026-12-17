import { createLogger, type Logger } from "@/worker/common/logger";

/** Cancel the reader itself so an outstanding read wakes up on disconnect. */
export async function* readR2Chunks(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  signal?: AbortSignal
): AsyncGenerator<Uint8Array, void> {
  let completed = false;
  let cancellation: Promise<void> | undefined;
  function cancel() {
    cancellation ??= reader.cancel(signal?.reason).catch((error) => {
      createLogger(undefined, { service: "GitStream" }).warn("stream:reader-cancel-failed", {
        error: String(error),
      });
    });
  }

  signal?.addEventListener("abort", cancel, { once: true });
  try {
    signal?.throwIfAborted();
    while (true) {
      const next = await reader.read();
      // A cancelled read also resolves with done=true. Never treat that as
      // a complete object or let a partial index enter the cache.
      signal?.throwIfAborted();
      if (next.done) {
        completed = true;
        return;
      }
      yield next.value;
    }
  } finally {
    signal?.removeEventListener("abort", cancel);
    if (!completed) {
      cancel();
      await cancellation;
    }
    reader.releaseLock();
  }
}

/** Keep a single output buffer for abortable reads, including short final ranges. */
export async function readR2Bytes(
  object: R2ObjectBody,
  signal?: AbortSignal,
  maxBytes = object.size
): Promise<Uint8Array> {
  if (!signal) return new Uint8Array(await object.arrayBuffer());
  const bytes = new Uint8Array(Math.min(maxBytes, object.size));
  let offset = 0;
  for await (const chunk of readR2Chunks(object.body.getReader(), signal)) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  return bytes.subarray(0, offset);
}

/**
 * Advance the producer once per read. A request abort must also wake a paused
 * producer, and cancelling the response must interrupt any active upstream read.
 */
export function createByteStream(
  produce: (signal: AbortSignal) => AsyncGenerator<Uint8Array, void>,
  log: Logger,
  requestSignal?: AbortSignal
): ReadableStream<Uint8Array> {
  const cancellation = new AbortController();
  const chunks = produce(cancellation.signal);
  let onAbort: () => void;

  async function cancel(reason: unknown): Promise<void> {
    requestSignal?.removeEventListener("abort", onAbort);
    log.debug("stream:cancelled");
    // return() alone queues behind an outstanding next(). Signal first so the
    // operation being awaited (in particular a live R2 body) can stop too.
    cancellation.abort(reason);
    try {
      await chunks.return();
    } catch (error) {
      log.warn("stream:cancel-failed", { error: String(error) });
    }
  }

  return new ReadableStream<Uint8Array>(
    {
      start(controller) {
        onAbort = () => {
          controller.close();
          void cancel(requestSignal?.reason);
        };
        if (requestSignal?.aborted) onAbort();
        else requestSignal?.addEventListener("abort", onAbort, { once: true });
      },
      async pull(controller) {
        try {
          const next = await chunks.next();
          if (cancellation.signal.aborted) return;
          if (next.done) {
            requestSignal?.removeEventListener("abort", onAbort);
            controller.close();
          } else {
            controller.enqueue(next.value);
          }
        } catch (error) {
          if (cancellation.signal.aborted) return;
          requestSignal?.removeEventListener("abort", onAbort);
          log.error("stream:producer-error", { error: String(error) });
          throw error;
        }
      },
      cancel,
    },
    { highWaterMark: 0 }
  );
}
