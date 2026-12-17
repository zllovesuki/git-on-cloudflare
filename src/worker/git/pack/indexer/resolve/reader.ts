import { readPackRange } from "@/worker/git/pack/packMeta";

import { InflateCursor } from "../inflateCursor";
import type { PackEntryTable, ResolveOptions } from "../types";
import { throwIfAborted } from "./errors";

// A replay follows arbitrary base offsets. Align its reads so nearby entries
// can share a page even when the next lookup moves backwards.
const REPLAY_PAGE_BYTES = 64 * 1024;

/** Compressed OFS bases, kept only through the last descendant's pack offset. */
export type OfsReplay = {
  peakBytes: number;
  lastUse: Uint32Array;
  entries: Array<Uint8Array | undefined>;
};

export class SequentialReader {
  private buf: Uint8Array<ArrayBufferLike> = new Uint8Array(0);
  private bufAbsStart = 0;
  private env: Env;
  private packKey: string;
  private packSize: number;
  private chunkSize: number;
  private limiter: ResolveOptions["limiter"];
  private countSub: ResolveOptions["countSubrequest"];
  private log: ResolveOptions["log"];
  private signal?: AbortSignal;
  private replay?: {
    forward: SequentialReader;
    pages: Map<number, Uint8Array>;
    maxPages: number;
  };

  constructor(
    env: Env,
    packKey: string,
    packSize: number,
    chunkSize: number,
    limiter: ResolveOptions["limiter"],
    countSub: ResolveOptions["countSubrequest"],
    log: ResolveOptions["log"],
    signal?: AbortSignal,
    readonly ofsReplay?: OfsReplay
  ) {
    this.env = env;
    this.packKey = packKey;
    this.packSize = packSize;
    this.chunkSize = chunkSize;
    this.limiter = limiter;
    this.countSub = countSub;
    this.log = log;
    this.signal = signal;
  }

  /**
   * Divide the replay budget among aligned pages.
   * The forward reader keeps its full window for the main pass. Borrow it
   * when possible without changing its position or retaining an old window.
   */
  createReplayReader(budget = this.chunkSize): SequentialReader {
    const pageSize = Math.min(this.chunkSize, REPLAY_PAGE_BYTES);
    const reader = new SequentialReader(
      this.env,
      this.packKey,
      this.packSize,
      pageSize,
      this.limiter,
      this.countSub,
      this.log,
      this.signal
    );
    reader.replay = { forward: this, pages: new Map(), maxPages: Math.floor(budget / pageSize) };
    return reader;
  }

  throwIfAborted(stage: string): void {
    throwIfAborted(this.signal, this.log, stage);
  }

  // Only the forward pass captures entries. Rebuilding an evicted base must
  // never replace its saved bytes or displace the forward reader's window.
  getReplayEntry(index: number): Uint8Array | undefined {
    return this.replay?.forward.ofsReplay?.entries[index];
  }

  /**
   * Read a byte range from the pack. If the range falls within the current
   * buffered chunk, return a subarray. Otherwise preload a new chunk starting
   * at the requested offset so nearby follow-on reads stay coalesced.
   */
  async readRange(offset: number, length: number): Promise<Uint8Array> {
    this.throwIfAborted("reader:read-range");
    const bufEnd = this.bufAbsStart + this.buf.length;
    if (offset >= this.bufAbsStart && offset + length <= bufEnd) {
      const localStart = offset - this.bufAbsStart;
      return this.buf.subarray(localStart, localStart + length);
    }
    if (length > this.chunkSize) {
      const data = await readPackRange(this.env, this.packKey, offset, length, {
        limiter: this.limiter,
        countSubrequest: this.countSub,
        signal: this.signal,
      });
      if (!data) {
        this.throwIfAborted("reader:read-range");
        throw new Error("resolve: R2 read failure");
      }
      return data;
    }

    await this.preload(offset);
    const preloadEnd = this.bufAbsStart + this.buf.length;
    if (offset + length <= preloadEnd) {
      const localStart = offset - this.bufAbsStart;
      return this.buf.subarray(localStart, localStart + length);
    }

    const data = await readPackRange(this.env, this.packKey, offset, length, {
      limiter: this.limiter,
      countSubrequest: this.countSub,
      signal: this.signal,
    });
    if (!data) {
      this.throwIfAborted("reader:read-range");
      throw new Error("resolve: R2 read failure");
    }
    return data;
  }

  /**
   * Return the largest already-buffered window starting at `offset`, preloading
   * a new chunk when needed. Unlike `readRange()`, this intentionally does not
   * stitch together the full requested span, so pass-2 inflate can stream large
   * entries without double-buffering their compressed bytes.
   */
  async readWindow(offset: number, maxLength: number): Promise<Uint8Array> {
    this.throwIfAborted("reader:read-window");
    if (maxLength <= 0 || offset >= this.packSize) return new Uint8Array(0);

    const forward = this.replay?.forward;
    if (forward) {
      const start = offset - forward.bufAbsStart;
      if (start >= 0 && start < forward.buf.length) {
        return forward.buf.subarray(start, start + maxLength);
      }
    }

    const bufEnd = this.bufAbsStart + this.buf.length;
    if (!(offset >= this.bufAbsStart && offset < bufEnd)) {
      await this.preload(offset);
    }

    const windowEnd = this.bufAbsStart + this.buf.length;
    if (offset < this.bufAbsStart || offset >= windowEnd) {
      const data = await readPackRange(this.env, this.packKey, offset, Math.min(maxLength, 1), {
        limiter: this.limiter,
        countSubrequest: this.countSub,
        signal: this.signal,
      });
      if (!data) {
        this.throwIfAborted("reader:read-window");
        throw new Error("resolve: R2 read failure");
      }
      return data;
    }

    const localStart = offset - this.bufAbsStart;
    const localLength = Math.min(maxLength, windowEnd - offset);
    return this.buf.subarray(localStart, localStart + localLength);
  }

  /** Load the forward window or refresh the most recently used replay page. */
  async preload(offset: number): Promise<void> {
    this.throwIfAborted("reader:preload");
    if (this.replay) {
      const { pages, maxPages } = this.replay;
      offset -= offset % this.chunkSize;
      const hit = pages.get(offset);
      if (hit) {
        pages.delete(offset);
        pages.set(offset, hit);
        this.buf = hit;
        this.bufAbsStart = offset;
        return;
      }
      if (pages.size >= maxPages) {
        const oldest = pages.keys().next();
        if (!oldest.done) pages.delete(oldest.value);
      }
    }
    const bytesLeft = this.packSize - offset;
    if (bytesLeft <= 0) return;
    const readLen = Math.min(this.chunkSize, bytesLeft);
    const chunk = await readPackRange(this.env, this.packKey, offset, readLen, {
      limiter: this.limiter,
      countSubrequest: this.countSub,
      signal: this.signal,
    });
    if (!chunk) {
      this.throwIfAborted("reader:preload");
      throw new Error("resolve: R2 preload failure");
    }
    this.buf = chunk;
    this.bufAbsStart = offset;
    this.replay?.pages.set(offset, chunk);
  }
}

/** Inflate a pack entry's compressed payload using a buffered pack reader. */
export async function inflateFromReader(
  reader: SequentialReader,
  table: PackEntryTable,
  index: number
): Promise<Uint8Array> {
  reader.throwIfAborted("reader:inflate-entry");
  const payloadStart = table.offsets[index] + table.headerLens[index];
  const replay = reader.getReplayEntry(index);
  // Keep exactly the zlib bytes, including its wrapper. Retaining a borrowed
  // subarray would pin a complete read window for even the smallest base.
  const capture = reader.ofsReplay?.lastUse[index]
    ? new Uint8Array(table.spanEnds[index] - payloadStart)
    : undefined;
  const cursor = new InflateCursor();
  let nextOffset = payloadStart;
  let firstPush = true;

  while (!cursor.finished) {
    reader.throwIfAborted("reader:inflate-entry");
    const bytesLeft = table.spanEnds[index] - nextOffset;
    if (bytesLeft <= 0) {
      throw new Error(`resolve: incomplete inflate for entry at offset ${table.offsets[index]}`);
    }

    const minBytes = firstPush ? 2 : 1;
    let window = replay
      ? replay.subarray(nextOffset - payloadStart)
      : await reader.readWindow(nextOffset, bytesLeft);
    if (window.length < minBytes) {
      // A chunk size of 1 is valid in tests and can split the zlib wrapper at
      // arbitrary boundaries. Stitch just the minimum prefix needed for the
      // inflate cursor to make forward progress.
      window = await reader.readRange(nextOffset, Math.min(bytesLeft, minBytes));
    }
    if (window.length < minBytes) {
      throw new Error(
        `resolve: unexpected EOF while inflating entry at offset ${table.offsets[index]}`
      );
    }

    cursor.push(window);
    firstPush = false;

    const consumed = cursor.consumedInputBytes;
    if (consumed <= 0 && !cursor.finished) {
      throw new Error(`resolve: inflate stalled at offset ${nextOffset}`);
    }
    capture?.set(window.subarray(0, consumed), nextOffset - payloadStart);
    nextOffset += consumed;
  }

  if (nextOffset !== table.spanEnds[index]) {
    throw new Error(
      `resolve: inflate span mismatch at offset ${table.offsets[index]} (expected end ${table.spanEnds[index]}, got ${nextOffset})`
    );
  }
  if (capture && reader.ofsReplay) reader.ofsReplay.entries[index] = capture;
  return cursor.output;
}
