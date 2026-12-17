import { env } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import { bytesEqual, createLogger } from "@/worker/common";
import { concatChunks, flushPkt, pktLine } from "@/worker/git/core";
import type { Limiter } from "@/worker/git/operations/limits";
import { readPktSectionStream } from "@/worker/git/receive/pktSectionStream";
import { stagePackToR2 } from "@/worker/git/receive/r2Upload";
import { buildPack, uniqueRepoId } from "./util/test-helpers";

function uploadOptions(packStream: ReadableStream<Uint8Array>, expectedLength?: number) {
  const labels: string[] = [];
  const counted: string[] = [];
  const limiter: Limiter = {
    async run(label, fn) {
      labels.push(label);
      return await fn();
    },
  };
  const args = {
    env,
    log: createLogger("error", { service: "TestReceive" }),
    packStream,
    packKey: `test/receive/${uniqueRepoId()}.pack`,
    expectedLength,
    limiter,
    countSubrequest(op: string) {
      counted.push(op);
    },
  };
  return { args, labels, counted };
}

describe("receive pack staging", () => {
  it.each([0, 17])("uploads a full part and %i trailing bytes exactly once", async (tail) => {
    // This test exercises staging and its checksum, before object parsing.
    // Pad a PACK header to put the checksum exactly at or across a part boundary.
    const size = 8 * 1024 * 1024 + tail;
    const pack = new Uint8Array(size);
    pack.set((await buildPack([])).subarray(0, 12));
    pack.fill(0x5a, 12, size - 20);
    const digest = await crypto.subtle.digest("SHA-1", pack.subarray(0, size - 20));
    pack.set(new Uint8Array(digest), size - 20);

    const commands = concatChunks([pktLine("command\n"), flushPkt()]);
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(commands.subarray(0, 3));
        // The coalesced pack bytes exceed the command section limit.
        const first = 300 * 1024;
        controller.enqueue(concatChunks([commands.subarray(3), pack.subarray(0, first)]));
        const chunkSize = 32 * 1024;
        for (let offset = first; offset < size - 7; offset += chunkSize) {
          controller.enqueue(pack.subarray(offset, Math.min(offset + chunkSize, size - 7)));
        }
        controller.enqueue(pack.subarray(size - 7));
        controller.close();
      },
    });
    const section = await readPktSectionStream(body);
    expect(section.lines).toEqual(["command"]);
    expect(section.bytesConsumed).toBe(commands.byteLength);
    const { args, labels, counted } = uploadOptions(section.packStream);
    const staged = await stagePackToR2(args);
    try {
      expect(staged.packBytes).toBe(size);
      expect(labels.filter((label) => label === "r2:upload-pack-part")).toHaveLength(tail ? 2 : 1);
      const stored = await env.REPO_BUCKET.get(staged.packKey);
      if (!stored) throw new Error("expected staged pack");
      expect(bytesEqual(new Uint8Array(await stored.arrayBuffer()), pack)).toBe(true);
      expect(body.locked).toBe(false);
    } finally {
      await staged.cleanup();
    }
    expect(counted).toEqual(labels);
    expect(await env.REPO_BUCKET.head(staged.packKey)).toBeNull();
  });

  it.each(["fixed", "multipart"])("settles a failed %s upload before cleanup", async (mode) => {
    const pack = await buildPack([]);
    pack[pack.length - 1] ^= 1;
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        for (const byte of pack) controller.enqueue(Uint8Array.of(byte));
        controller.close();
      },
    });
    const { args, labels, counted } = uploadOptions(
      body,
      mode === "fixed" ? pack.length : undefined
    );
    await expect(stagePackToR2(args)).rejects.toThrow("trailer SHA-1");
    expect(labels).toEqual(
      mode === "fixed"
        ? ["r2:put-pack", "r2:delete-staged-pack"]
        : ["r2:create-pack-multipart", "r2:abort-pack-multipart", "r2:delete-staged-pack"]
    );
    expect(counted).toEqual(labels);
    expect(body.locked).toBe(false);
    expect(await env.REPO_BUCKET.head(args.packKey)).toBeNull();
  });

  it("cancels the producer when a fixed-length put fails before reading", async () => {
    let cancelled = false;
    const body = new ReadableStream<Uint8Array>({
      cancel() {
        cancelled = true;
      },
    });
    const { args } = uploadOptions(body, 32);
    args.limiter.run = async (label, fn) => {
      if (label === "r2:put-pack") throw new Error("put failed");
      return await fn();
    };
    await expect(stagePackToR2(args)).rejects.toThrow("put failed");
    expect(cancelled).toBe(true);
    expect(body.locked).toBe(false);
  });

  it("requires four hexadecimal bytes in each command length", async () => {
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode("004x0000"));
        controller.close();
      },
    });
    await expect(readPktSectionStream(body)).rejects.toThrow("Malformed pkt-line header");
    expect(body.locked).toBe(false);
  });
});
