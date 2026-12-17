import { MAX_PKT_LINE_BYTES, pktLine } from "@/worker/git/core/pktline";

export const SIDEBAND_PAYLOAD_MAX_BYTES = MAX_PKT_LINE_BYTES - 5;

type SidebandEnqueueController = {
  enqueue(chunk: Uint8Array): void;
};

/**
 * A pack read can span many sideband packets. Frame each slice only when the
 * client asks for it, without allocating another copy of the whole window.
 */
export function* createSidebandPacketChunks(
  band: 1 | 2 | 3,
  payload: Uint8Array,
  maxChunk: number = SIDEBAND_PAYLOAD_MAX_BYTES
): Generator<Uint8Array, void> {
  // Empty payloads still carry the band byte.
  let offset = 0;
  do {
    const slice = payload.subarray(offset, offset + maxChunk);
    const banded = new Uint8Array(1 + slice.byteLength);
    banded[0] = band;
    banded.set(slice, 1);
    yield pktLine(banded);
    offset += maxChunk;
  } while (offset < payload.byteLength);
}

export function enqueueSidebandPayload(
  controller: SidebandEnqueueController,
  band: 1 | 2 | 3,
  payload: Uint8Array,
  maxChunk?: number
): void {
  for (const chunk of createSidebandPacketChunks(band, payload, maxChunk)) {
    controller.enqueue(chunk);
  }
}
