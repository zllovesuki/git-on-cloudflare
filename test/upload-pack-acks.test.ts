import { expect, test } from "vitest";
import { decodePktLines } from "@/worker/git/core/pktline";
import { buildAckOnlyResponse } from "@/worker/git/operations/fetch/protocol";

async function negotiate(common: string[]) {
  const response = buildAckOnlyResponse(common);
  const packets = decodePktLines(new Uint8Array(await response.arrayBuffer()));
  return packets.map((packet) => (packet.type === "line" ? packet.text : packet.type));
}

test("no common objects ends the round with NAK and a flush", async () => {
  expect(await negotiate([])).toEqual(["acknowledgments\n", "NAK\n", "flush"]);
});

test("v2 ACK-only rounds do not promise a packfile or emit v1 suffixes", async () => {
  const first = "a".repeat(40);
  const second = "b".repeat(40);
  expect(await negotiate([first, second])).toEqual([
    "acknowledgments\n",
    `ACK ${first}\n`,
    `ACK ${second}\n`,
    "flush",
  ]);
});
