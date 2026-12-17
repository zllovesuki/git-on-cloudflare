import { expect, test } from "vitest";
import { parseV2Command } from "@/worker/git/core/protocol";
import { concatChunks, delimPkt, flushPkt, pktLine } from "@/worker/git/core/pktline";
import { parseFetchArgs } from "@/worker/git/operations/args";

const first = "0123456789abcdef0123456789abcdef01234567";
const second = "89abcdef0123456789abcdef0123456789abcdef";

test("rejects incomplete commands and malformed length fields without using a partial want list", () => {
  const valid = concatChunks([
    pktLine("command=fetch\n"),
    delimPkt(),
    pktLine(`want ${first}\n`),
    pktLine("done\n"),
  ]);
  for (const tail of ["", "000", "004x0000", "00000000"]) {
    const body = concatChunks([valid, new TextEncoder().encode(tail)]);
    expect(parseV2Command(body).command).toBe("");
  }
  expect(pktLine(new Uint8Array(65_516))).toHaveLength(65_520);
  expect(() => pktLine(new Uint8Array(65_517))).toThrow(RangeError);
});

test("fetch parses only the argument section once, including no-progress", () => {
  const body = concatChunks([
    pktLine("command=fetch\n"),
    pktLine(`want ${second}\n`),
    delimPkt(),
    pktLine(`want ${first}\n`),
    pktLine(`have ${second}\n`),
    pktLine("no-progress\n"),
    pktLine("ofs-delta\n"),
    pktLine("done\n"),
    flushPkt(),
  ]);
  const { args } = parseV2Command(body);
  expect(parseFetchArgs(args)).toEqual({
    wants: [first],
    haves: [second],
    done: true,
    noProgress: true,
    ofsDelta: true,
  });
});

test("deduplicates wants and haves without changing first-seen order", () => {
  const args = [
    `want ${first}`,
    `want ${second}`,
    `want ${first}`,
    `have ${second}`,
    `have ${first}`,
    `have ${second.toUpperCase()}`,
  ];
  expect(parseFetchArgs(args)).toEqual({
    wants: [first, second],
    haves: [second, first],
    done: false,
    noProgress: false,
    ofsDelta: false,
  });
});

test("declines shallow and filtered fetches before using common ancestry", () => {
  for (const capability of [
    `shallow ${first}`,
    "deepen 5",
    "deepen-relative",
    "filter blob:none",
  ]) {
    expect(parseFetchArgs([`want ${second}`, capability, "done"])).toBeNull();
  }
});

test("malformed OIDs cannot turn into an empty or truncated request", () => {
  expect(parseFetchArgs(["want abc"])).toBeNull();
  expect(parseFetchArgs([`have ${first}x`])).toBeNull();
});
