import { expect, test } from "vitest";
import { deflate } from "@/worker/common/compression";
import { parseCommitText } from "@/worker/git/core/commitParse";
import {
  inflateAndParseHeader,
  parseCommitRefs,
  parseTagTarget,
} from "@/worker/git/core/object-parse";
import { encodeGitObject, type GitObjectType } from "@/worker/git/core/objects";
import { parseTreeClosureRefs } from "@/worker/git/pack/refIndex";
import { treePayload } from "./util/pack-ref-index";

const encoder = new TextEncoder();
const tree = "a".repeat(40);
const first = "b".repeat(40);
const second = "c".repeat(40);

// Use the bytes the parser actually receives, including the blank line
// separating headers and message. Exercise compression for each object kind.
async function roundTrip(type: GitObjectType, payload: Uint8Array) {
  const { zdata } = await encodeGitObject(type, payload);
  const parsed = await inflateAndParseHeader(zdata);
  expect(parsed).toEqual({ type, payload });
  if (!parsed) throw new Error(`Missing decoded ${type}`);
  return parsed.payload;
}

test("commit messages can quote other headers without changing ancestry or authorship", async () => {
  const message = `Quoted commit:\ntree ${first}\nparent ${tree}\nauthor Example <a@b.com> 0 +0000\n`;
  const text = `tree ${tree}\nparent ${first}\nparent ${second}\n\n${message}`;
  const payload = await roundTrip("commit", encoder.encode(text));
  expect(parseCommitRefs(payload)).toEqual({ tree, parents: [first, second] });
  expect(parseCommitText(text)).toEqual({
    tree,
    parents: [first, second],
    message,
    author: undefined,
    committer: undefined,
  });
});

test("tree edges keep files and directories in order and exclude submodules", async () => {
  const payload = treePayload([
    { mode: "40000", name: "dir", oid: first },
    { mode: "100644", name: "file.txt", oid: second },
    { mode: "160000", name: "submodule", oid: tree },
  ]);
  expect(parseTreeClosureRefs(await roundTrip("tree", payload))).toEqual([first, second]);
});

test("only complete header fields contribute graph links", () => {
  const text = `tree ${tree}\r\n\r\nparent ${first}\r\n`;
  expect(parseCommitRefs(encoder.encode(text))).toEqual({ tree, parents: [] });
  expect(parseCommitText(text).parents).toEqual([]);
  expect(parseTagTarget(encoder.encode(`object ${first}\ntype commitXYZ\n`))).toBeNull();
  expect(parseTagTarget(encoder.encode(`object ${first}a\ntype commit\n`))).toBeNull();
});

test("an annotated tag retains the target type and OID", async () => {
  const payload = encoder.encode(
    `object ${first}\ntype commit\ntag v1\ntagger A <a@b.com> 0 +0000\n\nmessage\n`
  );
  expect(parseTagTarget(await roundTrip("tag", payload))).toEqual({
    targetOid: first,
    targetType: "commit",
  });
});

test("blob payloads preserve binary data", async () => {
  await roundTrip("blob", Uint8Array.of(0, 255, 10, 0, 128));
});

test("rejects compressed data without a Git header", async () => {
  const z = await deflate(encoder.encode("garbage-without-header"));
  expect(await inflateAndParseHeader(z)).toBeNull();
});

test("quoted headers cannot supply a missing tag target", () => {
  const payload = encoder.encode(`type commit\ntag v1\n\nobject ${first}\n`);
  expect(parseTagTarget(payload)).toBeNull();
});
