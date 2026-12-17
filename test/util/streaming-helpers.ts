import { expect } from "vitest";
import {
  concatChunks,
  createGitObject,
  flushPkt,
  pktLine,
  decodePktLines,
} from "@/worker/git/core";
import type { ReceiveCommand } from "@/worker/git/operations/validation";
import { decodePktTextLines } from "./fetch-protocol";
import {
  buildAppendOnlyDelta,
  buildPack,
  buildTreePayload,
  makeCommit,
  makeTree,
  postReceivePack,
} from "./test-helpers";

export function buildReceiveBody(
  commands: ReceiveCommand[],
  pack?: Uint8Array,
  capabilities = "report-status ofs-delta agent=test"
): Uint8Array {
  const lines = commands.map(({ oldOid, newOid, ref }, index) => {
    const suffix = index === 0 ? `\0 ${capabilities}` : "";
    return pktLine(`${oldOid} ${newOid} ${ref}${suffix}\n`);
  });
  lines.push(flushPkt());
  if (pack) lines.push(pack);
  return concatChunks(lines);
}

export function decodeReportStatus(responseBody: Uint8Array): string[] {
  const lines = decodePktTextLines(responseBody);
  // Verify the complete status section including LF endings and the final flush.
  const packets = lines.map((line) => pktLine(`${line}\n`));
  expect(responseBody).toEqual(concatChunks([...packets, flushPkt()]));
  return lines;
}

export async function expectReportStatus(response: Response, expected: string[]): Promise<void> {
  expect(response.status).toBe(200);
  expect(response.headers.get("Content-Type")).toBe("application/x-git-receive-pack-result");
  expect(decodeReportStatus(new Uint8Array(await response.arrayBuffer()))).toEqual(expected);
}

export function decodeReceiveSideband(responseBody: Uint8Array): {
  progress: string[];
  fatal: string[];
  reportStatus: string[];
} {
  const progress: string[] = [];
  const fatal: string[] = [];
  const reportStatusChunks: Uint8Array[] = [];

  const packets = decodePktLines(responseBody);
  expect(packets.pop()).toEqual({ type: "flush" });
  for (const item of packets) {
    if (item.type !== "line") throw new Error(`Unexpected receive packet ${item.type}`);
    const raw = item.raw;
    const band = raw[0];
    const payload = raw.subarray(1);

    if (band === 1) {
      reportStatusChunks.push(payload);
      continue;
    }
    if (band === 2) {
      progress.push(new TextDecoder().decode(payload));
      continue;
    }
    if (band === 3) fatal.push(new TextDecoder().decode(payload));
    else throw new Error(`Unexpected receive sideband ${band}`);
  }

  const reportStatus =
    reportStatusChunks.length > 0 ? decodeReportStatus(concatChunks(reportStatusChunks)) : [];

  return { progress, fatal, reportStatus };
}

export async function buildStreamingReceiveBody(args: {
  parentOid: string;
  nextText: string;
  commitMessage: string;
  capabilities?: string;
  ref?: string;
  oldOid?: string;
  /** For thin packs, nextText is appended to the supplied base payload. */
  deltaBase?: { oid: string; payload: Uint8Array };
}): Promise<{
  body: Uint8Array;
  blob: { oid: string };
  tree: { oid: string };
  commit: { oid: string };
}> {
  const next = new TextEncoder().encode(args.nextText);
  const base = args.deltaBase;
  const blobPayload = base ? concatChunks([base.payload, next]) : next;
  const blob = await createGitObject("blob", blobPayload);
  const tree = await makeTree(
    buildTreePayload([{ mode: "100644", name: "README.md", oid: blob.oid }])
  );
  const commit = await makeCommit(tree.oid, `${args.commitMessage}\n`, [args.parentOid]);
  const pack = await buildPack([
    base
      ? { type: "ref-delta", baseOid: base.oid, delta: buildAppendOnlyDelta(base.payload, next) }
      : { type: "blob", payload: blobPayload },
    { type: "tree", payload: tree.payload },
    { type: "commit", payload: commit.payload },
  ]);
  const command = {
    oldOid: args.oldOid ?? args.parentOid,
    newOid: commit.oid,
    ref: args.ref ?? "refs/heads/main",
  };

  return {
    body: buildReceiveBody([command], pack, args.capabilities),
    blob,
    tree,
    commit,
  };
}

export async function pushStreamingUpdate(
  owner: string,
  repo: string,
  parentOid: string,
  nextText: string,
  options?: { authHeader?: string }
): Promise<{
  commitOid: string;
  blob: { oid: string };
  tree: { oid: string };
  commit: { oid: string };
}> {
  const built = await buildStreamingReceiveBody({
    parentOid,
    nextText,
    commitMessage: "streaming update",
  });

  const response = await postReceivePack(
    `https://example.com/${owner}/${repo}/git-receive-pack`,
    built.body,
    options
  );
  await expectReportStatus(response, ["unpack ok", "ok refs/heads/main"]);
  return { commitOid: built.commit.oid, blob: built.blob, tree: built.tree, commit: built.commit };
}

export async function promoteToStreaming(_owner: string, _repo: string) {
  // Streaming is the only mode after the closure release — nothing to do.
}
