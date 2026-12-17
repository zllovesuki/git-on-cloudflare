import type { CacheContext } from "@/worker/cache";

import { pktLine, flushPkt, concatChunks, decodePktLines } from "./pktline";
import { asBodyInit } from "@/worker/common/webtypes";
import { responseCacheControl } from "@/worker/cache/policy";
import { getHeadAndRefs } from "../operations/read/refs";
import type { Ref } from "../operations/types";

export function refsUnavailableResponse(): Response {
  return new Response("Repository refs unavailable. Please retry.\n", {
    status: 503,
    headers: { "Retry-After": "5", "Cache-Control": "no-store" },
  });
}

/**
 * Generates a Git capability advertisement response.
 * Lists all refs and capabilities for the requested service.
 * @param env - Worker environment
 * @param service - Git service (git-upload-pack or git-receive-pack)
 * @param repoId - Repository identifier
 * @param cacheCtx - Optional request CacheContext used to share the per-request
 *                   subrequest limiter for the underlying DO RPC.
 * @returns HTTP response with capability advertisement
 */
export async function capabilityAdvertisement(
  env: Env,
  service: "git-upload-pack" | "git-receive-pack",
  repoId?: string,
  cacheCtx?: CacheContext
) {
  if (service === "git-upload-pack") {
    const chunks: Uint8Array[] = [];
    chunks.push(pktLine("version 2\n"));
    chunks.push(pktLine(`agent=git-on-cloudflare/0.1\n`));
    chunks.push(pktLine("ls-refs\n"));
    // Advertise fetch and supported features
    chunks.push(pktLine("fetch\n"));
    // We stream pack data over sideband; advertise side-band-64k for client awareness
    chunks.push(pktLine("side-band-64k\n"));
    chunks.push(pktLine("ofs-delta\n"));
    chunks.push(pktLine(`object-format=sha1\n`));
    chunks.push(flushPkt());
    return new Response(asBodyInit(concatChunks(chunks)), {
      status: 200,
      headers: {
        "Content-Type": "application/x-git-upload-pack-advertisement",
        "Cache-Control": responseCacheControl(cacheCtx),
      },
    });
  }

  // git-receive-pack uses v0-style advertisement of refs with capabilities on first line.
  // Query the repo DO for current refs so clients include the correct old OID,
  // enabling non-fast-forward (force) pushes when desired.
  let refs: Ref[] = [];
  if (repoId) {
    // An unavailable repository must not look like an empty initial push.
    const snapshot = await getHeadAndRefs(env, repoId, cacheCtx).catch(() => null);
    if (!snapshot) return refsUnavailableResponse();
    refs = snapshot.refs;
  }
  const caps = [
    "report-status",
    "delete-refs",
    "side-band-64k",
    "quiet",
    "atomic",
    "ofs-delta",
    `agent=git-on-cloudflare/0.1`,
  ].join(" ");

  const lines: Uint8Array[] = [];
  // Smart HTTP service prelude then flush
  lines.push(pktLine(`# service=git-receive-pack\n`));
  lines.push(flushPkt());
  // Only advertise real refs (no HEAD entry). Put caps on the first ref line.
  if (refs.length > 0) {
    for (let i = 0; i < refs.length; i++) {
      const r = refs[i];
      if (i === 0) lines.push(pktLine(`${r.oid} ${r.name}\0${caps}\n`));
      else lines.push(pktLine(`${r.oid} ${r.name}\n`));
    }
  } else {
    // Empty repo: advertise capabilities using the pseudo-ref 'capabilities^{}'
    lines.push(pktLine(`0000000000000000000000000000000000000000 capabilities^{}\0${caps}\n`));
  }
  lines.push(flushPkt());
  return new Response(asBodyInit(concatChunks(lines)), {
    status: 200,
    headers: {
      "Content-Type": "application/x-git-receive-pack-advertisement",
      // Receive-pack is credentialed and only reached after PAT auth; never
      // allow shared caches to retain capability advertisements regardless
      // of repo visibility.
      "Cache-Control": responseCacheControl(cacheCtx, { mutating: true }),
    },
  });
}

/**
 * Parses a Git protocol v2 command from the request body.
 * Extracts the command from pkt-line formatted data.
 * @param body - Raw request body
 * @returns Object containing the parsed command, if present
 */
export function parseV2Command(body: Uint8Array): { command: string; args: string[] } {
  const items = decodePktLines(body);
  const first = items[0];
  if (
    first?.type !== "line" ||
    !first.text.startsWith("command=") ||
    items.at(-1)?.type !== "flush"
  ) {
    return { command: "", args: [] };
  }
  const command = first.text.slice("command=".length).trimEnd();
  const args: string[] = [];
  let inArguments = false;
  for (let index = 1; index < items.length - 1; index++) {
    const item = items[index];
    if (item.type === "delim" && !inArguments) {
      inArguments = true;
    } else if (item.type !== "line") {
      return { command: "", args: [] };
    } else if (inArguments) {
      args.push(item.text.replace(/\r?\n$/, ""));
    }
  }
  return { command, args };
}
