import type { CacheContext } from "@/worker/cache";
import type { TreeEntry } from "./types";
import { MAX_PREVIEW_BYTES, readBlob, readObjectRaw, parseTree } from "./objects";
import { resolveRef } from "./refs";
import { readCommitInfo } from "./commits";
import { parseCommitText, parseTagTarget } from "@/worker/git/core";

export async function readTree(
  env: Env,
  repoId: string,
  oid: string,
  cacheCtx?: CacheContext
): Promise<TreeEntry[]> {
  const obj = await readObjectRaw(env, repoId, oid, cacheCtx, 0);
  if (!obj || obj.type !== "tree") {
    throw new Error("Not a tree");
  }
  return parseTree(obj.payload);
}

/** Follow one Git path without reading the leaf's contents or unrelated subtrees. */
export async function findTreeEntry(
  env: Env,
  repoId: string,
  treeOid: string,
  parts: string[],
  cacheCtx?: CacheContext
): Promise<TreeEntry | undefined> {
  let current = treeOid;
  for (let index = 0; index < parts.length; index++) {
    const entries = await readTree(env, repoId, current, cacheCtx);
    const entry = entries.find((item) => item.name === parts[index]);
    if (!entry || index === parts.length - 1) return entry;
    if (!isTreeMode(entry.mode)) return undefined;
    current = entry.oid;
  }
  return undefined;
}

type PathTarget = {
  type: "tree" | "blob";
  oid: string;
  base: string;
  size?: number;
};

export async function resolvePath(
  env: Env,
  repoId: string,
  ref: string,
  path?: string,
  cacheCtx?: CacheContext
): Promise<PathTarget> {
  const startOid = await resolveRef(env, repoId, ref, cacheCtx);
  if (!startOid) throw new Error("Ref not found");

  // A direct blob OID is a supported ref. Apply the same preview limit here
  // as for a blob located by walking a commit's tree.
  const startObj = await readObjectRaw(env, repoId, startOid, cacheCtx, MAX_PREVIEW_BYTES);
  if (!startObj) throw new Error("Object not found");

  let currentTreeOid: string;
  if (startObj.type === "commit") {
    currentTreeOid = parseCommitText(new TextDecoder().decode(startObj.payload)).tree;
  } else if (startObj.type === "tree") {
    currentTreeOid = startOid;
  } else if (startObj.type === "tag") {
    const t = parseTagTarget(startObj.payload);
    if (!t || !t.targetOid) throw new Error("Unsupported object type");
    const target = t.targetOid;
    const { tree } = await readCommitInfo(env, repoId, target, cacheCtx);
    currentTreeOid = tree;
  } else if (startObj.type === "blob") {
    if (path && path !== "") throw new Error("Path not a directory");
    return {
      type: "blob",
      oid: startOid,
      base: "",
      size: "tooLarge" in startObj ? startObj.size : startObj.payload.byteLength,
    };
  } else {
    throw new Error("Unsupported object type");
  }

  const parts = (path || "").split("/").filter(Boolean);
  if (!parts.length) return { type: "tree", oid: currentTreeOid, base: "" };
  const entry = await findTreeEntry(env, repoId, currentTreeOid, parts, cacheCtx);
  if (!entry) throw new Error("Path not found");
  return { type: isTreeMode(entry.mode) ? "tree" : "blob", oid: entry.oid, base: parts.join("/") };
}

export async function readPath(
  env: Env,
  repoId: string,
  ref: string,
  path?: string,
  cacheCtx?: CacheContext
): Promise<ReadPathResult> {
  const { type, oid, base, size } = await resolvePath(env, repoId, ref, path, cacheCtx);
  if (type === "tree") {
    return { type, base, entries: await readTree(env, repoId, oid, cacheCtx) };
  }
  if (size !== undefined && size > MAX_PREVIEW_BYTES) {
    return { type, oid, base, content: new Uint8Array(0), size, tooLarge: true };
  }
  const blob = await readBlob(env, repoId, oid, cacheCtx);
  if (blob.tooLarge) {
    return { type, oid, base, content: new Uint8Array(0), size: blob.size, tooLarge: true };
  }
  if (blob.type !== "blob" || !blob.content) throw new Error("Not a blob");
  return { type, oid, base, content: blob.content };
}

export type ReadPathResult =
  | { type: "tree"; entries: TreeEntry[]; base: string }
  | {
      type: "blob";
      oid: string;
      content: Uint8Array;
      base: string;
      size?: number;
      tooLarge?: boolean;
    };

export function isTreeMode(mode: string): boolean {
  return mode.startsWith("40000");
}

export function isSymlinkMode(mode: string): boolean {
  return mode === "120000";
}

export function joinTreePath(basePath: string, name: string): string {
  return basePath ? `${basePath}/${name}` : name;
}
