export type RefKind = "branch" | "tag" | "other";

export type RefLike = {
  name: string;
};

export type RefOption = {
  name: string;
  displayName: string;
};

export function shortRefName(refName: string): string {
  return refName.replace(/^refs\/(heads|tags)\//, "");
}

export function classifyRef(refName: string): RefKind {
  if (refName.startsWith("refs/heads/")) return "branch";
  if (refName.startsWith("refs/tags/")) return "tag";
  return "other";
}

export function formatRefOption(ref: RefLike): RefOption {
  // Branches and tags can have the same short name. Keep the namespace in
  // links and the entire short name for filtering, even when CSS clips it.
  return {
    name: encodeURIComponent(ref.name),
    displayName: shortRefName(ref.name),
  };
}

export function countRefsByKind(refs: readonly RefLike[]): {
  branchCount: number;
  tagCount: number;
  otherCount: number;
} {
  let branchCount = 0;
  let tagCount = 0;
  let otherCount = 0;

  for (const ref of refs) {
    const kind = classifyRef(ref.name);
    if (kind === "branch") branchCount++;
    else if (kind === "tag") tagCount++;
    else otherCount++;
  }

  return { branchCount, tagCount, otherCount };
}
