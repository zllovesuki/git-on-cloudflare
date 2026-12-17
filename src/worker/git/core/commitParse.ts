/**
 * Author/committer signature extracted from a Git commit object.
 *
 * Format reference
 * - `Name <email> <unix-seconds> <tz>`
 *   Example: `John Doe <john@example.com> 1694025600 +0000`
 */
export interface Signature {
  name: string;
  email: string;
  when: number;
  tz: string;
}

export interface CommitParsed {
  tree: string;
  parents: string[];
  author?: Signature;
  committer?: Signature;
  message: string;
}

/**
 * Parse a Git signature line (author or committer).
 *
 * @param sig - A single line like `Name <email> 1694025600 +0000`
 * @returns A normalized `Signature` or `undefined` if the format does not match
 */
export function parseSignature(sig: string): Signature | undefined {
  // Format: Name <email> 1694025600 +0000
  const m = sig.match(/^(.*) <([^>]+)>\s+(\d+)\s+([+-]\d{4})$/);
  if (!m) return undefined;
  const name = m[1];
  const email = m[2];
  const when = parseInt(m[3], 10);
  const tz = m[4];
  return { name, email, when, tz };
}

/** Parse only the graph links. Indexing doesn't need signatures or messages. */
export function parseCommitLinks(headers: string): Pick<CommitParsed, "tree" | "parents"> {
  const tree = headers.match(/^tree ([0-9a-fA-F]{40})$/m)?.[1].toLowerCase() ?? "";
  const parents = Array.from(headers.matchAll(/^parent ([0-9a-fA-F]{40})$/gm), (match) =>
    match[1].toLowerCase()
  );
  return { tree, parents };
}

/**
 * Parse a commit payload string (without the Git object header).
 *
 * Expected input
 * - The raw text after inflating a `commit` Git object and removing the
 *   `<type> <len>\0` header. Contains RFC-2822-ish lines and a blank line before
 *   the message body.
 *
 * Extracted fields
 * - `tree`: the root tree OID the commit points to
 * - `parents`: zero or more parent OIDs (first entry is the first-parent)
 * - `author`, `committer`: parsed signatures if present
 * - `message`: text after the first blank line (may be empty)
 */
export function parseCommitText(text: string): CommitParsed {
  // A message may quote another commit verbatim. Its parents must never
  // become edges when an already published commit is read back from a pack.
  const separator = /\r?\n\r?\n/.exec(text);
  const headers = separator ? text.slice(0, separator.index) : text;
  const { tree, parents } = parseCommitLinks(headers);
  const authorLine = headers.match(/^author (.+)$/m)?.[1];
  const committerLine = headers.match(/^committer (.+)$/m)?.[1];
  const author = authorLine ? parseSignature(authorLine) : undefined;
  const committer = committerLine ? parseSignature(committerLine) : undefined;
  const message = separator ? text.slice(separator.index + separator[0].length) : "";
  return { tree, parents, author, committer, message };
}
