import type { Logger } from "@/worker/common/logger";
import type { ReceiveCommand, ReceiveStatus } from "@/worker/git/operations/validation";

import { concatChunks, flushPkt, pktLine } from "@/worker/git/core/pktline";
import { isResolveAbortedError } from "@/worker/git/pack/indexer";

export function throwIfReceiveAborted(signal: AbortSignal, log: Logger, stage: string): void {
  if (!signal.aborted) return;
  log.debug("receive:aborted", { stage });
  const error = new Error(`receive: aborted during ${stage}`);
  error.name = "AbortError";
  throw error;
}

export function isReceiveAbort(signal: AbortSignal, error: unknown): boolean {
  if (signal.aborted) return true;
  if (isResolveAbortedError(error)) return true;
  return error instanceof Error && error.name === "AbortError";
}

export function buildReceiveReportStatus(args: {
  unpackOk: boolean;
  unpackMessage?: string;
  commands: ReceiveCommand[];
  statuses: ReceiveStatus[];
}): Uint8Array {
  const chunks: Uint8Array[] = [];
  chunks.push(
    pktLine(args.unpackOk ? "unpack ok\n" : `unpack error ${args.unpackMessage || "failed"}\n`)
  );
  // Ref updates commit as one batch. A command passing its own checks does
  // not mean it was applied if a sibling caused the batch to be rejected.
  const committed =
    args.unpackOk &&
    args.commands.length === args.statuses.length &&
    args.statuses.every((status) => status.ok);
  for (let index = 0; index < args.commands.length; index++) {
    const command = args.commands[index];
    const status = args.statuses[index];
    if (committed) {
      chunks.push(pktLine(`ok ${command.ref}\n`));
      continue;
    }
    const message = status?.ok ? "atomic push failure" : status?.msg || "rejected";
    chunks.push(pktLine(`ng ${command.ref} ${message}\n`));
  }
  chunks.push(flushPkt());
  return concatChunks(chunks);
}

export function buildReceiveUnpackFailureReport(
  commands: ReceiveCommand[],
  unpackMessage: string,
  statusMessage: string = "unpack-failed"
): Uint8Array {
  const statuses: ReceiveStatus[] = commands.map((command) => ({
    ref: command.ref,
    ok: false,
    msg: statusMessage,
  }));
  return buildReceiveReportStatus({
    unpackOk: false,
    unpackMessage,
    commands,
    statuses,
  });
}
