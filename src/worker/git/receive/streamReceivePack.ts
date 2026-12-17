import type { CacheContext } from "@/worker/cache";
import type { Logger } from "@/worker/common/logger";

import { bytesEqual, clientAbortedResponse, createLogger, getRepoStub } from "@/worker/common";
import { FLUSH, flushPkt } from "@/worker/git/core/pktline";
import { countSubrequest, getLimiter } from "@/worker/git/operations/limits";
import { isValidRefName, validateReceiveCommands } from "@/worker/git/operations/validation";
import { ensureMemo, logOnce } from "@/worker/git/object-store/support";
import {
  cleanupFailedReceive,
  executeReceivePipeline,
  type ExecuteReceivePipelineArgs,
  ReceivePipelineHttpError,
} from "./pipeline";
import { readPktSectionStream } from "./pktSectionStream";
import { getRemainingBodyLength } from "./r2Upload";
import { parseReceiveRequest, type ReceiveNegotiatedCapabilities } from "./request";
import { buildReceiveResultResponse, ReceiveSidebandWriter } from "./response";
import {
  buildReceiveReportStatus,
  buildReceiveUnpackFailureReport,
  isReceiveAbort,
  throwIfReceiveAborted,
} from "./support";

type RepoStateChangeHandler = (change: {
  changed: boolean;
  empty: boolean;
}) => Promise<void> | void;

function countReceiveSubrequest(cacheCtx: CacheContext, log: Logger, op: string, n = 1) {
  if (countSubrequest(cacheCtx, n)) return;
  logOnce(cacheCtx, `receive-soft-budget:${op}`, () => {
    log.warn("soft-budget-exhausted", { op });
  });
}

function logReceiveEnd(log: Logger, status: number, extra?: Record<string, unknown>) {
  log.info("receive:end", { status, ...extra });
}

function scheduleRepoStateChange(
  ctx: ExecutionContext,
  onRepoStateChanged: RepoStateChangeHandler | undefined,
  change: {
    changed: boolean;
    empty: boolean;
  }
): void {
  if (!onRepoStateChanged || !change.changed) return;
  ctx.waitUntil(Promise.resolve().then(() => onRepoStateChanged(change)));
}

function getErrorStatus(error: unknown): number {
  if (error instanceof ReceivePipelineHttpError) {
    return error.status;
  }

  const message = String(error);
  const lower = message.toLowerCase();
  if (lower.includes("unsupported pack version") || lower.includes("pack header")) {
    return 415;
  }
  if (
    lower.includes("malformed") ||
    lower.includes("missing") ||
    lower.includes("ended before") ||
    lower.includes("could not be resolved") ||
    lower.includes("delta")
  ) {
    return 400;
  }
  return 500;
}

function createSidebandReceiveResponse(
  args: ExecuteReceivePipelineArgs,
  capabilities: ReceiveNegotiatedCapabilities,
  disconnect: AbortController,
  onRepoStateChanged?: RepoStateChangeHandler
): Response {
  async function streamResult(controller: ReadableStreamDefaultController<Uint8Array>) {
    const writer = new ReceiveSidebandWriter(controller);
    const onProgress = capabilities.quiet
      ? undefined
      : (message: string) => {
          if (!args.signal.aborted) writer.progress(message);
        };

    try {
      const result = await executeReceivePipeline({ ...args, onProgress });

      scheduleRepoStateChange(args.ctx, onRepoStateChanged, {
        changed: result.changed,
        empty: result.empty,
      });
      if (!disconnect.signal.aborted) {
        writer.finish(
          capabilities.reportStatus ? result.reportStatusBody : undefined,
          result.rejection
        );
      }
      logReceiveEnd(args.log, 200, {
        changed: result.changed,
        empty: result.empty,
        packKey: result.packKey,
        packBytes: result.packBytes,
      });
    } catch (error) {
      if (isReceiveAbort(args.signal, error)) {
        logReceiveEnd(args.log, 499, { reason: "client-aborted" });
        return;
      }

      args.log.error("receive:error", { error: String(error) });
      const message = error instanceof ReceivePipelineHttpError ? error.message : String(error);
      writer.finish(
        capabilities.reportStatus
          ? buildReceiveUnpackFailureReport(args.commands, message)
          : undefined,
        message
      );
      logReceiveEnd(args.log, 200, { reason: "sideband-unpack-error" });
    } finally {
      if (!disconnect.signal.aborted) controller.close();
    }
  }

  let completion: Promise<void>;
  const responseStream = new ReadableStream<Uint8Array>({
    start(controller) {
      completion = streamResult(controller);
      return completion;
    },
    cancel() {
      // Quiet clients may disconnect without ever receiving a progress packet.
      // Let cancellation settle only after the pipeline releases its resources.
      disconnect.abort();
      return completion;
    },
  });

  return new Response(responseStream, {
    status: 200,
    headers: {
      "Content-Type": "application/x-git-receive-pack-result",
      // Credentialed mutating path; never share in caches.
      "Cache-Control": "no-store",
    },
  });
}

export async function handleStreamingReceivePackPOST(
  env: Env,
  repoId: string,
  request: Request,
  ctx: ExecutionContext,
  options?: {
    cacheCtx?: CacheContext;
    onRepoStateChanged?: RepoStateChangeHandler | undefined;
  }
): Promise<Response> {
  const stub = getRepoStub(env, repoId);
  const log = createLogger(env.LOG_LEVEL, {
    service: "StreamingReceivePack",
    repoId,
  });
  log.info("receive:start", { mode: "streaming" });

  if (!request.body) {
    logReceiveEnd(log, 400, { reason: "missing-body" });
    return new Response("Missing receive-pack request body\n", { status: 400 });
  }
  if (request.signal.aborted) {
    logReceiveEnd(log, 499, { reason: "client-aborted" });
    return clientAbortedResponse();
  }

  // Git's HTTP transport probes authentication with a single flush packet
  // before sending a large, chunked POST. The route has already authenticated
  // the client. There is no ref transaction or receive lease for this probe.
  if (request.headers.get("Content-Length") === String(FLUSH.length)) {
    if (!bytesEqual(new Uint8Array(await request.arrayBuffer()), flushPkt())) {
      logReceiveEnd(log, 400, { reason: "invalid-probe" });
      return new Response("Malformed receive-pack probe\n", { status: 400 });
    }
    logReceiveEnd(log, 200, { reason: "auth-probe" });
    return new Response(null, {
      headers: {
        "Content-Type": "application/x-git-receive-pack-result",
        "Cache-Control": "no-store",
      },
    });
  }

  const cacheCtx: CacheContext = options?.cacheCtx ?? { req: request, ctx };
  ensureMemo(cacheCtx, repoId);
  // Share the request's advisory budget. The cost of indexing varies with
  // delta locality, so a fixture's operation count cannot gate publication.
  const limiter = getLimiter(cacheCtx);

  countReceiveSubrequest(cacheCtx, log, "do:begin-receive");
  const begin = await limiter.run("do:begin-receive", async () => await stub.beginReceive());
  if (!begin.ok) {
    log.warn("receive:block-busy", { retryAfter: begin.retryAfter, mode: "streaming" });
    logReceiveEnd(log, 503, { reason: "receive-lease-active" });
    return new Response("Repository is busy receiving; please retry shortly.\n", {
      status: 503,
      headers: {
        "Retry-After": String(begin.retryAfter),
        "Content-Type": "text/plain; charset=utf-8",
      },
    });
  }

  const lease = {
    env,
    repoId,
    ctx,
    stub,
    log,
    leaseToken: begin.lease.token,
    limiter,
    countSubrequest: (op: string, n = 1) => countReceiveSubrequest(cacheCtx, log, op, n),
  };
  let pipelineStarted = false;
  let packStream: ReadableStream<Uint8Array> | undefined;
  const disconnect = new AbortController();
  const signal = AbortSignal.any([request.signal, disconnect.signal]);
  try {
    const section = await readPktSectionStream(request.body, signal);
    packStream = section.packStream;
    throwIfReceiveAborted(signal, log, "read-command-section");

    const parsed = parseReceiveRequest(section.lines);
    if (!parsed) {
      log.warn("receive:malformed-commands", { count: section.lines.length });
      logReceiveEnd(log, 400, { reason: "malformed-commands" });
      return new Response("Malformed receive-pack commands\n", { status: 400 });
    }
    const { commands, capabilities } = parsed;
    const mode = capabilities.sideBand64k ? "side-band-64k" : "plain";

    const invalidCommand = commands.find((command) => !isValidRefName(command.ref));
    if (invalidCommand) {
      log.warn("receive:invalid-ref", { ref: invalidCommand.ref });
      const response = buildReceiveResultResponse({
        mode,
        rejection: "invalid-ref",
        reportStatusBody: capabilities.reportStatus
          ? buildReceiveUnpackFailureReport(commands, "invalid-ref", "invalid")
          : undefined,
        changed: false,
        empty: false,
      });
      logReceiveEnd(log, response.status, { reason: "invalid-ref", changed: false, empty: false });
      return response;
    }

    const statuses = validateReceiveCommands(begin.refs, commands);
    const rejected = statuses.find((status) => !status.ok);
    if (rejected) {
      log.warn("receive:ref-conflict", {
        conflictCount: statuses.filter((status) => !status.ok).length,
        stage: "preflight",
      });
      const response = buildReceiveResultResponse({
        mode,
        rejection: rejected.msg || "rejected",
        reportStatusBody: capabilities.reportStatus
          ? buildReceiveReportStatus({ unpackOk: true, commands, statuses })
          : undefined,
        changed: false,
        empty: false,
      });
      logReceiveEnd(log, response.status, { reason: "preflight-ref-conflict", changed: false });
      return response;
    }

    const pipeline = {
      ...lease,
      signal,
      cacheCtx,
      activeCatalog: begin.activeCatalog,
      commands,
      packStream,
      expectedLength: getRemainingBodyLength(request, section.bytesConsumed),
    };
    // The pipeline owns the lease for both response modes from this point,
    // including when the sideband response is still being streamed.
    pipelineStarted = true;
    if (mode === "side-band-64k") {
      return createSidebandReceiveResponse(
        pipeline,
        capabilities,
        disconnect,
        options?.onRepoStateChanged
      );
    }

    const result = await executeReceivePipeline(pipeline);
    scheduleRepoStateChange(ctx, options?.onRepoStateChanged, {
      changed: result.changed,
      empty: result.empty,
    });

    const response = buildReceiveResultResponse({
      mode,
      rejection: result.rejection,
      reportStatusBody: capabilities.reportStatus ? result.reportStatusBody : undefined,
      changed: result.changed,
      empty: result.empty,
    });
    logReceiveEnd(log, response.status, {
      changed: result.changed,
      empty: result.empty,
      packKey: result.packKey,
      packBytes: result.packBytes,
    });
    return response;
  } catch (error) {
    if (isReceiveAbort(signal, error)) {
      log.info("receive:aborted", { error: String(error) });
      logReceiveEnd(log, 499, { reason: "client-aborted" });
      return clientAbortedResponse();
    }

    log.error("receive:error", { error: String(error) });

    if (error instanceof ReceivePipelineHttpError) {
      const response = new Response(`${error.message}\n`, {
        status: error.status,
        headers: { "Content-Type": "text/plain; charset=utf-8" },
      });
      logReceiveEnd(log, response.status, { reason: error.reason });
      return response;
    }

    const response = new Response(`${String(error)}\n`, {
      status: getErrorStatus(error),
      headers: { "Content-Type": "text/plain; charset=utf-8" },
    });
    logReceiveEnd(log, response.status, { reason: "error" });
    return response;
  } finally {
    if (!pipelineStarted) {
      await cleanupFailedReceive(lease, { reason: "preflight-rejected" });
      await packStream?.cancel().catch((error) => {
        log.warn("receive:cancel-pack-failed", { error: String(error) });
      });
    }
  }
}
