import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { openAsBlob, statSync } from "node:fs";
import path from "node:path";
import { packFixturePaths } from "./test/util/pack-fixture.ts";
import { BASE_TEST_BINDINGS } from "./test/vitest.bindings.ts";
import { defineConfig } from "vitest/config";

const AUTH_TEST_FILE = "test/auth.worker.test.ts";
const selection = process.env.PACK_INDEXER_FIXTURE;
const fixture = selection && selection !== "0" ? packFixturePaths(selection) : undefined;
const isAuthSuite =
  process.env.npm_lifecycle_event === "test:auth" ||
  process.argv.some((arg) => arg.includes("auth.worker.test.ts"));

export default defineConfig({
  plugins: [
    cloudflareTest({
      main: "./src/worker/index.ts",
      wrangler: {
        configPath: "./wrangler.jsonc",
      },

      miniflare: {
        // Inherit the deployed compatibility date and flags from wrangler.jsonc.
        bindings: {
          ...BASE_TEST_BINDINGS,
          PACK_INDEXER_FIXTURE: fixture?.name ?? "",
        },
        serviceBindings: {
          // Never resolve a path supplied by the Worker. Only the selected
          // pair is readable, and both routes are disabled on ordinary runs.
          async FIXTURE_READER(request) {
            const { pathname } = new URL(request.url);
            if (
              !fixture ||
              request.method !== "GET" ||
              (pathname !== "/pack" && pathname !== "/idx")
            ) {
              return new Response("not found", { status: 404 });
            }
            const file = pathname === "/pack" ? fixture.pack : fixture.idx;
            if (!statSync(file, { throwIfNoEntry: false })?.isFile()) {
              return new Response(`Missing fixture file ${file}`, { status: 404 });
            }
            const data = await openAsBlob(file);
            return new Response(data.stream(), {
              headers: { "Content-Length": String(data.size) },
            });
          },
        },
      },
    }),
  ],
  resolve: {
    alias: {
      "@": path.resolve(import.meta.dirname, "./src"),
    },
  },
  test: {
    // Each file boots a Workers runtime. Bound concurrency on shared hosts.
    maxWorkers: 2,
    include: isAuthSuite ? [AUTH_TEST_FILE] : ["test/**/*.worker.test.ts"],
    exclude: isAuthSuite ? [] : [AUTH_TEST_FILE],
  },
});
