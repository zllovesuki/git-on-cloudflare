import { env, exports as workerExports } from "cloudflare:workers";
import { beforeAll, beforeEach, describe, expect, it } from "vitest";

import { setupOidcProvider, signIn } from "./util/oidcFake";
import { ensureD1Migrations } from "./util/d1Setup";
import { sessionCookieHeader } from "./util/authCookies";

beforeAll(() => ensureD1Migrations(env));
beforeEach(setupOidcProvider);

describe("merged /auth/account hub", () => {
  it("renders identity, namespaces, repositories, and the tokens island on one page", async () => {
    const token = await signIn("sub-merged-1", "merged-rachel");
    const res = await workerExports.default.fetch("https://example.com/auth/account", {
      headers: { Cookie: sessionCookieHeader(token) },
    });
    expect(res.status).toBe(200);
    const html = await res.text();

    // Identity moment renders the namespace handle, not "Your account".
    expect(html).toContain("@merged-rachel");
    expect(html).toContain("Identity");
    expect(html).not.toContain("Your account");

    // The four sections all live on this single page.
    expect(html).toContain("Namespaces");
    expect(html).toContain("Repositories");
    expect(html).toContain("Tokens");

    // The tokens section is anchored and hosts the island for client hydration.
    expect(html).toContain('id="tokens"');
    expect(html).toContain('data-island="tokens"');
  });

  it("renders the merged page even when the user has no preferred_username claim", async () => {
    const token = await signIn("sub-merged-no-slug", undefined);
    const res = await workerExports.default.fetch("https://example.com/auth/account", {
      headers: { Cookie: sessionCookieHeader(token) },
    });
    expect(res.status).toBe(200);
    const html = await res.text();
    expect(html).toContain("Identity not yet claimed");
    expect(html).toContain('data-island="tokens"');
  });

  it("/auth/tokens no longer routes to the management page", async () => {
    const token = await signIn("sub-tokens-route-gone", "route-gone");
    const res = await workerExports.default.fetch("https://example.com/auth/tokens", {
      headers: { Cookie: sessionCookieHeader(token) },
      redirect: "manual",
    });
    // The management page is exclusively at /auth/account now. Whatever the
    // /:owner/:repo fallthrough returns for an unknown namespace, it must not
    // be the tokens management island.
    if (res.status === 200) {
      const html = await res.text();
      expect(html).not.toContain('data-island="tokens"');
      expect(html).not.toContain('id="tokens"');
    }
  });
});
