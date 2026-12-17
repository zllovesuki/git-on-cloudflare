import { env, exports as workerExports } from "cloudflare:workers";
import { beforeAll, beforeEach, describe, expect, it } from "vitest";

import { SESSION_COOKIE_HEADER_NAME } from "@/worker/auth/cookies";
import { setupOidcProvider, signIn } from "./util/oidcFake";
import { ensureD1Migrations } from "./util/d1Setup";
import { sessionCookieHeader } from "./util/authCookies";

beforeAll(() => ensureD1Migrations(env));
beforeEach(setupOidcProvider);

describe("session lifecycle", () => {
  it("issues a session cookie that authorizes /auth/account", async () => {
    const token = await signIn("sub-session-1", "session-rachel");
    const res = await workerExports.default.fetch("https://example.com/auth/account", {
      headers: { Cookie: sessionCookieHeader(token) },
    });
    expect(res.status).toBe(200);
    const html = await res.text();
    expect(html).toContain("@session-rachel");
  });

  it("/auth/account redirects to /auth when no cookie is present", async () => {
    const res = await workerExports.default.fetch("https://example.com/auth/account", {
      redirect: "manual",
    });
    expect(res.status).toBe(302);
    expect(res.headers.get("location")).toBe("/auth");
  });

  it("rejects POST /auth/sign-out without same-origin", async () => {
    const token = await signIn("sub-signout-cross", undefined);
    const res = await workerExports.default.fetch("https://example.com/auth/sign-out", {
      method: "POST",
      headers: {
        Cookie: sessionCookieHeader(token),
        Origin: "https://attacker.example.com",
      },
      redirect: "manual",
    });
    expect(res.status).toBe(403);
    // Cookie remains valid for /auth/account.
    const followup = await workerExports.default.fetch("https://example.com/auth/account", {
      headers: { Cookie: sessionCookieHeader(token) },
    });
    expect(followup.status).toBe(200);
  });

  it("clears the browser cookie on same-origin sign-out", async () => {
    const token = await signIn("sub-signout-2", undefined);
    const res = await workerExports.default.fetch("https://example.com/auth/sign-out", {
      method: "POST",
      headers: {
        Cookie: sessionCookieHeader(token),
        Origin: "https://example.com",
      },
      redirect: "manual",
    });
    expect(res.status).toBe(303);
    expect(res.headers.get("location")).toBe("/");
    const setCookie = res.headers.get("set-cookie") ?? "";
    expect(setCookie).toContain(`${SESSION_COOKIE_HEADER_NAME}=`);
    expect(setCookie.toLowerCase()).toContain("max-age=0");
    // Stateless sealed sessions have no server-side revocation row. A copied
    // cookie remains valid until expiry or SESSION_SECRET rotation.
    const followup = await workerExports.default.fetch("https://example.com/auth/account", {
      headers: { Cookie: sessionCookieHeader(token) },
      redirect: "manual",
    });
    expect(followup.status).toBe(200);
  });

  it("treats a malformed session cookie as anonymous", async () => {
    const res = await workerExports.default.fetch("https://example.com/auth/account", {
      headers: { Cookie: `${SESSION_COOKIE_HEADER_NAME}=garbage` },
      redirect: "manual",
    });
    expect(res.status).toBe(302);
    expect(res.headers.get("location")).toBe("/auth");
  });

  it("fails closed when SESSION_SECRET changes", async () => {
    const token = await signIn("sub-secret-rotation", undefined);
    const original = env.SESSION_SECRET;
    env.SESSION_SECRET = "different-session-secret";
    try {
      const res = await workerExports.default.fetch("https://example.com/auth/account", {
        headers: { Cookie: sessionCookieHeader(token) },
        redirect: "manual",
      });
      expect(res.status).toBe(302);
      expect(res.headers.get("location")).toBe("/auth");
    } finally {
      env.SESSION_SECRET = original;
    }
  });

  it("fails closed when SESSION_SECRET is missing", async () => {
    const token = await signIn("sub-secret-missing", undefined);
    const original = env.SESSION_SECRET;
    env.SESSION_SECRET = "";
    try {
      const res = await workerExports.default.fetch("https://example.com/auth/account", {
        headers: { Cookie: sessionCookieHeader(token) },
        redirect: "manual",
      });
      expect(res.status).toBe(302);
      expect(res.headers.get("location")).toBe("/auth");
    } finally {
      env.SESSION_SECRET = original;
    }
  });
});
