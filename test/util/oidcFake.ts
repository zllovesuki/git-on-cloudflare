import { env, exports as workerExports } from "cloudflare:workers";
import * as oidc from "openid-client";
import { assert, expect } from "vitest";

import { __test as oidcTest, loadOidcConfig, type OidcProvider } from "@/worker/auth/oidc";
import { extractSessionToken, oidcTransactionCookieHeader } from "./authCookies";

const REDIRECT_URI = "https://example.com/auth/callback";

// Minimal fake provider: openid-client's `Configuration` consults the
// metadata it was built with. We construct a Configuration from a hand-
// rolled metadata object so unit tests do not need a real discovery
// document or live network. This keeps the worker-test seam aligned with
// production: production uses the real `oidc.discovery`; tests preload an
// equivalent shape directly into the cache.
export function fakeProvider(args: {
  authorizationEndpoint: string;
  tokenEndpoint: string;
  jwksUri: string;
  issuer?: string;
}): OidcProvider {
  const issuer = args.issuer ?? "https://fake.local";
  const configuration = new oidc.Configuration(
    {
      issuer,
      authorization_endpoint: args.authorizationEndpoint,
      token_endpoint: args.tokenEndpoint,
      jwks_uri: args.jwksUri,
      response_types_supported: ["code"],
    },
    "test-client-id",
    {
      client_id: "test-client-id",
      client_secret: "test-secret",
    },
    oidc.ClientSecretPost("test-secret")
  );
  return { configuration };
}

// Use with beforeEach so the provider and grant are reset even when a
// callback assertion fails. Discovery and code exchange are the only fakes.
export function setupOidcProvider() {
  const config = loadOidcConfig(env);
  if (!config.ok) throw new Error(config.reason);
  oidcTest.setProviderForTesting(
    config.config,
    fakeProvider({
      issuer: config.config.issuer,
      authorizationEndpoint: "https://auth.example.com/oauth2/authorize",
      tokenEndpoint: "https://auth.example.com/oauth2/token",
      jwksUri: "https://auth.example.com/.well-known/jwks.json",
    })
  );
  return () => {
    oidcTest.clearProviderCache();
    oidcTest.setAuthorizationCodeGrantImpl(null);
  };
}

export function stubGrantWithClaims(
  claims: Pick<oidc.UserInfoResponse, "sub" | "preferred_username">
): void {
  oidcTest.setAuthorizationCodeGrantImpl(async (provider, _url, checks) => {
    const now = Math.floor(Date.now() / 1000);
    const idToken: oidc.IDToken = {
      ...claims,
      iss: provider.serverMetadata().issuer,
      aud: provider.clientMetadata().client_id,
      iat: now,
      exp: now + 300,
      nonce: checks?.expectedNonce,
    };
    // The wire response permits JSON values only. The client attaches its
    // helper methods after parsing the token endpoint's response.
    const tokens: oidc.TokenEndpointResponse = {
      access_token: "fake-access",
      token_type: "bearer",
    };
    const helpers: oidc.TokenEndpointResponseHelpers = {
      claims: () => idToken,
      expiresIn: () => undefined,
    };
    return Object.assign(tokens, helpers);
  });
}

export function buildTransactionCookie(state: string, nonce: string, codeVerifier: string) {
  return oidcTransactionCookieHeader(env.TESSERA_OIDC_CLIENT_SECRET, {
    state,
    nonce,
    codeVerifier,
    redirectUri: REDIRECT_URI,
    createdAt: Date.now(),
  });
}

export function callCallback(args: { state: string; cookie?: string; code?: string }) {
  const url = new URL(REDIRECT_URI);
  url.searchParams.set("code", args.code ?? "fake-code");
  url.searchParams.set("state", args.state);
  return workerExports.default.fetch(url.toString(), {
    redirect: "manual",
    headers: args.cookie ? { Cookie: args.cookie } : undefined,
  });
}

export async function signIn(sub: string, preferredUsername?: string): Promise<string> {
  const state = `state-${sub}`;
  const cookie = await buildTransactionCookie(state, "n", "v");
  stubGrantWithClaims(preferredUsername ? { sub, preferred_username: preferredUsername } : { sub });
  const response = await callCallback({ state, cookie });
  expect(response.status).toBe(302);
  const token = extractSessionToken(response.headers.get("set-cookie"));
  assert.ok(token, "Expected a session cookie from the OIDC callback");
  return token;
}
