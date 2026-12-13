import { NextRequest } from "next/server";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("server-only", () => ({}));
vi.mock("@/lib/auth", async () => import("./lib/auth"));
vi.mock("@/lib/config", async () => import("./lib/config"));

const { proxy } = await import("./proxy");

const ORIGIN = "http://localhost:3000";
const ENV = {
  LUME_PORTAL_AUTH_USER: "reader",
  LUME_PORTAL_AUTH_PASSWORD_HASH: "not-a-real-hash",
  LUME_PORTAL_SESSION_SECRET: "k".repeat(32),
  LUME_PORTAL_SITE_URL: ORIGIN,
};

const PUBLIC = [
  "/entrar",
  "/sair",
  "/robots.txt",
  "/icon.svg",
  "/apple-icon.png",
  "/brand/lumescope-mark.svg",
  "/brand/lumescope-mark-on-dark.svg",
];

const LOCKED = [
  "/",
  "/datasets",
  "/acesso",
  "/brand/",
  "/brand/other.svg",
  "/brand/lumescope-mark.svg/extra",
  "/brand/../datasets",
  "/icon.svg/extra",
];

describe("proxy", () => {
  const saved: Record<string, string | undefined> = {};

  beforeEach(() => {
    for (const [name, value] of Object.entries(ENV)) {
      saved[name] = process.env[name];
      process.env[name] = value;
    }
  });

  afterEach(() => {
    for (const name of Object.keys(ENV)) {
      if (saved[name] === undefined) {
        Reflect.deleteProperty(process.env, name);
      } else {
        process.env[name] = saved[name];
      }
    }
  });

  it.each(PUBLIC)("lets %s through without a session", async (path) => {
    const response = await proxy(new NextRequest(`${ORIGIN}${path}`));
    expect(response.status).toBe(200);
    expect(response.headers.get("location")).toBeNull();
    expect(response.headers.get("x-middleware-next")).toBe("1");
  });

  it.each(LOCKED)("sends %s to the login without a session", async (path) => {
    const response = await proxy(new NextRequest(`${ORIGIN}${path}`));
    expect(response.status).toBe(307);
    expect(new URL(response.headers.get("location") ?? "").pathname).toBe("/entrar");
  });
});
