import { createHmac } from "node:crypto";

import { describe, expect, it } from "vitest";

import {
  clientIp,
  constantTimeEqual,
  createSession,
  hashPassword,
  LoginGuard,
  loginRedirect,
  loginUrl,
  MIN_ITERATIONS,
  parsePasswordHash,
  readSession,
  safeNext,
  secureCookie,
  SESSION_TTL_SECONDS,
  Throttle,
  verifyPassword,
} from "./auth";

const SECRET = "a-session-secret-of-at-least-32-characters";
const NOW = 1_800_000_000;

function tamper(token: string, index: number): string {
  const char = token[index] === "A" ? "B" : "A";
  return `${token.slice(0, index)}${char}${token.slice(index + 1)}`;
}

function encode(value: object): string {
  return Buffer.from(JSON.stringify(value)).toString("base64url");
}

describe("password hash", () => {
  it("is self-describing and verifies the right password only", async () => {
    const stored = await hashPassword("correct horse", MIN_ITERATIONS);
    expect(stored).toMatch(/^pbkdf2_sha256\$210000\$[\w-]{22}\$[\w-]{43}$/);
    await expect(verifyPassword("correct horse", stored)).resolves.toBe(true);
    await expect(verifyPassword("wrong horse", stored)).resolves.toBe(false);
    await expect(verifyPassword("", stored)).resolves.toBe(false);
  });

  it("verifies a hash made by lume verify in Python", async () => {
    const stored = "pbkdf2_sha256$210000$AAECAwQFBgcICQoLDA0ODw$wkhdQ1kgUE2p9E8L3tPiNpxXEnMmAwHaXfLeo-0YT4c";
    await expect(verifyPassword("pw", stored)).resolves.toBe(true);
  });

  it("salts every hash", async () => {
    const first = await hashPassword("same", MIN_ITERATIONS);
    const second = await hashPassword("same", MIN_ITERATIONS);
    expect(first).not.toBe(second);
  });

  it("defaults to more iterations than the minimum", async () => {
    const parsed = parsePasswordHash(await hashPassword("default"));
    expect(parsed?.iterations).toBeGreaterThan(MIN_ITERATIONS);
  });

  it("refuses weak or malformed hashes", async () => {
    const stored = await hashPassword("pw", MIN_ITERATIONS);
    const weak = stored.replace("$210000$", "$1000$");
    await expect(verifyPassword("pw", weak)).resolves.toBe(false);
    for (const bad of ["", "pw", "sha1$210000$abc$def", stored.replace(/\$[\w-]+$/, "$!!"), `${stored}$x`]) {
      expect(parsePasswordHash(bad)).toBeNull();
      await expect(verifyPassword("pw", bad)).resolves.toBe(false);
    }
    await expect(hashPassword("pw", 1000)).rejects.toThrow("iterations");
    await expect(hashPassword("")).rejects.toThrow("empty");
  });
});

describe("constant-time comparison", () => {
  it("compares content and length", () => {
    const bytes = (text: string) => new TextEncoder().encode(text);
    expect(constantTimeEqual(bytes("abc"), bytes("abc"))).toBe(true);
    expect(constantTimeEqual(bytes("abc"), bytes("abd"))).toBe(false);
    expect(constantTimeEqual(bytes("abc"), bytes("abcd"))).toBe(false);
    expect(constantTimeEqual(bytes(""), bytes(""))).toBe(true);
  });
});

describe("session cookie", () => {
  it("round-trips the user until it expires", async () => {
    const token = await createSession("ana", SECRET, NOW);
    await expect(readSession(token, SECRET, NOW)).resolves.toBe("ana");
    await expect(readSession(token, SECRET, NOW + SESSION_TTL_SECONDS - 1)).resolves.toBe("ana");
  });

  it("is refused once expired", async () => {
    const token = await createSession("ana", SECRET, NOW);
    await expect(readSession(token, SECRET, NOW + SESSION_TTL_SECONDS)).resolves.toBeNull();
    expect(SESSION_TTL_SECONDS).toBe(12 * 60 * 60);
  });

  it("is refused when tampered with", async () => {
    const token = await createSession("ana", SECRET, NOW);
    const [payload = "", signature = ""] = token.split(".");
    await expect(readSession(tamper(token, 3), SECRET, NOW)).resolves.toBeNull();
    await expect(readSession(tamper(token, token.length - 3), SECRET, NOW)).resolves.toBeNull();
    const forged = encode({ u: "ana", exp: NOW + 10 * SESSION_TTL_SECONDS });
    await expect(readSession(`${forged}.${signature}`, SECRET, NOW)).resolves.toBeNull();
    await expect(readSession(payload, SECRET, NOW)).resolves.toBeNull();
    await expect(readSession(`${payload}.`, SECRET, NOW)).resolves.toBeNull();
    await expect(readSession(`${token}.x`, SECRET, NOW)).resolves.toBeNull();
    await expect(readSession(undefined, SECRET, NOW)).resolves.toBeNull();
  });

  it("is refused under another secret", async () => {
    const token = await createSession("ana", SECRET, NOW);
    await expect(readSession(token, `${SECRET}-rotated`, NOW)).resolves.toBeNull();
  });

  it("is refused when the signed payload is not a session", async () => {
    const signed = (payload: string) => `${payload}.${createHmac("sha256", SECRET).update(payload).digest("base64url")}`;
    await expect(readSession(signed(encode({ u: "ana", exp: NOW + 60 })), SECRET, NOW)).resolves.toBe("ana");
    for (const payload of [encode({ u: 1, exp: NOW + 60 }), encode({ u: "ana" }), encode({ u: "ana", exp: "x" }), "bm90IGpzb24", "@@"]) {
      await expect(readSession(signed(payload), SECRET, NOW)).resolves.toBeNull();
    }
  });

  it("needs a long secret", async () => {
    await expect(createSession("ana", "short", NOW)).rejects.toThrow("at least 32");
    await expect(readSession("a.b", "short", NOW)).rejects.toThrow("at least 32");
  });
});

describe("next parameter", () => {
  it("keeps paths of the site", () => {
    expect(safeNext("/fornecedor/123?ano=2026#topo")).toBe("/fornecedor/123?ano=2026#topo");
    expect(safeNext("/")).toBe("/");
  });

  it("refuses external or odd targets", () => {
    for (const bad of [
      "https://evil.example/",
      "//evil.example/",
      "/\\evil.example",
      "\\\\evil.example",
      "javascript:alert(1)",
      "evil.example",
      "/\tevil",
      "/entrar",
      "/sair",
      "/.//evil.example",
      "/a/..//evil.example",
      "/%2e//evil.example",
      "/./\\evil.example",
      "",
      null,
      undefined,
    ]) {
      expect(safeNext(bad)).toBe("/");
    }
  });

  it("redirects to the public site, not the host the server saw", () => {
    const internal = new URL("http://localhost:8080/orgao/1?a=b");
    const location = loginRedirect("https://portal.example.org", internal.pathname, internal.search);
    expect(location).toBe("https://portal.example.org/entrar?next=%2Forgao%2F1%3Fa%3Db");
  });

  it("builds the login URL with the current route", () => {
    expect(loginUrl("/orgao/1", "?a=b")).toBe("/entrar?next=%2Forgao%2F1%3Fa%3Db");
    expect(loginUrl("/", "")).toBe("/entrar");
  });
});

describe("request helpers", () => {
  it("marks the cookie secure outside localhost", () => {
    expect(secureCookie("https://portal.up.railway.app")).toBe(true);
    expect(secureCookie("http://localhost:3000")).toBe(false);
    expect(secureCookie("http://127.0.0.1:4000")).toBe(false);
    expect(secureCookie("not a url")).toBe(true);
  });

  it("trusts the address the edge sets, never the client's first hop", () => {
    expect(clientIp("198.51.100.2", "203.0.113.1, 10.0.0.1")).toBe("198.51.100.2");
    expect(clientIp(null, "203.0.113.1, 10.0.0.1")).toBe("10.0.0.1");
    expect(clientIp(null, "forged-by-client")).toBe("forged-by-client");
    expect(clientIp(" ", "")).toBe("unknown");
    expect(clientIp(null, null)).toBe("unknown");
  });

  it("blocks an address after five failures within the window", () => {
    const throttle = new Throttle(5, 60_000);
    for (let attempt = 0; attempt < 5; attempt += 1) {
      expect(throttle.blocked("1.1.1.1", 1_000)).toBe(false);
      throttle.fail("1.1.1.1", 1_000);
    }
    expect(throttle.blocked("1.1.1.1", 2_000)).toBe(true);
    expect(throttle.blocked("2.2.2.2", 2_000)).toBe(false);
    expect(throttle.blocked("1.1.1.1", 61_000)).toBe(false);
  });
});

describe("login guard", () => {
  const slow = (result: boolean, gate: Promise<undefined>) => async () => {
    await gate;
    return result;
  };

  it("reserves each attempt before checking, so parallel guesses cannot pass the limit", async () => {
    const guard = new LoginGuard(5, 20, 60_000, 100);
    const { promise: gate, resolve: open } = Promise.withResolvers<undefined>();
    const attempts = Array.from({ length: 10 }, () => guard.attempt("1.1.1.1", 0, slow(false, gate)));
    open(undefined);
    const results = await Promise.all(attempts);
    expect(results.filter((result) => result === "invalid")).toHaveLength(5);
    expect(results.filter((result) => result === "throttled")).toHaveLength(5);
  });

  it("caps concurrent password checks and answers busy without checking", async () => {
    const guard = new LoginGuard(5, 20, 60_000, 2);
    const { promise: gate, resolve: open } = Promise.withResolvers<undefined>();
    let checks = 0;
    const counted = async () => {
      checks += 1;
      await gate;
      return false;
    };
    const attempts = ["a", "b", "c", "d"].map((ip) => guard.attempt(ip, 0, counted));
    open(undefined);
    expect(await Promise.all(attempts)).toEqual(["invalid", "invalid", "busy", "busy"]);
    expect(checks).toBe(2);
    await expect(guard.attempt("e", 0, () => Promise.resolve(true))).resolves.toBe("ok");
  });

  it("limits failures overall, whatever the address", async () => {
    const guard = new LoginGuard(5, 3, 60_000, 2);
    for (const ip of ["a", "b", "c"]) {
      await expect(guard.attempt(ip, 0, () => Promise.resolve(false))).resolves.toBe("invalid");
    }
    await expect(guard.attempt("d", 0, () => Promise.resolve(true))).resolves.toBe("throttled");
    await expect(guard.attempt("d", 60_000, () => Promise.resolve(true))).resolves.toBe("ok");
  });

  it("clears the address after a success and does not count it overall", async () => {
    const guard = new LoginGuard(2, 2, 60_000, 2);
    await expect(guard.attempt("a", 0, () => Promise.resolve(false))).resolves.toBe("invalid");
    await expect(guard.attempt("a", 0, () => Promise.resolve(true))).resolves.toBe("ok");
    await expect(guard.attempt("a", 0, () => Promise.resolve(false))).resolves.toBe("invalid");
    await expect(guard.attempt("b", 0, () => Promise.resolve(true))).resolves.toBe("throttled");
  });

  it("releases the slot when the check throws", async () => {
    const guard = new LoginGuard(5, 20, 60_000, 1);
    await expect(guard.attempt("a", 0, () => Promise.reject(new Error("boom")))).rejects.toThrow("boom");
    await expect(guard.attempt("a", 0, () => Promise.resolve(true))).resolves.toBe("ok");
  });
});
