export const SESSION_COOKIE = "lume_session";
export const SESSION_TTL_SECONDS = 12 * 60 * 60;
export const LOGIN_PATH = "/entrar";
export const PRIVATE_HEADERS: Readonly<Record<string, string>> = {
  "Cache-Control": "private, no-store",
  Vary: "Cookie",
};
export const LOGOUT_PATH = "/sair";
export const MIN_ITERATIONS = 210_000;
export const DEFAULT_ITERATIONS = 600_000;
export const FAILED_LOGINS_PER_ADDRESS = 5;
export const FAILED_LOGINS_OVERALL = 20;
export const MAX_CONCURRENT_LOGINS = 2;
export const LOGIN_WINDOW_MS = 60_000;

const HASH_SCHEME = "pbkdf2_sha256";
const SALT_BYTES = 16;
const KEY_BITS = 256;
const MIN_SECRET_LENGTH = 32;
const LOCAL_HOSTS = new Set(["localhost", "127.0.0.1", "[::1]"]);
const ORIGIN = "http://lumescope.invalid";
const CLOSED_NEXT_PATHS = new Set([LOGIN_PATH, LOGOUT_PATH]);

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function toBase64Url(bytes: Uint8Array): string {
  let binary = "";
  for (const byte of bytes) {
    binary += String.fromCharCode(byte);
  }
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function fromBase64Url(text: string): Uint8Array | null {
  if (!/^[A-Za-z0-9_-]*$/.test(text)) {
    return null;
  }
  const padded = text.replace(/-/g, "+").replace(/_/g, "/").padEnd(Math.ceil(text.length / 4) * 4, "=");
  try {
    return Uint8Array.from(atob(padded), (char) => char.charCodeAt(0));
  } catch {
    return null;
  }
}

export function constantTimeEqual(left: Uint8Array, right: Uint8Array): boolean {
  let difference = left.length ^ right.length;
  const length = Math.max(left.length, right.length);
  for (let index = 0; index < length; index += 1) {
    difference |= (left[index] ?? 0) ^ (right[index] ?? 0);
  }
  return difference === 0;
}

export function constantTimeEqualText(left: string, right: string): boolean {
  return constantTimeEqual(encoder.encode(left), encoder.encode(right));
}

async function derive(password: string, salt: Uint8Array, iterations: number): Promise<Uint8Array> {
  const key = await crypto.subtle.importKey("raw", encoder.encode(password), "PBKDF2", false, ["deriveBits"]);
  const bits = await crypto.subtle.deriveBits(
    { name: "PBKDF2", hash: "SHA-256", salt: new Uint8Array(salt), iterations },
    key,
    KEY_BITS,
  );
  return new Uint8Array(bits);
}

export async function hashPassword(password: string, iterations: number = DEFAULT_ITERATIONS): Promise<string> {
  if (password === "") {
    throw new Error("the password is empty");
  }
  if (!Number.isInteger(iterations) || iterations < MIN_ITERATIONS) {
    throw new Error(`iterations must be an integer of at least ${MIN_ITERATIONS}`);
  }
  const salt = crypto.getRandomValues(new Uint8Array(SALT_BYTES));
  const hash = await derive(password, salt, iterations);
  return `${HASH_SCHEME}$${iterations}$${toBase64Url(salt)}$${toBase64Url(hash)}`;
}

interface ParsedHash {
  iterations: number;
  salt: Uint8Array;
  hash: Uint8Array;
}

export function parsePasswordHash(stored: string): ParsedHash | null {
  const parts = stored.split("$");
  if (parts.length !== 4 || parts[0] !== HASH_SCHEME) {
    return null;
  }
  const [, rounds = "", saltText = "", hashText = ""] = parts;
  if (!/^\d{1,9}$/.test(rounds)) {
    return null;
  }
  const iterations = Number(rounds);
  const salt = fromBase64Url(saltText);
  const hash = fromBase64Url(hashText);
  if (iterations < MIN_ITERATIONS || salt === null || salt.length < SALT_BYTES || hash?.length !== KEY_BITS / 8) {
    return null;
  }
  return { iterations, salt, hash };
}

export async function verifyPassword(password: string, stored: string): Promise<boolean> {
  const parsed = parsePasswordHash(stored);
  if (parsed === null) {
    return false;
  }
  const candidate = await derive(password, parsed.salt, parsed.iterations);
  return constantTimeEqual(candidate, parsed.hash);
}

async function sign(payload: string, secret: string): Promise<Uint8Array> {
  const key = await crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  return new Uint8Array(await crypto.subtle.sign("HMAC", key, encoder.encode(payload)));
}

function checkSecret(secret: string): void {
  if (secret.length < MIN_SECRET_LENGTH) {
    throw new Error(`the session secret must have at least ${MIN_SECRET_LENGTH} characters`);
  }
}

export async function createSession(user: string, secret: string, nowSeconds: number): Promise<string> {
  checkSecret(secret);
  const payload = toBase64Url(encoder.encode(JSON.stringify({ u: user, exp: nowSeconds + SESSION_TTL_SECONDS })));
  return `${payload}.${toBase64Url(await sign(payload, secret))}`;
}

export async function readSession(token: string | undefined, secret: string, nowSeconds: number): Promise<string | null> {
  checkSecret(secret);
  if (token === undefined) {
    return null;
  }
  const parts = token.split(".");
  if (parts.length !== 2) {
    return null;
  }
  const [payload = "", signatureText = ""] = parts;
  const signature = fromBase64Url(signatureText);
  if (signature === null || !constantTimeEqual(await sign(payload, secret), signature)) {
    return null;
  }
  const body = fromBase64Url(payload);
  if (body === null) {
    return null;
  }
  try {
    const data: unknown = JSON.parse(decoder.decode(body));
    if (typeof data !== "object" || data === null) {
      return null;
    }
    const { u, exp } = data as { u?: unknown; exp?: unknown };
    if (typeof u !== "string" || typeof exp !== "number" || exp <= nowSeconds) {
      return null;
    }
    return u;
  } catch {
    return null;
  }
}

export function safeNext(next: string | null | undefined): string {
  if (typeof next !== "string" || !next.startsWith("/") || next.startsWith("//") || /[\\\u0000-\u001f\u007f]/.test(next)) {
    return "/";
  }
  try {
    const url = new URL(next, ORIGIN);
    if (
      url.origin !== ORIGIN ||
      url.pathname.startsWith("//") ||
      url.pathname.startsWith("/\\") ||
      CLOSED_NEXT_PATHS.has(url.pathname)
    ) {
      return "/";
    }
    return `${url.pathname}${url.search}${url.hash}`;
  } catch {
    return "/";
  }
}

export function loginUrl(path: string, search: string): string {
  const next = safeNext(`${path}${search}`);
  return next === "/" ? LOGIN_PATH : `${LOGIN_PATH}?next=${encodeURIComponent(next)}`;
}

export function secureCookie(siteUrl: string): boolean {
  try {
    return !LOCAL_HOSTS.has(new URL(siteUrl).hostname);
  } catch {
    return true;
  }
}

export function loginRedirect(siteUrl: string, path: string, search: string): string {
  return new URL(loginUrl(path, search), siteUrl).toString();
}

export function clientIp(realIp: string | null, forwardedFor: string | null): string {
  const real = realIp?.trim();
  if (real !== undefined && real !== "") {
    return real;
  }
  const last = forwardedFor?.split(",").at(-1)?.trim();
  return last !== undefined && last !== "" ? last : "unknown";
}

export class Throttle {
  private readonly hits = new Map<string, { count: number; start: number }>();
  private readonly limit: number;
  private readonly windowMs: number;

  constructor(limit: number, windowMs: number) {
    this.limit = limit;
    this.windowMs = windowMs;
  }

  blocked(key: string, nowMs: number): boolean {
    this.prune(nowMs);
    return (this.hits.get(key)?.count ?? 0) >= this.limit;
  }

  fail(key: string, nowMs: number): void {
    this.prune(nowMs);
    const entry = this.hits.get(key);
    if (entry === undefined) {
      this.hits.set(key, { count: 1, start: nowMs });
      return;
    }
    entry.count += 1;
  }

  release(key: string): void {
    const entry = this.hits.get(key);
    if (entry !== undefined) {
      entry.count = Math.max(0, entry.count - 1);
    }
  }

  clear(key: string): void {
    this.hits.delete(key);
  }

  private prune(nowMs: number): void {
    for (const [stored, entry] of this.hits) {
      if (nowMs - entry.start >= this.windowMs) {
        this.hits.delete(stored);
      }
    }
  }
}

export type LoginResult = "ok" | "invalid" | "throttled" | "busy";

const EVERYONE = "*";

// Limits are per process; see loadAuthConfig.
export class LoginGuard {
  private readonly perAddress: Throttle;
  private readonly overall: Throttle;
  private readonly maxConcurrent: number;
  private running = 0;

  constructor(perAddress: number, overall: number, windowMs: number, maxConcurrent: number) {
    this.perAddress = new Throttle(perAddress, windowMs);
    this.overall = new Throttle(overall, windowMs);
    this.maxConcurrent = maxConcurrent;
  }

  async attempt(ip: string, nowMs: number, check: () => Promise<boolean>): Promise<LoginResult> {
    if (this.perAddress.blocked(ip, nowMs) || this.overall.blocked(EVERYONE, nowMs)) {
      return "throttled";
    }
    if (this.running >= this.maxConcurrent) {
      return "busy";
    }
    this.running += 1;
    this.perAddress.fail(ip, nowMs);
    this.overall.fail(EVERYONE, nowMs);
    try {
      if (!(await check())) {
        return "invalid";
      }
      this.perAddress.clear(ip);
      this.overall.release(EVERYONE);
      return "ok";
    } finally {
      this.running -= 1;
    }
  }
}
