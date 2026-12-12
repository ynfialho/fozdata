"use server";

import { cookies, headers } from "next/headers";
import { redirect } from "next/navigation";

import {
  clientIp,
  constantTimeEqualText,
  createSession,
  FAILED_LOGINS_OVERALL,
  FAILED_LOGINS_PER_ADDRESS,
  LOGIN_PATH,
  LOGIN_WINDOW_MS,
  LoginGuard,
  MAX_CONCURRENT_LOGINS,
  safeNext,
  SESSION_COOKIE,
  SESSION_TTL_SECONDS,
  verifyPassword,
} from "@/lib/auth";
import { loadAuthConfig } from "@/lib/config";

const guard = new LoginGuard(FAILED_LOGINS_PER_ADDRESS, FAILED_LOGINS_OVERALL, LOGIN_WINDOW_MS, MAX_CONCURRENT_LOGINS);

function field(form: FormData, name: string): string {
  const value = form.get(name);
  return typeof value === "string" ? value : "";
}

function back(error: "credenciais" | "tentativas", next: string): never {
  const query = new URLSearchParams({ erro: error });
  if (next !== "/") {
    query.set("next", next);
  }
  redirect(`${LOGIN_PATH}?${query.toString()}`);
}

export async function login(form: FormData): Promise<void> {
  const auth = loadAuthConfig();
  const next = safeNext(field(form, "next"));
  const requestHeaders = await headers();
  const ip = clientIp(requestHeaders.get("x-real-ip"), requestHeaders.get("x-forwarded-for"));
  const result = await guard.attempt(ip, Date.now(), async () => {
    const userMatches = constantTimeEqualText(field(form, "usuario"), auth.user);
    const passwordMatches = await verifyPassword(field(form, "senha"), auth.passwordHash);
    return userMatches && passwordMatches;
  });
  if (result === "throttled") {
    back("tentativas", next);
  }
  if (result !== "ok") {
    back("credenciais", next);
  }
  const store = await cookies();
  store.set(SESSION_COOKIE, await createSession(auth.user, auth.sessionSecret, Math.floor(Date.now() / 1000)), {
    httpOnly: true,
    secure: auth.secureCookie,
    sameSite: "lax",
    path: "/",
    maxAge: SESSION_TTL_SECONDS,
  });
  redirect(next);
}
