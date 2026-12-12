"use server";

import { cookies, headers } from "next/headers";
import { redirect } from "next/navigation";

import {
  clientIp,
  constantTimeEqualText,
  createSession,
  FAILED_LOGINS_PER_WINDOW,
  LOGIN_PATH,
  LOGIN_WINDOW_MS,
  safeNext,
  SESSION_COOKIE,
  SESSION_TTL_SECONDS,
  Throttle,
  verifyPassword,
} from "@/lib/auth";
import { loadAuthConfig } from "@/lib/config";

const throttle = new Throttle(FAILED_LOGINS_PER_WINDOW, LOGIN_WINDOW_MS);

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
  if (throttle.blocked(ip, Date.now())) {
    back("tentativas", next);
  }
  const userMatches = constantTimeEqualText(field(form, "usuario"), auth.user);
  const passwordMatches = await verifyPassword(field(form, "senha"), auth.passwordHash);
  if (!userMatches || !passwordMatches) {
    throttle.fail(ip, Date.now());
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
