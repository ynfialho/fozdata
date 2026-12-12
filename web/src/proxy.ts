import { NextResponse, type NextRequest } from "next/server";

import { constantTimeEqualText, LOGIN_PATH, loginUrl, LOGOUT_PATH, readSession, SESSION_COOKIE } from "@/lib/auth";
import { loadAuthConfig } from "@/lib/config";

const PUBLIC_PATHS = new Set([LOGIN_PATH, LOGOUT_PATH, "/robots.txt"]);

export async function proxy(request: NextRequest): Promise<NextResponse> {
  const { pathname, search } = request.nextUrl;
  if (PUBLIC_PATHS.has(pathname)) {
    return NextResponse.next();
  }
  const auth = loadAuthConfig();
  const token = request.cookies.get(SESSION_COOKIE)?.value;
  const user = await readSession(token, auth.sessionSecret, Math.floor(Date.now() / 1000));
  if (user !== null && constantTimeEqualText(user, auth.user)) {
    return NextResponse.next();
  }
  return NextResponse.redirect(new URL(loginUrl(pathname, search), request.url), 307);
}

export const config = {
  matcher: ["/((?!_next/static|_next/image|favicon\\.ico).*)"],
};
