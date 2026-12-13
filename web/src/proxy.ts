import { NextResponse, type NextRequest } from "next/server";

import {
  constantTimeEqualText,
  LOGIN_PATH,
  loginRedirect,
  LOGOUT_PATH,
  PRIVATE_HEADERS,
  readSession,
  SESSION_COOKIE,
} from "@/lib/auth";
import { loadAuthConfig } from "@/lib/config";

const PUBLIC_PATHS = new Set([LOGIN_PATH, LOGOUT_PATH, "/robots.txt", "/icon.svg", "/apple-icon.png"]);
const PUBLIC_PREFIXES = ["/brand/"];

function isPublic(pathname: string): boolean {
  return PUBLIC_PATHS.has(pathname) || PUBLIC_PREFIXES.some((prefix) => pathname.startsWith(prefix));
}

function privately(response: NextResponse): NextResponse {
  for (const [name, value] of Object.entries(PRIVATE_HEADERS)) {
    response.headers.set(name, value);
  }
  return response;
}

export async function proxy(request: NextRequest): Promise<NextResponse> {
  const { pathname, search } = request.nextUrl;
  if (isPublic(pathname)) {
    return NextResponse.next();
  }
  const auth = loadAuthConfig();
  const token = request.cookies.get(SESSION_COOKIE)?.value;
  const user = await readSession(token, auth.sessionSecret, Math.floor(Date.now() / 1000));
  if (user !== null && constantTimeEqualText(user, auth.user)) {
    return privately(NextResponse.next());
  }
  return privately(NextResponse.redirect(loginRedirect(auth.siteUrl, pathname, search), 307));
}

export const config = {
  matcher: ["/((?!_next/static|_next/image|favicon\\.ico).*)"],
};
