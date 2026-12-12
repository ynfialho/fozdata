import { NextResponse, type NextRequest } from "next/server";

import { LOGIN_PATH, LOGOUT_PATH, PRIVATE_HEADERS, SESSION_COOKIE } from "@/lib/auth";
import { loadAuthConfig } from "@/lib/config";

const PAGE = `<!doctype html>
<html lang="pt-BR">
<head><meta charset="utf-8"><meta name="robots" content="noindex"><title>Sair | Lumescope</title></head>
<body><main><h1>Sair</h1><form method="post" action="${LOGOUT_PATH}"><button type="submit">Sair</button></form></main></body>
</html>`;

export function GET(): NextResponse {
  return new NextResponse(PAGE, {
    headers: { ...PRIVATE_HEADERS, "Content-Type": "text/html; charset=utf-8" },
  });
}

export function POST(request: NextRequest): NextResponse {
  const auth = loadAuthConfig();
  const origin = request.headers.get("origin");
  if (origin !== null && origin !== new URL(auth.siteUrl).origin) {
    return new NextResponse(null, { status: 403, headers: PRIVATE_HEADERS });
  }
  const response = new NextResponse(null, { status: 303, headers: { ...PRIVATE_HEADERS, Location: LOGIN_PATH } });
  response.cookies.set(SESSION_COOKIE, "", {
    httpOnly: true,
    secure: auth.secureCookie,
    sameSite: "lax",
    path: "/",
    maxAge: 0,
  });
  return response;
}
