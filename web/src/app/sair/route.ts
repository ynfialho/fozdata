import { NextResponse } from "next/server";

import { LOGIN_PATH, SESSION_COOKIE } from "@/lib/auth";
import { loadAuthConfig } from "@/lib/config";

function logout(): NextResponse {
  const response = new NextResponse(null, { status: 303, headers: { Location: LOGIN_PATH } });
  response.cookies.set(SESSION_COOKIE, "", {
    httpOnly: true,
    secure: loadAuthConfig().secureCookie,
    sameSite: "lax",
    path: "/",
    maxAge: 0,
  });
  return response;
}

export function GET(): NextResponse {
  return logout();
}

export function POST(): NextResponse {
  return logout();
}
