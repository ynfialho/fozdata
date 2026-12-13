import "server-only";

import { secureCookie } from "@/lib/auth";

export interface PortalConfig {
  apiUrl: string;
  apiKey: string;
  siteUrl: string;
  apiDocsUrl: string;
  publicApiUrl: string;
  alertsUrl: string | null;
  showSanctions: boolean;
}

export interface AuthConfig {
  user: string;
  passwordHash: string;
  sessionSecret: string;
  secureCookie: boolean;
  siteUrl: string;
}

const TRUE_VALUES = new Set(["1", "true", "yes", "on"]);
const OPENAPI_SUFFIX = "/openapi.json";

function required(name: string): string {
  const value = process.env[name];
  if (value === undefined || value === "") {
    throw new Error(`${name} is not set`);
  }
  return value;
}

export function publicApiUrlOf(apiDocsUrl: string): string {
  if (apiDocsUrl.endsWith(OPENAPI_SUFFIX)) {
    return apiDocsUrl.slice(0, -OPENAPI_SUFFIX.length);
  }
  return new URL(apiDocsUrl).origin;
}

export function loadConfig(): PortalConfig {
  const apiUrl = required("LUME_PORTAL_API_URL").replace(/\/+$/, "");
  const apiDocsUrl = process.env["LUME_PORTAL_API_DOCS_URL"] || `${apiUrl}${OPENAPI_SUFFIX}`;
  const alerts = process.env["LUME_PORTAL_ALERTS_URL"] ?? "";
  const flag = process.env["LUME_PORTAL_SHOW_SANCTIONS"] ?? "";
  return {
    apiUrl,
    apiKey: required("LUME_PORTAL_API_KEY"),
    siteUrl: (process.env["LUME_PORTAL_SITE_URL"] ?? "http://localhost:3000").replace(/\/+$/, ""),
    apiDocsUrl,
    publicApiUrl: publicApiUrlOf(apiDocsUrl),
    alertsUrl: alerts === "" ? null : alerts,
    showSanctions: TRUE_VALUES.has(flag.toLowerCase()),
  };
}

// The login throttle and the concurrent-login cap live in the memory of each
// process: with N replicas the limits apply N times. Dev runs one replica.
export function loadAuthConfig(): AuthConfig {
  const siteUrl = (process.env["LUME_PORTAL_SITE_URL"] ?? "http://localhost:3000").replace(/\/+$/, "");
  return {
    user: required("LUME_PORTAL_AUTH_USER"),
    passwordHash: required("LUME_PORTAL_AUTH_PASSWORD_HASH"),
    sessionSecret: required("LUME_PORTAL_SESSION_SECRET"),
    secureCookie: secureCookie(siteUrl),
    siteUrl,
  };
}
