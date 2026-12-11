import "server-only";

export interface PortalConfig {
  apiUrl: string;
  apiKey: string;
  siteUrl: string;
  apiDocsUrl: string;
  alertsUrl: string | null;
  showSanctions: boolean;
}

const TRUE_VALUES = new Set(["1", "true", "yes", "on"]);

function required(name: string): string {
  const value = process.env[name];
  if (value === undefined || value === "") {
    throw new Error(`${name} is not set`);
  }
  return value;
}

export function loadConfig(): PortalConfig {
  const apiUrl = required("LUME_PORTAL_API_URL").replace(/\/+$/, "");
  const alerts = process.env["LUME_PORTAL_ALERTS_URL"] ?? "";
  const flag = process.env["LUME_PORTAL_SHOW_SANCTIONS"] ?? "";
  return {
    apiUrl,
    apiKey: required("LUME_PORTAL_API_KEY"),
    siteUrl: (process.env["LUME_PORTAL_SITE_URL"] ?? "http://localhost:3000").replace(/\/+$/, ""),
    apiDocsUrl: process.env["LUME_PORTAL_API_DOCS_URL"] || `${apiUrl}/openapi.json`,
    alertsUrl: alerts === "" ? null : alerts,
    showSanctions: TRUE_VALUES.has(flag.toLowerCase()),
  };
}
