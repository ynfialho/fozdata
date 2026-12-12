import type { MetadataRoute } from "next";

export const dynamic = "force-dynamic";

const TRUE_VALUES = new Set(["1", "true", "yes", "on"]);

export default function robots(): MetadataRoute.Robots {
  const indexing = TRUE_VALUES.has((process.env["LUME_PORTAL_INDEXING"] ?? "").toLowerCase());
  return { rules: { userAgent: "*", ...(indexing ? { allow: "/" } : { disallow: "/" }) } };
}
