import { describe, expect, it, vi } from "vitest";

vi.mock("server-only", () => ({}));

const { API_URL_PLACEHOLDER, publicApiUrlOf } = await import("./config");

const SITE = "https://portal.example.test";

describe("publicApiUrlOf", () => {
  it("drops /openapi.json and keeps a path prefix", () => {
    expect(publicApiUrlOf("https://api.example.test/openapi.json", SITE)).toBe("https://api.example.test");
    expect(publicApiUrlOf("https://example.test/lume/openapi.json", SITE)).toBe("https://example.test/lume");
  });

  it("never throws on a docs URL it cannot use", () => {
    for (const docs of ["", "not a url", "/openapi.json", "https://api.example.test/docs", "ftp://api.example.test/openapi.json"]) {
      expect(publicApiUrlOf(docs, SITE)).toBe(API_URL_PLACEHOLDER);
    }
  });

  it("hides internal hosts", () => {
    expect(publicApiUrlOf("http://api.railway.internal:8080/openapi.json", SITE)).toBe(API_URL_PLACEHOLDER);
  });

  it("shows a loopback API only to a loopback site", () => {
    expect(publicApiUrlOf("http://127.0.0.1:8000/openapi.json", SITE)).toBe(API_URL_PLACEHOLDER);
    expect(publicApiUrlOf("http://127.0.0.1:8000/openapi.json", "http://127.0.0.1:3000")).toBe("http://127.0.0.1:8000");
    expect(publicApiUrlOf("http://localhost:8000/openapi.json", "not a url")).toBe(API_URL_PLACEHOLDER);
  });
});
