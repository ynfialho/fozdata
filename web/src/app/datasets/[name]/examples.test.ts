import { describe, expect, it } from "vitest";

import { curlExample, filterExample, pythonExample, readRoutes } from "./examples";

const API = "https://api.example.test";

describe("call examples", () => {
  it("hide snapshot and export routes", () => {
    expect(
      readRoutes(["/v1/datasets/awards", "/v1/companies/{cnpj}/awards", "/v1/datasets/awards/snapshots", "/v1/exports"]),
    ).toEqual(["/v1/datasets/awards", "/v1/companies/{cnpj}/awards"]);
  });

  it("pick a filter with a sensible value", () => {
    expect(filterExample(["procurement_id", "buyer_cnpj"])).toEqual({ param: "buyer_cnpj", value: "00000000000191" });
    expect(filterExample(["signed_at"])).toEqual({ param: "signed_at__gte", value: "2026-01-01" });
    expect(filterExample(["procurement_id"])).toBeNull();
  });

  it("call the public URL with the key placeholder and the cursor", () => {
    const curl = curlExample(API, "awards", ["uf"]);
    expect(curl).toContain(`"${API}/v1/datasets/awards?uf=SP&limit=1000"`);
    expect(curl).toContain("Bearer $LUME_API_KEY");
    expect(curl).toContain("cursor=<next_cursor>");
  });

  it("loop over pages in Python until has_more is false", () => {
    const python = pythonExample(API, "contracts", []);
    expect(python).toContain(`API_URL = "${API}"`);
    expect(python).toContain("/v1/datasets/contracts");
    expect(python).toContain(`params = {"limit": 1000}`);
    expect(python).toContain(`cursor = page["next_cursor"] or cursor`);
    expect(python).toContain(`os.environ['LUME_API_KEY']`);
  });
});
