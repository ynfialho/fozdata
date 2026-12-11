import { describe, expect, it } from "vitest";

import type { Award } from "./api";
import { summarize } from "./summary";

function award(overrides: Partial<Award>): Award {
  return {
    procurement_id: "p",
    item_no: 1,
    supplier_cnpj: "00000000000191",
    buyer_cnpj: "11222333000181",
    supplier_name: null,
    description: null,
    total_value: "100.50",
    awarded_at: "2026-12-01T00:00:00+00:00",
    uf: null,
    cancelled_at: null,
    ...overrides,
  };
}

describe("summarize", () => {
  it("sums live awards and counts distinct counterparties", () => {
    const result = summarize(
      [
        award({ total_value: "10.00" }),
        award({ total_value: "5.25", buyer_cnpj: "99999999000191" }),
        award({ total_value: "1000", cancelled_at: "2026-12-02T00:00:00+00:00" }),
      ],
      "buyer_cnpj",
    );
    expect(result.total).toBeCloseTo(15.25);
    expect(result.counterparties).toBe(2);
  });

  it("keeps the ten most recent results first", () => {
    const awards = Array.from({ length: 12 }, (_, index) =>
      award({ item_no: index, awarded_at: `2026-12-${String(index + 1).padStart(2, "0")}T00:00:00+00:00` }),
    );
    const result = summarize(awards, "buyer_cnpj");
    expect(result.recent).toHaveLength(10);
    expect(result.recent[0]?.item_no).toBe(11);
  });

  it("treats a missing value as zero", () => {
    expect(summarize([award({ total_value: null })], "buyer_cnpj").total).toBe(0);
  });
});
