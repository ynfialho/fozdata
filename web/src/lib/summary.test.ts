import { describe, expect, it, vi } from "vitest";

import type { Award, SupplierTotals } from "./api";
import { summarize } from "./summary";

vi.mock("server-only", () => ({}));
vi.mock("./api", () => ({
  findCompany: vi.fn(),
  findSupplierTotals: vi.fn(),
  listAwards: vi.fn(),
  listSanctions: vi.fn(),
}));
vi.mock("./config", () => ({
  loadConfig: () => ({
    siteUrl: "https://foz.example",
    apiDocsUrl: "https://api.example/docs",
    alertsUrl: null,
    showSanctions: false,
  }),
}));

const api = await import("./api");
const { loadProfile, supplierSummary } = await import("./profile");

const SUPPLIER = "11222333000181";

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

function totals(overrides: Partial<SupplierTotals>): SupplierTotals {
  return {
    supplier_cnpj: "00000000000191",
    award_count: 3,
    awarded_value: "123456.78",
    first_awarded_at: null,
    last_awarded_at: null,
    contract_count: 0,
    contracted_value: null,
    first_signed_at: null,
    last_signed_at: null,
    ...overrides,
  };
}

function page(awards: Award[], hasMore: boolean) {
  return { data: awards, has_more: hasMore };
}

describe("supplierSummary", () => {
  it("takes an exact total from the all-time totals, not from the awards listed", () => {
    const result = supplierSummary(page([award({ total_value: "10.00" })], true), totals({}));
    expect(result.summary.total).toBeCloseTo(123456.78);
    expect(result.totalPartial).toBe(false);
    expect(result.summary.recent).toHaveLength(1);
    expect(result.summary.counterparties).toBe(1);
  });

  it("never shows less than the awards listed when the recorded total lags or is null", () => {
    const awards = [award({ total_value: "10.00" }), award({ total_value: "5.00", item_no: 2 })];
    const lagging = supplierSummary(page(awards, false), totals({ awarded_value: "4.00" }));
    expect(lagging.summary.total).toBeCloseTo(15);
    expect(lagging.totalPartial).toBe(false);
    const missing = supplierSummary(page(awards, false), totals({ awarded_value: null }));
    expect(missing.summary.total).toBeCloseTo(15);
    expect(missing.totalPartial).toBe(false);
    const overflowing = supplierSummary(page(awards, true), totals({ awarded_value: "4.00" }));
    expect(overflowing.summary.total).toBeCloseTo(15);
    expect(overflowing.totalPartial).toBe(true);
  });

  it("keeps a recorded total above the listed awards, as after a prune", () => {
    const result = supplierSummary(
      page([award({ total_value: "10.00" })], false),
      totals({ awarded_value: "500.00" }),
    );
    expect(result.summary.total).toBeCloseTo(500);
    expect(result.totalPartial).toBe(false);
  });

  it("is zero but exact for a supplier whose totals hold no awarded value", () => {
    const result = supplierSummary(page([], false), totals({ awarded_value: null }));
    expect(result.summary.total).toBe(0);
    expect(result.totalPartial).toBe(false);
  });

  it("falls back to the award sum, partial when more awards exist, without totals", () => {
    const awards = [award({ total_value: "10.00" }), award({ total_value: "5.00", item_no: 2 })];
    const whole = supplierSummary(page(awards, false), null);
    expect(whole.summary.total).toBeCloseTo(15);
    expect(whole.totalPartial).toBe(false);
    expect(supplierSummary(page(awards, true), null).totalPartial).toBe(true);
  });
});

describe("loadProfile of a supplier", () => {
  function arrange(awards: Award[], hasMore: boolean) {
    vi.mocked(api.findCompany).mockResolvedValue({
      cnpj: SUPPLIER,
      legal_name: "ACME",
      trade_name: null,
      uf: "SP",
      registration_status_code: null,
    });
    vi.mocked(api.listAwards).mockResolvedValue(page(awards, hasMore));
  }

  it("keeps the total exact and the list partial when the totals exist and awards overflow", async () => {
    arrange([award({ total_value: "10.00" })], true);
    vi.mocked(api.findSupplierTotals).mockResolvedValue(totals({}));
    const profile = await loadProfile("supplier", SUPPLIER);
    expect(profile?.summary.total).toBeCloseTo(123456.78);
    expect(profile?.totalPartial).toBe(false);
    expect(profile?.partial).toBe(true);
  });

  it("falls back to the award sum when the totals are missing", async () => {
    arrange([award({ total_value: "10.00" })], true);
    vi.mocked(api.findSupplierTotals).mockResolvedValue(null);
    const profile = await loadProfile("supplier", SUPPLIER);
    expect(profile?.summary.total).toBeCloseTo(10);
    expect(profile?.totalPartial).toBe(true);
    expect(profile?.partial).toBe(true);
  });

  it("falls back to the award sum when the totals lookup fails", async () => {
    arrange([award({ total_value: "10.00" })], false);
    vi.mocked(api.findSupplierTotals).mockRejectedValue(new Error("API answered 500"));
    const profile = await loadProfile("supplier", SUPPLIER);
    expect(profile?.summary.total).toBeCloseTo(10);
    expect(profile?.totalPartial).toBe(false);
    expect(profile?.partial).toBe(false);
  });

  it("never reads the totals of a buyer", async () => {
    arrange([award({ total_value: "10.00" })], true);
    vi.mocked(api.findSupplierTotals).mockClear();
    const profile = await loadProfile("buyer", SUPPLIER);
    expect(api.findSupplierTotals).not.toHaveBeenCalled();
    expect(profile?.totalPartial).toBe(true);
    expect(profile?.partial).toBe(true);
  });
});
