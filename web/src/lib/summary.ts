import type { Award } from "./api";

export const RECENT_RESULTS = 10;

export interface AwardSummary {
  total: number;
  counterparties: number;
  recent: Award[];
}

export function parseValue(value: string | null): number {
  if (value === null) {
    return 0;
  }
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

export function summarize(awards: Award[], counterparty: "buyer_cnpj" | "supplier_cnpj"): AwardSummary {
  const live = awards.filter((award) => award.cancelled_at === null);
  const total = live.reduce((sum, award) => sum + parseValue(award.total_value), 0);
  const counterparties = new Set(live.map((award) => award[counterparty])).size;
  const recent = [...live]
    .sort((a, b) => (b.awarded_at ?? "").localeCompare(a.awarded_at ?? ""))
    .slice(0, RECENT_RESULTS);
  return { total, counterparties, recent };
}
