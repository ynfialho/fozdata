import "server-only";

import { findCompany, findSupplierTotals, listAwards, listSanctions } from "./api";
import type { Award, Company, LookupPage, Sanction, SupplierTotals } from "./api";
import { loadConfig } from "./config";
import { displayName, isCnpj, maskCnpj, money, shortMoney } from "./format";
import { parseValue, summarize } from "./summary";
import type { AwardSummary } from "./summary";

export type Role = "supplier" | "buyer";

export interface RoleCopy {
  path: string;
  verb: string;
  totalLabel: string;
  counterpartLabel: string;
  counterpartKey: "buyer_cnpj" | "supplier_cnpj";
  counterpartPath: string;
  filter: "supplier_cnpj" | "buyer_cnpj";
}

export const ROLES: Record<Role, RoleCopy> = {
  supplier: {
    path: "fornecedor",
    verb: "vendeu",
    totalLabel: "Total vendido ao governo",
    counterpartLabel: "Órgãos compradores",
    counterpartKey: "buyer_cnpj",
    counterpartPath: "orgao",
    filter: "supplier_cnpj",
  },
  buyer: {
    path: "orgao",
    verb: "comprou",
    totalLabel: "Total comprado",
    counterpartLabel: "Fornecedores",
    counterpartKey: "supplier_cnpj",
    counterpartPath: "fornecedor",
    filter: "buyer_cnpj",
  },
};

export interface Profile {
  cnpj: string;
  company: Company;
  name: string;
  summary: AwardSummary;
  totalPartial: boolean;
  partial: boolean;
  sanctions: Sanction[] | null;
  siteUrl: string;
  apiDocsUrl: string;
  alertsUrl: string | null;
}

const CENT = 0.005;

export interface TotalSummary {
  summary: AwardSummary;
  totalPartial: boolean;
}

export function supplierSummary(
  awards: LookupPage<Award>,
  totals: SupplierTotals | null,
): TotalSummary {
  const summary = summarize(awards.data, "buyer_cnpj");
  if (totals === null) {
    return { summary, totalPartial: awards.has_more };
  }
  const recorded = parseValue(totals.awarded_value);
  if (recorded + CENT >= summary.total) {
    return { summary: { ...summary, total: recorded }, totalPartial: false };
  }
  return { summary, totalPartial: awards.has_more };
}

async function optionalTotals(cnpj: string): Promise<SupplierTotals | null> {
  try {
    return await findSupplierTotals(cnpj);
  } catch {
    return null;
  }
}

export async function loadProfile(role: Role, cnpj: string): Promise<Profile | null> {
  if (!isCnpj(cnpj)) {
    return null;
  }
  const company = await findCompany(cnpj);
  if (company === null) {
    return null;
  }
  const copy = ROLES[role];
  const config = loadConfig();
  const [awards, totals] = await Promise.all([
    listAwards(cnpj, copy.filter),
    role === "supplier" ? optionalTotals(cnpj) : Promise.resolve(null),
  ]);
  const sanctions =
    role === "supplier" && config.showSanctions ? (await listSanctions(cnpj)).data : null;
  const { summary, totalPartial } =
    role === "supplier"
      ? supplierSummary(awards, totals)
      : { summary: summarize(awards.data, copy.counterpartKey), totalPartial: awards.has_more };
  return {
    cnpj,
    company,
    name: displayName(company, cnpj),
    summary,
    totalPartial,
    partial: awards.has_more,
    sanctions,
    siteUrl: config.siteUrl,
    apiDocsUrl: config.apiDocsUrl,
    alertsUrl: config.alertsUrl,
  };
}

export function headline(role: Role, profile: Profile): string {
  const copy = ROLES[role];
  const figure = profile.totalPartial ? `mais de ${money(profile.summary.total)}` : money(profile.summary.total);
  return `${profile.name} ${copy.verb} ${figure}`;
}

export function titleOf(role: Role, profile: Profile): string {
  const copy = ROLES[role];
  const figure = shortMoney(profile.summary.total);
  const subject = role === "supplier" ? "ao governo" : "em compras públicas";
  return `${profile.name} ${copy.verb} ${figure} ${subject} | Foz Data`;
}

export function descriptionOf(role: Role, profile: Profile): string {
  const copy = ROLES[role];
  const atLeast = role === "supplier" && profile.partial ? "pelo menos " : "";
  const count = `${atLeast}${String(profile.summary.counterparties)}`;
  const others = copy.counterpartLabel.toLowerCase();
  return (
    `${profile.name} (CNPJ ${maskCnpj(profile.cnpj)}) ${copy.verb} ${money(profile.summary.total)} ` +
    `em resultados de contratações públicas, com ${count} ${others}. ` +
    "Veja os últimos resultados e as sanções registradas."
  );
}
