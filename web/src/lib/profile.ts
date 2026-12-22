import "server-only";

import { findCompany, findSupplierTotals, listAwards, listSanctions } from "./api";
import type { Award, Company, Sanction, SupplierTotals } from "./api";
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
  partial: boolean;
  sanctions: Sanction[] | null;
  siteUrl: string;
  apiDocsUrl: string;
  alertsUrl: string | null;
}

export function supplierSummary(awards: Award[], totals: SupplierTotals | null): AwardSummary {
  const recent = summarize(awards, "buyer_cnpj");
  return { ...recent, total: totals === null ? 0 : parseValue(totals.awarded_value) };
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
    role === "supplier" ? findSupplierTotals(cnpj) : Promise.resolve(null),
  ]);
  const sanctions =
    role === "supplier" && config.showSanctions ? (await listSanctions(cnpj)).data : null;
  return {
    cnpj,
    company,
    name: displayName(company, cnpj),
    summary:
      role === "supplier"
        ? supplierSummary(awards.data, totals)
        : summarize(awards.data, copy.counterpartKey),
    partial: role === "supplier" ? false : awards.has_more,
    sanctions,
    siteUrl: config.siteUrl,
    apiDocsUrl: config.apiDocsUrl,
    alertsUrl: config.alertsUrl,
  };
}

export function headline(role: Role, profile: Profile): string {
  const copy = ROLES[role];
  const figure = profile.partial ? `mais de ${money(profile.summary.total)}` : money(profile.summary.total);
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
  const count = profile.summary.counterparties;
  const others = copy.counterpartLabel.toLowerCase();
  return (
    `${profile.name} (CNPJ ${maskCnpj(profile.cnpj)}) ${copy.verb} ${money(profile.summary.total)} ` +
    `em resultados de contratações públicas, com ${String(count)} ${others}. ` +
    "Veja os últimos resultados e as sanções registradas."
  );
}
