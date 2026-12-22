import "server-only";

import { loadConfig } from "./config";

export const REVALIDATE_SECONDS = 86_400;
export const CATALOG_REVALIDATE_SECONDS = 300;
const CATALOG_PATH = "/v1/catalog";
export const LOOKUP_LIMIT = 1000;

export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, path: string) {
    super(`API answered ${String(status)} for ${path}`);
    this.name = "ApiError";
    this.status = status;
  }
}

export interface LookupPage<T> {
  data: T[];
  has_more: boolean;
}

export interface Company {
  cnpj: string;
  legal_name: string | null;
  trade_name: string | null;
  uf: string | null;
  registration_status_code: string | null;
}

export interface Award {
  procurement_id: string;
  item_no: number;
  supplier_cnpj: string;
  buyer_cnpj: string;
  supplier_name: string | null;
  description: string | null;
  total_value: string | null;
  awarded_at: string | null;
  uf: string | null;
  cancelled_at: string | null;
}

export interface SupplierTotals {
  supplier_cnpj: string;
  award_count: number;
  awarded_value: string | null;
  first_awarded_at: string | null;
  last_awarded_at: string | null;
  contract_count: number;
  contracted_value: string | null;
  first_signed_at: string | null;
  last_signed_at: string | null;
}

export interface Sanction {
  sanction_id: string;
  sanction_list: string | null;
  sanction_type: string | null;
  sanctioning_body: string | null;
  starts_at: string | null;
  ends_at: string | null;
}

export type Plan = "free" | "essential" | "pro" | "scale";
export type JsonType = "string" | "integer" | "number" | "boolean" | "array";

export interface CatalogField {
  name: string;
  type: JsonType | null;
}

export interface CatalogDataset {
  name: string;
  primary_key: string[];
  entity_keys: { type: string; column: string }[];
  filters: string[];
  available: boolean;
  fields: CatalogField[];
  sync_fields: CatalogField[];
  min_plan: Plan;
  sources: string[];
  license: string;
  attribution: string;
  redistributable: boolean;
  routes: string[];
}

export interface Catalog {
  data: CatalogDataset[];
}

type Freshness = { revalidate: number } | "no-store";

async function get<T>(path: string, freshness: Freshness = { revalidate: REVALIDATE_SECONDS }): Promise<T> {
  const config = loadConfig();
  const cache = freshness === "no-store" ? { cache: "no-store" as const } : { next: freshness };
  const response = await fetch(`${config.apiUrl}${path}`, {
    headers: { Authorization: `Bearer ${config.apiKey}`, Accept: "application/json" },
    ...cache,
  });
  if (!response.ok) {
    throw new ApiError(response.status, path);
  }
  return (await response.json()) as T;
}

export async function findCompany(cnpj: string): Promise<Company | null> {
  try {
    return await get<Company>(`/v1/companies/${cnpj}`);
  } catch (error) {
    if (error instanceof ApiError && (error.status === 404 || error.status === 422)) {
      return null;
    }
    throw error;
  }
}

export async function findSupplierTotals(cnpj: string): Promise<SupplierTotals | null> {
  try {
    return await get<SupplierTotals>(`/v1/companies/${cnpj}/totals`);
  } catch (error) {
    if (error instanceof ApiError && error.status === 404) {
      return null;
    }
    throw error;
  }
}

export async function listAwards(
  cnpj: string,
  role: "supplier_cnpj" | "buyer_cnpj",
): Promise<LookupPage<Award>> {
  return get<LookupPage<Award>>(
    `/v1/companies/${cnpj}/awards?${role}=${cnpj}&limit=${String(LOOKUP_LIMIT)}`,
  );
}

export async function listSanctions(cnpj: string): Promise<LookupPage<Sanction>> {
  return get<LookupPage<Sanction>>(`/v1/companies/${cnpj}/sanctions?limit=100`);
}

export async function getCatalog(): Promise<Catalog> {
  const cached = await get<Catalog>(CATALOG_PATH, { revalidate: CATALOG_REVALIDATE_SECONDS });
  if (cached.data.every((dataset) => dataset.available)) {
    return cached;
  }
  return get<Catalog>(CATALOG_PATH, "no-store");
}
