const CNPJ_DIGITS = 14;

const brl = new Intl.NumberFormat("pt-BR", { style: "currency", currency: "BRL" });
const compact = new Intl.NumberFormat("pt-BR", {
  style: "currency",
  currency: "BRL",
  notation: "compact",
  maximumFractionDigits: 1,
});
const day = new Intl.DateTimeFormat("pt-BR", { dateStyle: "short", timeZone: "UTC" });

export function isCnpj(value: string): boolean {
  return value.length === CNPJ_DIGITS && /^\d+$/.test(value);
}

export function maskCnpj(cnpj: string): string {
  return cnpj.replace(/^(\d{2})(\d{3})(\d{3})(\d{4})(\d{2})$/, "$1.$2.$3/$4-$5");
}

export function money(value: number): string {
  return brl.format(value);
}

export function shortMoney(value: number): string {
  return compact.format(value);
}

export function date(value: string | null): string {
  if (value === null) {
    return "sem data";
  }
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? value : day.format(parsed);
}

export function displayName(company: { legal_name: string | null; trade_name: string | null }, cnpj: string): string {
  return company.trade_name ?? company.legal_name ?? maskCnpj(cnpj);
}
