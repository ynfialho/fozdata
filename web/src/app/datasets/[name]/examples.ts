export const KEY_PLACEHOLDER = "$LUME_API_KEY";
export const EXAMPLE_CNPJ = "00000000000191";
const SNAPSHOT_SUFFIX = "/snapshots";

export interface FilterExample {
  param: string;
  value: string;
}

export function readRoutes(routes: string[]): string[] {
  return routes.filter((route) => !route.endsWith(SNAPSHOT_SUFFIX) && !route.includes("/exports"));
}

export function filterExample(filters: string[]): FilterExample | null {
  for (const name of filters) {
    if (name === "uf") {
      return { param: "uf", value: "SP" };
    }
    if (name.endsWith("_cnpj")) {
      return { param: name, value: EXAMPLE_CNPJ };
    }
    if (name.endsWith("_at")) {
      return { param: `${name}__gte`, value: "2026-01-01" };
    }
  }
  return null;
}

export function curlExample(apiUrl: string, dataset: string, filters: string[]): string {
  const filter = filterExample(filters);
  const query = filter === null ? "limit=1000" : `${filter.param}=${filter.value}&limit=1000`;
  const url = `${apiUrl}/v1/datasets/${dataset}?${query}`;
  return [
    "# Primeira página",
    `curl -sS "${url}" \\`,
    `  -H "Authorization: Bearer ${KEY_PLACEHOLDER}"`,
    "",
    "# Próxima página: repita a chamada com o next_cursor da resposta anterior",
    `curl -sS "${url}&cursor=<next_cursor>" \\`,
    `  -H "Authorization: Bearer ${KEY_PLACEHOLDER}"`,
  ].join("\n");
}

export function pythonExample(apiUrl: string, dataset: string, filters: string[]): string {
  const filter = filterExample(filters);
  const params = filter === null ? `{"limit": 1000}` : `{"${filter.param}": "${filter.value}", "limit": 1000}`;
  return [
    "import os",
    "import time",
    "",
    "import requests",
    "",
    `API_URL = "${apiUrl}"`,
    `HEADERS = {"Authorization": f"Bearer {os.environ['LUME_API_KEY']}"}`,
    "",
    "",
    "def sync(cursor=None):",
    `    params = ${params}`,
    "    while True:",
    "        if cursor:",
    `            params["cursor"] = cursor`,
    "        response = requests.get(",
    `            f"{API_URL}/v1/datasets/${dataset}", headers=HEADERS, params=params, timeout=60`,
    "        )",
    "        if response.status_code == 429:",
    `            time.sleep(int(response.headers.get("Retry-After", "1")))`,
    "            continue",
    "        response.raise_for_status()",
    "        page = response.json()",
    `        for row in page["data"]:`,
    `            if row["deleted_at"]:`,
    "                ...  # apague a linha da sua cópia",
    "            else:",
    "                ...  # grave ou atualize a linha",
    `        cursor = page["next_cursor"] or cursor`,
    `        if not page["has_more"]:`,
    "            return cursor  # guarde para continuar daqui na próxima execução",
  ].join("\n");
}
