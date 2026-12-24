export const MCP_SERVER_NAME = "foz-data";
export const MCP_PAGE_LIMIT = 50;

export interface McpTool {
  name: string;
  summary: string;
}

export const MCP_TOOLS: McpTool[] = [
  {
    name: "search_catalog",
    summary: "Procura datasets por palavras no nome, nos campos, nos filtros, nas fontes ou na licença. Não devolve linhas.",
  },
  {
    name: "describe_dataset",
    summary: "Detalha um dataset: campos, filtros, plano mínimo, licença, rotas e um exemplo de chamada. Não devolve linhas.",
  },
  {
    name: "get_company",
    summary: "Traz o cadastro de uma empresa pelo CNPJ e um resumo das vendas dela ao governo.",
  },
  {
    name: "query_dataset",
    summary: `Lê linhas de um dataset, com filtros e cursor, até ${MCP_PAGE_LIMIT} linhas por chamada.`,
  },
];

export function mcpUrl(publicApiUrl: string): string {
  return `${publicApiUrl}/mcp`;
}

function configFile(server: Record<string, unknown>): string {
  return JSON.stringify({ mcpServers: { [MCP_SERVER_NAME]: server } }, null, 2);
}

export function claudeCodeConfig(publicApiUrl: string): string {
  return configFile({
    type: "http",
    url: mcpUrl(publicApiUrl),
    headers: { Authorization: "Bearer ${FOZ_API_KEY}" },
  });
}

export function cursorConfig(publicApiUrl: string): string {
  return configFile({
    url: mcpUrl(publicApiUrl),
    headers: { Authorization: "Bearer ${env:FOZ_API_KEY}" },
  });
}
