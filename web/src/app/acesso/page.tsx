import type { Metadata } from "next";
import Link from "next/link";

import { CodeBlock } from "@/components/code-block";
import { MCP_PAGE_LIMIT, MCP_TOOLS, claudeCodeConfig, cursorConfig, mcpUrl } from "@/content/mcp";
import { loadConfig } from "@/lib/config";

export const dynamic = "force-dynamic";

export const metadata: Metadata = {
  title: "Acesso à API | Foz Data",
};

const PLANS = [
  { name: "Free", rate: "2", burst: "10", records: "10.000" },
  { name: "Essential", rate: "10", burst: "50", records: "1.000.000" },
  { name: "Pro", rate: "50", burst: "200", records: "20.000.000" },
  { name: "API Scale", rate: "200", burst: "1.000", records: "sem limite" },
];

const ERRORS = [
  { status: "400", type: "invalid-cursor", meaning: "O cursor enviado não é um cursor válido." },
  {
    status: "401",
    type: "unauthorized",
    meaning: "Chave ausente, mal formada, desconhecida ou revogada. A resposta traz WWW-Authenticate: Bearer.",
  },
  {
    status: "402",
    type: "quota-exceeded",
    meaning: "A cota mensal de registros do plano acabou. O corpo traz records_used, records_quota e upgrade_url.",
  },
  {
    status: "403",
    type: "plan-required",
    meaning: "O dataset exige um plano acima do seu. O corpo traz dataset e min_plan.",
  },
  {
    status: "403",
    type: "history-required",
    meaning:
      "O pedido alcança o histórico e o seu plano lê só as linhas recentes. O corpo traz dataset, window_column, window_start e upgrade_url.",
  },
  { status: "404", type: "not-found", meaning: "Nenhuma empresa tem o CNPJ pedido em /v1/companies/{cnpj}." },
  {
    status: "422",
    type: "invalid-request",
    meaning:
      "Parâmetro desconhecido ou repetido, valor que não combina com o tipo do campo ou limit fora do permitido. O corpo lista os parâmetros aceitos quando o problema é um nome.",
  },
  { status: "422", type: "invalid-cnpj", meaning: "O CNPJ do caminho /v1/companies/{cnpj} não é válido." },
  {
    status: "429",
    type: "rate-limited",
    meaning: "Limite de requisições por segundo excedido. Espere os segundos de Retry-After e tente de novo.",
  },
  {
    status: "503",
    type: "streams-busy",
    meaning: "Muitas respostas NDJSON abertas ao mesmo tempo. Espere os segundos de Retry-After e tente de novo.",
  },
  {
    status: "503",
    type: "history-busy, history-unavailable, history-too-large, history-not-ready",
    meaning:
      "O histórico não pôde ser lido agora; as linhas recentes continuam disponíveis. Espere os segundos de Retry-After. Em history-too-large, comece de um updated_since mais recente.",
  },
  {
    status: "504",
    type: "history-timeout",
    meaning: "A consulta ao histórico demorou demais. Use updated_since ou um cursor para ler menos.",
  },
];

export default function AccessPage() {
  const { publicApiUrl, apiDocsUrl } = loadConfig();
  const auth = 'Authorization: Bearer $FOZ_API_KEY';
  return (
    <main>
      <h1>Acesso à API</h1>
      <p className="lead">
        Tudo o que o portal mostra vem da API do Foz Data, em JSON, com autenticação por chave. Esta página explica como
        obter a chave, fazer a primeira chamada e sincronizar um dataset inteiro sem perder linhas.
      </p>

      <ul className="toc" aria-label="Nesta página">
        <li><a href="#chave">Obter uma chave</a></li>
        <li><a href="#autenticacao">Autenticação</a></li>
        <li><a href="#paginacao">Paginação</a></li>
        <li><a href="#empresas">Consulta por CNPJ</a></li>
        <li><a href="#planos">Planos e limites</a></li>
        <li><a href="#mcp">Conectar via MCP</a></li>
        <li><a href="#erros">Erros</a></li>
        <li><a href="#openapi">OpenAPI</a></li>
      </ul>

      <section aria-labelledby="chave">
        <h2 id="chave">Obter uma chave</h2>
        <p>
          Não há cadastro pelo portal. Peça a chave ao administrador do Foz Data, dizendo para que conta ela será usada.
          A chave é criada para a conta e associada ao plano dela.
        </p>
        <ul>
          <li>
            A chave tem o formato <code>foz_live_…</code> (produção) ou <code>foz_test_…</code> (testes) e é mostrada
            uma única vez, na criação; o Foz Data guarda só um resumo criptográfico dela.
          </li>
          <li>Guarde a chave num cofre de segredos ou numa variável de ambiente, nunca no código.</li>
          <li>
            Se a chave vazar, peça a revogação. Uma chave revogada passa a receber 401 em até um minuto.
          </li>
        </ul>
      </section>

      <section aria-labelledby="autenticacao">
        <h2 id="autenticacao">Autenticação</h2>
        <p>
          Envie a chave no cabeçalho <code>Authorization</code> de toda chamada, com o esquema <code>Bearer</code>. Os
          exemplos usam a variável de ambiente <code>FOZ_API_KEY</code>.
        </p>
        <CodeBlock
          label="Seu plano, limites e consumo do mês"
          code={`curl -sS "${publicApiUrl}/v1/me" \\\n  -H "${auth}"`}
        />
        <CodeBlock
          label="Catálogo: estrutura de todos os datasets, sem linhas"
          code={`curl -sS "${publicApiUrl}/v1/catalog" \\\n  -H "${auth}"`}
        />
        <p>
          <code>/v1/me</code> e <code>/v1/catalog</code> não consomem a cota de registros. Toda resposta a uma chave válida traz os
          cabeçalhos <code>RateLimit-Limit</code>, <code>RateLimit-Remaining</code> e <code>RateLimit-Reset</code>.
        </p>
      </section>

      <section aria-labelledby="paginacao">
        <h2 id="paginacao">Paginação pelo cursor</h2>
        <p>
          A rota <code>GET /v1/datasets/&lt;nome&gt;</code> devolve as linhas em ordem de <code>updated_at</code> e{" "}
          <code>row_id</code>. Não existe página por número: cada resposta traz um cursor que marca a última linha
          entregue.
        </p>
        <CodeBlock
          label="Formato da resposta"
          code={`{\n  "data": [ { "...": "...", "updated_at": "2026-12-01T09:12:03+00:00", "row_id": 4182, "deleted_at": null } ],\n  "next_cursor": "MjAyNi0xMi0wMVQwOToxMjowMyswMDowMHw0MTgy",\n  "has_more": true,\n  "coverage": {\n    "scope": "recent",\n    "partial": true,\n    "window": { "column": "awarded_at", "start": "2025-12-01" },\n    "through": null\n  }\n}`}
        />
        <ol>
          <li>
            Chame sem cursor para começar do início, ou com <code>updated_since=&lt;data e hora ISO 8601&gt;</code> para
            começar a partir de um momento.
          </li>
          <li>
            Repita a chamada com <code>cursor=&lt;next_cursor&gt;</code> enquanto <code>has_more</code> for verdadeiro.
          </li>
          <li>
            Guarde o último <code>next_cursor</code>. Na próxima execução, continue dele e receba só as linhas novas ou
            alteradas. Se uma resposta trouxer <code>next_cursor</code> nulo (página vazia sem cursor de partida),
            mantenha o cursor que você já tinha.
          </li>
          <li>
            Uma linha com <code>deleted_at</code> preenchido foi removida na fonte: apague-a da sua cópia.
          </li>
        </ol>
        <ul>
          <li>
            <code>limit</code> define o tamanho da página: 100 por padrão, até 1.000 em JSON.
          </li>
          <li>
            Com <code>Accept: application/x-ndjson</code> a página vem como uma linha JSON por registro, até 50.000
            registros, e a última linha é <code>{`{"_meta": {"next_cursor": ..., "has_more": ..., "records": ..., "coverage": ...}}`}</code>.
            Uma resposta sem a linha <code>_meta</code> está incompleta (ela é cortada quando o cliente passa 60 segundos
            sem ler, e as linhas já enviadas contam na cota): repita a chamada e, se o corte se repetir, peça um{" "}
            <code>limit</code> menor ou leia a página inteira antes de processá-la.
          </li>
          <li>
            As alterações dos últimos minutos (5 minutos na configuração padrão) só entram na sincronização depois desse
            intervalo, para que nenhuma linha seja pulada.
          </li>
          <li>
            Filtros usam os campos listados em cada dataset: <code>campo=valor</code>, <code>campo__gte=valor</code> e{" "}
            <code>campo__lte=valor</code>. Veja os filtros de cada um em <Link href="/datasets">Datasets</Link>.
          </li>
        </ul>
        <h3>Linhas recentes e histórico</h3>
        <p>
          Sem pedir o histórico, a resposta traz só as linhas recentes. O campo <code>coverage</code> diz o que foi
          lido: <code>partial</code> verdadeiro avisa que podem existir linhas mais antigas fora da resposta.
        </p>
        <ul>
          <li>
            Com <code>history=true</code>, ou com um filtro que comece antes de <code>coverage.window.start</code>, a
            API lê o dataset completo. É preciso um plano com histórico; nos outros, a resposta é 403.
          </li>
          <li>
            Comece a leitura completa sem cursor. O cursor de uma leitura não serve para começar a outra. Em NDJSON, a
            página completa vai até 10.000 registros.
          </li>
          <li>
            <code>coverage.through</code> diz até que <code>updated_at</code> o histórico está completo. As alterações
            seguintes entram depois da próxima atualização diária.
          </li>
        </ul>
      </section>

      <section aria-labelledby="empresas">
        <h2 id="empresas">Consulta por CNPJ</h2>
        <p>Para ler os registros de uma empresa sem sincronizar o dataset inteiro:</p>
        <ul>
          <li>
            <code>GET /v1/companies/&lt;cnpj&gt;</code>: o cadastro da empresa.
          </li>
          <li>
            <code>GET /v1/companies/&lt;cnpj&gt;/&lt;dataset&gt;?limit=…</code>: as linhas do dataset ligadas ao CNPJ (até
            1.000 por chamada), com <code>has_more</code> quando houver mais.
          </li>
          <li>
            Essas respostas trazem <code>ETag</code>. Reenvie o valor em <code>If-None-Match</code> e, se nada mudou, a
            resposta é 304 e não consome a cota.
          </li>
        </ul>
        <CodeBlock
          label="Resultados de um fornecedor"
          code={`curl -sS "${publicApiUrl}/v1/companies/00000000000191/awards?limit=100" \\\n  -H "${auth}"`}
        />
      </section>

      <section aria-labelledby="planos">
        <h2 id="planos">Planos e limites</h2>
        <p>
          Cada conta tem um plano. O plano define quantas requisições por segundo a chave pode fazer (com uma reserva
          para picos) e quantos registros a conta pode receber por mês. Registros contam pelas linhas entregues; quando
          a cota está perto do fim, a página encolhe para o que resta.
        </p>
        <div className="data-table">
          <table>
            <caption>Valores atuais. Os da sua conta estão em /v1/me.</caption>
            <thead>
              <tr>
                <th scope="col">Plano</th>
                <th scope="col">Requisições por segundo</th>
                <th scope="col">Pico</th>
                <th scope="col">Registros por mês</th>
              </tr>
            </thead>
            <tbody>
              {PLANS.map((plan) => (
                <tr key={plan.name}>
                  <th scope="row">{plan.name}</th>
                  <td>{plan.rate}</td>
                  <td>{plan.burst}</td>
                  <td>{plan.records}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <p>
          Um dataset com plano mínimo acima do seu responde 403. O plano mínimo de cada dataset está em{" "}
          <Link href="/datasets">Datasets</Link>.
        </p>
      </section>

      <section aria-labelledby="mcp">
        <h2 id="mcp">Conectar via MCP</h2>
        <p>
          O Foz Data tem um servidor MCP (Model Context Protocol), para que um assistente de IA consulte os dados por
          você. Ele usa o transporte Streamable HTTP e aceita só a chave da API no cabeçalho{" "}
          <code>Authorization: Bearer</code>; não há login por OAuth.
        </p>
        <CodeBlock label="URL do servidor MCP" code={mcpUrl(publicApiUrl)} />

        <h3>Claude Code</h3>
        <p>
          Salve este conteúdo em <code>.mcp.json</code>, na raiz do projeto. O arquivo guarda só o nome da variável:
          defina <code>FOZ_API_KEY</code> no terminal antes de abrir o Claude Code, aprove o servidor quando ele
          perguntar e confira a conexão com <code>/mcp</code>.
        </p>
        <CodeBlock label=".mcp.json" code={claudeCodeConfig(publicApiUrl)} />

        <h3>claude.ai</h3>
        <p>
          O claude.ai não lê variáveis de ambiente: a chave é digitada no conector e fica guardada no Claude. Os nomes
          abaixo aparecem em inglês e podem variar conforme a versão da tela.
        </p>
        <ol>
          <li>
            Abra <a href="https://claude.ai/customize/connectors">claude.ai/customize/connectors</a> e escolha{" "}
            <strong>Add</strong> e <strong>Add custom connector</strong>. Nos planos Team e Enterprise, um Owner adiciona
            o conector em <strong>Organization settings &gt; Connectors</strong>.
          </li>
          <li>Informe a URL do servidor MCP, acima, e um nome.</li>
          <li>
            Se a tela oferecer <strong>API key</strong>, escolha essa opção, cole a chave e, em <strong>Send as</strong>,
            escolha <strong>Authorization: Bearer</strong>. Se não oferecer, escolha <strong>No sign-in</strong> e, em{" "}
            <strong>Request headers</strong> (pode estar dentro de <strong>Advanced</strong>), adicione o cabeçalho{" "}
            <code>authorization</code> com o valor <code>Bearer</code>, um espaço e a sua chave.
          </li>
          <li>
            Clique em <strong>Add</strong> e, se aparecer, em <strong>Connect</strong>.
          </li>
        </ol>
        <ul>
          <li>Não escolha OAuth: o servidor não oferece esse tipo de login.</li>
          <li>
            O Claude acessa o servidor pela internet, a partir da infraestrutura da Anthropic, então a URL precisa ser
            pública.
          </li>
          <li>
            Nos planos Team e Enterprise, todos na organização usam a mesma chave e dividem os limites e a cota dela.
          </li>
          <li>Para trocar a chave, remova o conector e adicione de novo.</li>
        </ul>

        <h3>Cursor (agora Grok Build)</h3>
        <p>
          Salve este conteúdo em <code>.cursor/mcp.json</code>, no projeto, ou em <code>~/.cursor/mcp.json</code>, para
          todos os projetos. Defina <code>FOZ_API_KEY</code> no ambiente em que o editor é aberto.
        </p>
        <CodeBlock label=".cursor/mcp.json" code={cursorConfig(publicApiUrl)} />
        <p>
          Algumas versões não leem, na janela de agentes (Agents Window), variáveis cujo nome termina em{" "}
          <code>_KEY</code>. Se a conexão responder 401, atualize o editor ou copie a chave para uma variável com outro
          nome, como <code>FOZ_MCP_AUTH</code>, e use esse nome no arquivo.
        </p>

        <h3>Ferramentas</h3>
        <ul>
          {MCP_TOOLS.map((tool) => (
            <li key={tool.name}>
              <code>{tool.name}</code>: {tool.summary}
            </li>
          ))}
        </ul>
        <p>
          As chamadas usam a mesma chave, os mesmos limites de requisições e a mesma cota de registros da API: cada linha
          devolvida conta na cota. Como <code>query_dataset</code> devolve no máximo {MCP_PAGE_LIMIT} linhas por chamada,
          use a <a href="#paginacao">API</a> para extrações grandes.
        </p>
      </section>

      <section aria-labelledby="erros">
        <h2 id="erros">Erros</h2>
        <p>
          Os erros seguem a RFC 9457: corpo <code>application/problem+json</code> com <code>type</code>,{" "}
          <code>title</code>, <code>status</code> e <code>detail</code>. Use o final de <code>type</code> para tratar
          cada caso; o texto de <code>detail</code> é em inglês e pode mudar.
        </p>
        <div className="data-table">
          <table>
            <caption>Códigos de erro</caption>
            <thead>
              <tr>
                <th scope="col">Status</th>
                <th scope="col">type</th>
                <th scope="col">Quando acontece</th>
              </tr>
            </thead>
            <tbody>
              {ERRORS.map((error) => (
                <tr key={error.type}>
                  <th scope="row">{error.status}</th>
                  <td>
                    <code>{error.type}</code>
                  </td>
                  <td>{error.meaning}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <section aria-labelledby="openapi">
        <h2 id="openapi">OpenAPI</h2>
        <p>
          A especificação completa, com todas as rotas, parâmetros e esquemas de resposta, está em{" "}
          <a href={apiDocsUrl}>{apiDocsUrl}</a>. Ela também exige a chave:
        </p>
        <CodeBlock label="Especificação OpenAPI" code={`curl -sS "${apiDocsUrl}" \\\n  -H "${auth}"`} />
      </section>
    </main>
  );
}
