import type { Metadata } from "next";
import Link from "next/link";
import { notFound } from "next/navigation";

import { visibleDatasets } from "../catalog";
import { curlExample, pythonExample, readRoutes } from "./examples";
import { Chip } from "@/components/chip";
import { CodeBlock } from "@/components/code-block";
import { FieldTable } from "@/components/field-table";
import { PLAN_LABELS, SOURCE_LABELS, copyOf, fieldDescription } from "@/content/datasets";
import type { CatalogDataset } from "@/lib/api";
import { loadConfig } from "@/lib/config";

export const dynamic = "force-dynamic";

interface Props {
  params: Promise<{ name: string }>;
}

async function findDataset(name: string): Promise<{ dataset: CatalogDataset | undefined; showSanctions: boolean }> {
  const { datasets, showSanctions } = await visibleDatasets();
  return { dataset: datasets.find((dataset) => dataset.name === name), showSanctions };
}

export async function generateMetadata({ params }: Props): Promise<Metadata> {
  const { name } = await params;
  const { dataset } = await findDataset(name);
  if (dataset === undefined) {
    return { title: "Dataset não encontrado | Lumescope" };
  }
  return { title: `${copyOf(name)?.title ?? name} (${name}) | Lumescope` };
}

function codeList(names: string[]) {
  return names.map((name, index) => (
    <span key={name}>
      {index > 0 ? ", " : ""}
      <code>{name}</code>
    </span>
  ));
}

export default async function DatasetPage({ params }: Props) {
  const { name } = await params;
  const { dataset, showSanctions } = await findDataset(name);
  if (dataset === undefined) {
    notFound();
  }
  const { publicApiUrl } = loadConfig();
  const copy = copyOf(name, showSanctions);
  const primary = new Set(dataset.primary_key);
  const filters = new Set(dataset.filters);
  const routes = readRoutes(dataset.routes);
  const fieldRows = dataset.fields.map((field) => ({
    name: field.name,
    type: field.type,
    description: fieldDescription(name, field.name),
    tags: [...(primary.has(field.name) ? ["chave"] : []), ...(filters.has(field.name) ? ["filtro"] : [])],
  }));
  const syncRows = dataset.sync_fields.map((field) => ({
    name: field.name,
    type: field.type,
    description: fieldDescription(name, field.name),
  }));
  const example = dataset.filters.find((filter) => filter.endsWith("_at")) ?? dataset.filters[0];
  return (
    <main>
      <p className="eyebrow">
        <Link href="/datasets">Datasets</Link> / <code>{name}</code>
      </p>
      <h1>{copy?.title ?? name}</h1>
      <p className="lead">{copy?.description ?? "Sem descrição."}</p>
      {!dataset.available && (
        <p className="notice">Este dataset ainda não tem dados carregados; os tipos dos campos aparecem quando a tabela existir.</p>
      )}

      <ul className="toc" aria-label="Nesta página">
        <li>
          <a href="#resumo">Resumo</a>
        </li>
        <li>
          <a href="#campos">Campos</a>
        </li>
        <li>
          <a href="#filtros">Filtros</a>
        </li>
        <li>
          <a href="#exemplos">Exemplos de chamada</a>
        </li>
        <li>
          <a href="#licenca">Licença e atribuição</a>
        </li>
      </ul>

      <section aria-labelledby="resumo">
        <h2 id="resumo">Resumo</h2>
        <dl className="facts">
          <dt>Nome na API</dt>
          <dd>
            <code>{name}</code>
          </dd>
          <dt>Chave primária</dt>
          <dd>{codeList(dataset.primary_key)}</dd>
          <dt>Ligado a CNPJ por</dt>
          <dd>{dataset.entity_keys.length === 0 ? "nenhum campo" : codeList(dataset.entity_keys.map((key) => key.column))}</dd>
          <dt>Plano mínimo</dt>
          <dd>
            <Chip tone="secondary">{PLAN_LABELS[dataset.min_plan] ?? dataset.min_plan}</Chip>
          </dd>
          <dt>Fontes</dt>
          <dd className="chips">
            {dataset.sources.map((source) => (
              <Chip key={source}>{SOURCE_LABELS[source] ?? source}</Chip>
            ))}
          </dd>
          <dt>Rotas</dt>
          <dd>
            {routes.map((route) => (
              <span key={route} className="route">
                <code>GET {route}</code>
                <br />
              </span>
            ))}
          </dd>
        </dl>
      </section>

      <section aria-labelledby="campos">
        <h2 id="campos">Campos</h2>
        <p>
          Valores numéricos com casas decimais, datas e horários chegam como texto para não perder precisão; datas e
          horários seguem a ISO 8601. Um campo sem valor chega como <code>null</code>.
        </p>
        <FieldTable caption={`Campos de ${name}`} rows={fieldRows} />
        <h3>Campos de sincronização</h3>
        <p>
          Presentes só na rota <code>/v1/datasets/{name}</code>, ao lado dos campos acima.
        </p>
        <FieldTable caption="Campos de sincronização" rows={syncRows} />
      </section>

      <section aria-labelledby="filtros">
        <h2 id="filtros">Filtros</h2>
        {dataset.filters.length === 0 ? (
          <p>Este dataset não tem filtros.</p>
        ) : (
          <>
            <p>Filtre pela igualdade de um campo ou por um intervalo com os sufixos <code>__gte</code> (a partir de) e <code>__lte</code> (até):</p>
            <ul>
              {dataset.filters.map((filter) => (
                <li key={filter}>
                  <code>{filter}</code>, <code>{filter}__gte</code>, <code>{filter}__lte</code>
                </li>
              ))}
            </ul>
            {example !== undefined && (
              <p>
                Por exemplo, <code>?{example}__gte=…&amp;{example}__lte=…</code>. Qualquer outro parâmetro é recusado com
                o código 422.
              </p>
            )}
          </>
        )}
      </section>

      <section aria-labelledby="exemplos">
        <h2 id="exemplos">Exemplos de chamada</h2>
        <p>
          A rota de sincronização devolve as linhas em ordem de <code>updated_at</code> e <code>row_id</code>. Cada
          resposta traz <code>next_cursor</code> e <code>has_more</code>: repita a chamada com{" "}
          <code>cursor=&lt;next_cursor&gt;</code> enquanto <code>has_more</code> for verdadeiro. Defina a variável de
          ambiente <code>LUME_API_KEY</code> com a sua chave. Veja <Link href="/acesso">Acesso à API</Link> para limites e
          erros.
        </p>
        <CodeBlock label="curl" code={curlExample(publicApiUrl, name, dataset.filters)} />
        <CodeBlock label="Python (requests)" code={pythonExample(publicApiUrl, name, dataset.filters)} />
      </section>

      <section aria-labelledby="licenca">
        <h2 id="licenca">Licença e atribuição</h2>
        <dl className="facts">
          <dt>Atribuição</dt>
          <dd>{dataset.attribution}</dd>
          <dt>Licença (texto do registro)</dt>
          <dd>{dataset.license}</dd>
          <dt>Redistribuição</dt>
          <dd>
            {dataset.redistributable
              ? "Permitida, com a atribuição acima."
              : "Não marcada como redistribuível: a licença da fonte ainda não foi confirmada."}
          </dd>
        </dl>
      </section>
    </main>
  );
}
