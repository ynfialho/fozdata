import type { Metadata } from "next";
import Link from "next/link";

import { visibleDatasets } from "./catalog";
import { Chip } from "@/components/chip";
import { PLAN_LABELS, SOURCE_LABELS, copyOf } from "@/content/datasets";

export const dynamic = "force-dynamic";

export const metadata: Metadata = {
  title: "Datasets | Lumescope",
};

export default async function DatasetsPage() {
  const { datasets, showSanctions } = await visibleDatasets();
  return (
    <main>
      <h1>Datasets</h1>
      <p className="lead">
        Cada dataset é uma tabela com chave primária, filtros e campos fixos, servida pela API em páginas ordenadas por
        atualização. Escolha um para ver os campos e exemplos de chamada.
      </p>
      <ul className="cards">
        {datasets.map((dataset) => {
          const copy = copyOf(dataset.name, showSanctions);
          return (
            <li key={dataset.name} className="card">
              <h2>
                <Link href={`/datasets/${dataset.name}`}>{copy?.title ?? dataset.name}</Link>
              </h2>
              <p>
                <code>{dataset.name}</code>
              </p>
              <p>{copy?.summary ?? "Sem descrição."}</p>
              <div className="chips card__chips" aria-label="Plano mínimo e fontes">
                <Chip tone="secondary">{`Plano mínimo: ${PLAN_LABELS[dataset.min_plan] ?? dataset.min_plan}`}</Chip>
                {dataset.sources.map((source) => (
                  <Chip key={source}>{SOURCE_LABELS[source] ?? source}</Chip>
                ))}
                {dataset.available ? null : <Chip>ainda sem dados</Chip>}
              </div>
            </li>
          );
        })}
      </ul>
    </main>
  );
}
