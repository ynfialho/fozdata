import type { Metadata } from "next";
import Link from "next/link";

import { visibleDatasets } from "./catalog";
import { PLAN_LABELS, SOURCE_LABELS, copyOf } from "@/content/datasets";

export const dynamic = "force-dynamic";

export const metadata: Metadata = {
  title: "Datasets | Lumescope",
};

export default async function DatasetsPage() {
  const datasets = await visibleDatasets();
  return (
    <main>
      <h1>Datasets</h1>
      <p className="lead">
        Cada dataset é uma tabela com chave primária, filtros e campos fixos, servida pela API em páginas ordenadas por
        atualização. Escolha um para ver os campos e exemplos de chamada.
      </p>
      <ul className="cards">
        {datasets.map((dataset) => {
          const copy = copyOf(dataset.name);
          return (
            <li key={dataset.name} className="card">
              <h2>
                <Link href={`/datasets/${dataset.name}`}>{copy?.title ?? dataset.name}</Link>
              </h2>
              <p>
                <code>{dataset.name}</code>
              </p>
              <p>{copy?.summary ?? "Sem descrição."}</p>
              <p className="meta">
                Fontes: {dataset.sources.map((source) => SOURCE_LABELS[source] ?? source).join("; ")}
                <br />
                Plano mínimo: {PLAN_LABELS[dataset.min_plan] ?? dataset.min_plan}
                {dataset.available ? "" : " · ainda sem dados"}
              </p>
            </li>
          );
        })}
      </ul>
    </main>
  );
}
