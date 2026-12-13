import type { Metadata } from "next";
import Link from "next/link";
import { redirect } from "next/navigation";

import { loadConfig } from "@/lib/config";
import { isCnpj } from "@/lib/format";

export const dynamic = "force-dynamic";

export const metadata: Metadata = {
  title: "Início | Lumescope",
};

const PATHS = new Map([
  ["fornecedor", "fornecedor"],
  ["orgao", "orgao"],
]);

function single(value: string | string[] | undefined): string | undefined {
  return Array.isArray(value) ? value[0] : value;
}

export default async function Home({
  searchParams,
}: {
  searchParams: Promise<Record<string, string | string[] | undefined>>;
}) {
  const params = await searchParams;
  const typed = single(params["cnpj"]);
  const digits = (typed ?? "").replace(/\D/g, "");
  if (typed !== undefined && isCnpj(digits)) {
    redirect(`/${PATHS.get(single(params["papel"]) ?? "") ?? "fornecedor"}/${digits}`);
  }
  const covered = loadConfig().showSanctions
    ? "contratações, itens, resultados, contratos, cadastro de empresas e sanções"
    : "contratações, itens, resultados, contratos e cadastro de empresas";
  return (
    <main>
      <header className="hero">
        <h1>Dados públicos de compras governamentais</h1>
        <p className="lead">
          O Lumescope reúne {covered} em datasets com o mesmo formato, prontos para sincronizar pela API.
        </p>
      </header>
      {typed !== undefined && (
        <p className="notice notice--error" role="alert">
          CNPJ inválido: informe os 14 dígitos, com ou sem pontuação.
        </p>
      )}
      <ul className="cards">
        <li className="card">
          <h2>
            <Link href="/datasets">Datasets</Link>
          </h2>
          <p>O que cada dataset contém, a descrição de cada campo, os filtros e exemplos de chamada.</p>
        </li>
        <li className="card">
          <h2>
            <Link href="/acesso">Acesso à API</Link>
          </h2>
          <p>Como obter uma chave, autenticar, paginar com o cursor, os limites de cada plano e os códigos de erro.</p>
        </li>
        <li className="card">
          <h2>Busca por CNPJ</h2>
          <p>
            Use a busca no topo da página para abrir o resumo de um fornecedor (o que vendeu) ou de um órgão (o que
            comprou).
          </p>
        </li>
      </ul>
    </main>
  );
}
