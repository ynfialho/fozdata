import type { Profile, Role } from "@/lib/profile";
import { ROLES, headline } from "@/lib/profile";
import { date, maskCnpj, money } from "@/lib/format";

const PARTIAL_TOTAL = " Valores parciais: há mais resultados do que os exibidos.";
const PARTIAL_LIST =
  " Há mais resultados do que os exibidos: a contagem e a lista podem estar incompletas.";

function footnote(role: Role, profile: Profile): string {
  if (profile.totalPartial) {
    return PARTIAL_TOTAL;
  }
  return role === "supplier" && profile.partial ? PARTIAL_LIST : "";
}

export function ProfileView({ role, profile }: { role: Role; profile: Profile }) {
  const copy = ROLES[role];
  const { summary } = profile;
  return (
    <main>
      <article>
        <header>
          <p>{role === "supplier" ? "Fornecedor" : "Órgão comprador"}</p>
          <h1>{headline(role, profile)}</h1>
          <p>
            CNPJ {maskCnpj(profile.cnpj)}
            {profile.company.legal_name !== null ? ` · ${profile.company.legal_name}` : ""}
            {profile.company.uf !== null ? ` · ${profile.company.uf}` : ""}
          </p>
        </header>

        <section aria-labelledby="resumo">
          <h2 id="resumo">Resumo</h2>
          <dl>
            <dt>{copy.totalLabel}</dt>
            <dd>
              {profile.totalPartial ? "mais de " : ""}
              {money(summary.total)}
            </dd>
            <dt>{copy.counterpartLabel}</dt>
            <dd>
              {role === "supplier" && profile.partial ? "pelo menos " : ""}
              {summary.counterparties}
            </dd>
          </dl>
        </section>

        <section aria-labelledby="resultados">
          <h2 id="resultados">Últimos 10 resultados</h2>
          {summary.recent.length === 0 ? (
            <p>Nenhum resultado registrado.</p>
          ) : (
            <table>
              <thead>
                <tr>
                  <th scope="col">Data</th>
                  <th scope="col">Descrição</th>
                  <th scope="col">{role === "supplier" ? "Órgão" : "Fornecedor"}</th>
                  <th scope="col">Valor</th>
                </tr>
              </thead>
              <tbody>
                {summary.recent.map((award) => {
                  const other = award[copy.counterpartKey];
                  return (
                    <tr key={`${award.procurement_id}-${String(award.item_no)}-${award.supplier_cnpj}`}>
                      <td>{date(award.awarded_at)}</td>
                      <td>{award.description ?? "Sem descrição"}</td>
                      <td>
                        <a href={`/${copy.counterpartPath}/${other}`}>{maskCnpj(other)}</a>
                      </td>
                      <td>{award.total_value === null ? "n/d" : money(Number(award.total_value))}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          )}
        </section>

        {profile.sanctions !== null && (
          <section aria-labelledby="sancoes">
            <h2 id="sancoes">Sanções</h2>
            {profile.sanctions.length === 0 ? (
              <p>Nenhuma sanção registrada no CEIS ou no CNEP.</p>
            ) : (
              <ul>
                {profile.sanctions.map((sanction) => (
                  <li key={sanction.sanction_id}>
                    {sanction.sanction_list ?? "Cadastro"}: {sanction.sanction_type ?? "sanção"}
                    {sanction.sanctioning_body !== null ? `, ${sanction.sanctioning_body}` : ""}
                    {` (${date(sanction.starts_at)} a ${sanction.ends_at === null ? "sem fim" : date(sanction.ends_at)})`}
                  </li>
                ))}
              </ul>
            )}
          </section>
        )}

        <nav aria-label="Próximos passos">
          {profile.alertsUrl !== null && (
            <>
              <a href={`${profile.alertsUrl}${profile.alertsUrl.includes("?") ? "&" : "?"}cnpj=${profile.cnpj}`}>
                Receber alertas deste CNPJ
              </a>
              {" · "}
            </>
          )}
          <a href="/acesso">Consultar estes dados pela API</a>
        </nav>

        <footer>
          <p>
            Fonte: Portal Nacional de Contratações Públicas (PNCP) e Receita Federal do Brasil.
            Atualizado diariamente.
            {footnote(role, profile)}
          </p>
        </footer>
      </article>
    </main>
  );
}
