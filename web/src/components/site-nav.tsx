"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

const LINKS = [
  { href: "/", label: "Início" },
  { href: "/datasets", label: "Datasets" },
  { href: "/acesso", label: "Acesso à API" },
];

const HIDDEN_ON = new Set(["/entrar"]);

function isCurrent(pathname: string, href: string): boolean {
  return href === "/" ? pathname === "/" : pathname === href || pathname.startsWith(`${href}/`);
}

export function SiteNav() {
  const pathname = usePathname();
  if (HIDDEN_ON.has(pathname)) {
    return (
      <header className="site-header">
        <div className="site-header__inner">
          <span className="brand">Lumescope</span>
        </div>
      </header>
    );
  }
  return (
    <header className="site-header">
      <div className="site-header__inner">
        <Link className="brand" href="/">
          Lumescope
        </Link>
        <nav aria-label="Principal" className="site-nav">
          {LINKS.map((link) => (
            <Link key={link.href} href={link.href} aria-current={isCurrent(pathname, link.href) ? "page" : undefined}>
              {link.label}
            </Link>
          ))}
        </nav>
        <form className="cnpj-search" action="/" method="get" role="search" aria-label="Buscar por CNPJ">
          <label className="visually-hidden" htmlFor="busca-cnpj">
            CNPJ
          </label>
          <input id="busca-cnpj" name="cnpj" type="search" inputMode="numeric" placeholder="CNPJ" autoComplete="off" required />
          <label className="visually-hidden" htmlFor="busca-papel">
            Papel
          </label>
          <select id="busca-papel" name="papel" defaultValue="fornecedor">
            <option value="fornecedor">Fornecedor</option>
            <option value="orgao">Órgão</option>
          </select>
          <button type="submit">Buscar</button>
        </form>
        <form className="logout" action="/sair" method="post">
          <button type="submit" className="button-quiet">
            Sair
          </button>
        </form>
      </div>
    </header>
  );
}
