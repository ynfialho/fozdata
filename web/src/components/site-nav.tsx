"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import type { ReactNode } from "react";

const ICON_PATHS: Record<string, ReactNode> = {
  home: <path d="M4 10.5 12 4l8 6.5V20h-5.5v-5.5h-5V20H4z" />,
  datasets: (
    <>
      <rect x="4" y="4.5" width="16" height="4" rx="1" />
      <rect x="4" y="10" width="16" height="4" rx="1" />
      <rect x="4" y="15.5" width="16" height="4" rx="1" />
    </>
  ),
  key: (
    <>
      <circle cx="7.5" cy="12" r="3.5" fill="none" stroke="currentColor" strokeWidth="2" />
      <path d="M11 11h10v2h-2v3h-2v-3h-6z" />
    </>
  ),
};

const DESTINATIONS = [
  { href: "/", label: "Início", icon: "home" },
  { href: "/datasets", label: "Datasets", icon: "datasets" },
  { href: "/acesso", label: "Acesso à API", icon: "key" },
];

const HIDDEN_ON = new Set(["/entrar"]);

function isCurrent(pathname: string, href: string): boolean {
  return href === "/" ? pathname === "/" : pathname === href || pathname.startsWith(`${href}/`);
}

function Icon({ name }: { name: string }) {
  return (
    <svg className="icon" viewBox="0 0 24 24" aria-hidden="true" focusable="false">
      {ICON_PATHS[name]}
    </svg>
  );
}

export function SiteNav() {
  const pathname = usePathname();
  if (HIDDEN_ON.has(pathname)) {
    return (
      <header className="top-app-bar">
        <div className="top-app-bar__row">
          <span className="brand">Lumescope</span>
        </div>
      </header>
    );
  }
  return (
    <>
      <header className="top-app-bar">
        <div className="top-app-bar__row">
          <Link className="brand" href="/">
            Lumescope
          </Link>
          <form className="search-bar" action="/" method="get" role="search" aria-label="Buscar por CNPJ">
            <svg className="icon search-bar__icon" viewBox="0 0 24 24" aria-hidden="true" focusable="false">
              <path d="M10.5 4a6.5 6.5 0 0 1 5.2 10.4l4.4 4.4-1.4 1.4-4.4-4.4A6.5 6.5 0 1 1 10.5 4Zm0 2a4.5 4.5 0 1 0 0 9 4.5 4.5 0 0 0 0-9Z" />
            </svg>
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
            <button type="submit" className="button button--tonal">
              Buscar
            </button>
          </form>
          <form className="logout" action="/sair" method="post">
            <button type="submit" className="button button--outlined">
              Sair
            </button>
          </form>
        </div>
      </header>
      <nav aria-label="Principal" className="navigation">
        {DESTINATIONS.map((item) => {
          const current = isCurrent(pathname, item.href);
          return (
            <Link
              key={item.href}
              href={item.href}
              className="navigation__item"
              aria-current={current ? "page" : undefined}
            >
              <span className="navigation__indicator">
                <Icon name={item.icon} />
              </span>
              <span className="navigation__label">{item.label}</span>
            </Link>
          );
        })}
      </nav>
    </>
  );
}
