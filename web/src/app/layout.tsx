import type { Metadata, Viewport } from "next";
import type { ReactNode } from "react";

import { SiteNav } from "@/components/site-nav";
import "@/components/site.css";

export const metadata: Metadata = {
  title: "Lumescope",
  description: "Catálogo de dados públicos de compras governamentais e instruções de acesso à API.",
};

export const viewport: Viewport = {
  width: "device-width",
  initialScale: 1,
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="pt-BR">
      <body>
        <SiteNav />
        <div className="page">{children}</div>
        <footer className="site-footer">
          <p>Lumescope: dados públicos organizados para consulta pela API. Acesso restrito.</p>
        </footer>
      </body>
    </html>
  );
}
