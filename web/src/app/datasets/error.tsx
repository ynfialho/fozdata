"use client";

export default function CatalogError({ reset }: { error: Error; reset: () => void }) {
  return (
    <main>
      <h1>Catálogo indisponível</h1>
      <p className="notice notice--error" role="alert">
        Não foi possível ler o catálogo de datasets da API agora. Tente de novo em alguns instantes.
      </p>
      <button
        type="button"
        className="button button--filled"
        onClick={() => {
          reset();
        }}
      >
        Tentar de novo
      </button>
    </main>
  );
}
