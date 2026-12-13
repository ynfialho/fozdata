import type { Metadata } from "next";

import { login } from "./actions";
import { Logo } from "@/components/logo";
import { safeNext } from "@/lib/auth";

export const dynamic = "force-dynamic";

export const metadata: Metadata = {
  title: "Entrar | Lumescope",
  robots: { index: false, follow: false },
};

const MESSAGES: Record<string, string> = {
  credenciais: "Usuário ou senha inválidos.",
  tentativas: "Muitas tentativas. Aguarde um minuto e tente de novo.",
};

function single(value: string | string[] | undefined): string | undefined {
  return Array.isArray(value) ? value[0] : value;
}

export default async function LoginPage({
  searchParams,
}: {
  searchParams: Promise<Record<string, string | string[] | undefined>>;
}) {
  const params = await searchParams;
  const next = safeNext(single(params["next"]));
  const message = MESSAGES[single(params["erro"]) ?? ""];
  return (
    <main>
      <div className="login-logo">
        <Logo size={56} linked={false} />
      </div>
      <h1>Entrar</h1>
      <p>O Lumescope é restrito. Entre com seu usuário e senha.</p>
      {message === undefined ? null : <p role="alert">{message}</p>}
      <form action={login}>
        <input type="hidden" name="next" value={next} />
        <p>
          <label htmlFor="usuario">Usuário</label>
          <br />
          <input id="usuario" name="usuario" type="text" autoComplete="username" required />
        </p>
        <p>
          <label htmlFor="senha">Senha</label>
          <br />
          <input id="senha" name="senha" type="password" autoComplete="current-password" required />
        </p>
        <button type="submit">Entrar</button>
      </form>
    </main>
  );
}
