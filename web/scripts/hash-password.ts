import { stdin, stdout, stderr, exit } from "node:process";

type Auth = typeof import("../src/lib/auth");

const auth = (await import(new URL("../src/lib/auth.ts", import.meta.url).href)) as Auth;

let input = "";
for await (const chunk of stdin) {
  input += String(chunk);
}
const password = input.replace(/\r?\n$/, "");
if (password === "") {
  stderr.write("usage: printf '%s' \"$PASSWORD\" | pnpm -C web hash-password\n");
  exit(2);
}
stdout.write(`${await auth.hashPassword(password)}\n`);
