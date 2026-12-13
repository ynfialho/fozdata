import { writeFileSync } from "node:fs";

type Theme = typeof import("../src/styles/m3-theme");

const theme = (await import(new URL("../src/styles/m3-theme.ts", import.meta.url).href)) as Theme;

writeFileSync(new URL("../src/styles/m3-tokens.css", import.meta.url), theme.tokensCss());
