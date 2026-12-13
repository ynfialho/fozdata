import { readFileSync } from "node:fs";

import { Contrast, Hct, argbFromHex } from "@material/material-color-utilities";
import { describe, expect, it } from "vitest";

import { colorRoles, tokensCss } from "./m3-theme";

const TEXT_PAIRS: readonly (readonly [string, string])[] = [
  ["on-surface", "surface"],
  ["on-surface", "surface-container-lowest"],
  ["on-surface", "surface-container-low"],
  ["on-surface", "surface-container"],
  ["on-surface", "surface-container-high"],
  ["on-surface", "surface-container-highest"],
  ["on-surface-variant", "surface"],
  ["on-surface-variant", "surface-container-lowest"],
  ["on-surface-variant", "surface-container-low"],
  ["on-surface-variant", "surface-container"],
  ["on-surface-variant", "surface-container-high"],
  ["primary", "surface"],
  ["primary", "surface-container-lowest"],
  ["primary", "surface-container-low"],
  ["on-primary", "primary"],
  ["on-primary-container", "primary-container"],
  ["on-secondary-container", "secondary-container"],
  ["on-tertiary-container", "tertiary-container"],
  ["on-error-container", "error-container"],
  ["inverse-on-surface", "inverse-surface"],
];

function contrast(foreground: string, background: string): number {
  return Contrast.ratioOfTones(Hct.fromInt(argbFromHex(foreground)).tone, Hct.fromInt(argbFromHex(background)).tone);
}

describe("M3 theme", () => {
  it("matches the committed tokens file", () => {
    const committed = readFileSync(new URL("./m3-tokens.css", import.meta.url), "utf8");
    expect(committed).toBe(tokensCss());
  });

  it("keeps every text pair the portal uses at WCAG AA", () => {
    const roles = colorRoles();
    const failing = TEXT_PAIRS.filter(([text, background]) => {
      const foreground = roles[text];
      const behind = roles[background];
      return foreground === undefined || behind === undefined || contrast(foreground, behind) < 4.5;
    });
    expect(failing).toEqual([]);
  });
});
