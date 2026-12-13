import { describe, expect, it } from "vitest";

import type { Catalog } from "@/lib/api";

import fixture from "./catalog.fixture.json";
import {
  DATASETS,
  PLAN_LABELS,
  SOURCE_LABELS,
  SYNC_FIELDS,
  TYPE_LABELS,
  copyOf,
  fieldDescription,
  visibleCatalog,
} from "./datasets";

const catalog: Catalog = fixture as Catalog;

describe("dataset descriptions", () => {
  it("describe every dataset of the catalog", () => {
    const missing = catalog.data.map((dataset) => dataset.name).filter((name) => !(name in DATASETS));
    expect(missing).toEqual([]);
  });

  it("describe every field of every dataset", () => {
    const missing = catalog.data.flatMap((dataset) =>
      dataset.fields
        .filter((field) => !(field.name in (DATASETS[dataset.name]?.fields ?? {})))
        .map((field) => `${dataset.name}.${field.name}`),
    );
    expect(missing).toEqual([]);
  });

  it("describe every sync field", () => {
    const missing = catalog.data.flatMap((dataset) =>
      dataset.sync_fields.filter((field) => !(field.name in SYNC_FIELDS)).map((field) => `${dataset.name}.${field.name}`),
    );
    expect(missing).toEqual([]);
  });

  it("describe nothing the catalog does not have", () => {
    const known = new Set(catalog.data.flatMap((dataset) => dataset.fields.map((field) => `${dataset.name}.${field.name}`)));
    const names = new Set(catalog.data.map((dataset) => dataset.name));
    const stale = Object.entries(DATASETS).flatMap(([name, copy]) =>
      names.has(name)
        ? Object.keys(copy.fields).filter((field) => !known.has(`${name}.${field}`)).map((field) => `${name}.${field}`)
        : [name],
    );
    expect(stale).toEqual([]);
  });

  it("label every plan, source and type the catalog uses", () => {
    for (const dataset of catalog.data) {
      expect(PLAN_LABELS[dataset.min_plan]).toBeDefined();
      for (const source of dataset.sources) {
        expect(SOURCE_LABELS[source]).toBeDefined();
      }
      for (const field of [...dataset.fields, ...dataset.sync_fields]) {
        expect(field.type === null || field.type in TYPE_LABELS).toBe(true);
      }
    }
  });

  it("falls back for a field nobody described", () => {
    expect(fieldDescription("awards", "unknown_column")).toBe("Sem descrição.");
    expect(fieldDescription("awards", "row_id")).toBe(SYNC_FIELDS["row_id"]);
  });

  it("hide sanctions, their source and their mention when the flag is off", () => {
    const hidden = visibleCatalog(catalog.data, false);
    expect(hidden.map((dataset) => dataset.name)).not.toContain("sanctions");
    expect(hidden.flatMap((dataset) => dataset.sources)).not.toContain("cgu_sanctions");
    expect(hidden.flatMap((dataset) => [copyOf(dataset.name, false)?.summary, copyOf(dataset.name, false)?.description]).join(" ")).not.toMatch(/sanç/i);
    expect(visibleCatalog(catalog.data, true)).toBe(catalog.data);
    expect(copyOf("company", true)?.description).toMatch(/sanções/);
  });
});
