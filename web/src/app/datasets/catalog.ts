import "server-only";

import { visibleCatalog } from "@/content/datasets";
import { getCatalog, type CatalogDataset } from "@/lib/api";
import { loadConfig } from "@/lib/config";

export async function visibleDatasets(): Promise<{ datasets: CatalogDataset[]; showSanctions: boolean }> {
  const { showSanctions } = loadConfig();
  const catalog = await getCatalog();
  return { datasets: visibleCatalog(catalog.data, showSanctions), showSanctions };
}
