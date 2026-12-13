import "server-only";

import { getCatalog, type CatalogDataset } from "@/lib/api";
import { loadConfig } from "@/lib/config";

const SANCTIONS = "sanctions";

export async function visibleDatasets(): Promise<CatalogDataset[]> {
  const { showSanctions } = loadConfig();
  const catalog = await getCatalog();
  return catalog.data.filter((dataset) => showSanctions || dataset.name !== SANCTIONS);
}
