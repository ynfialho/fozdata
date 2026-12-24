"""``search_catalog``: the datasets of ``GET /v1/catalog`` that match a query.

A dataset matches when every word of the query appears, ignoring case, in its
name, field names, filters, sources or licence. An empty query returns every
dataset. The catalog comes from the same reader the REST route uses, so both
describe the same datasets, fields and routes.
"""

from collections.abc import Awaitable, Callable

from foz_api.core.catalog import Catalog, CatalogDataset
from foz_api.mcp.tools.arguments import ToolArguments

CatalogReader = Callable[[], Awaitable[Catalog]]
NAME = "search_catalog"
TITLE = "Search the dataset catalog"
DESCRIPTION = (
    "Find Foz Data datasets by words in their name, fields, filters, sources or "
    "licence. Returns each match with its primary key, entity keys, filters, "
    "typed fields, minimum plan, licence and REST routes. An empty query lists "
    "every dataset. Returns no rows."
)


class Arguments(ToolArguments):
    """The words to find; none lists every dataset."""

    query: str = ""


def searchable_text(dataset: CatalogDataset) -> str:
    """Return the lower-cased text a query is matched against."""
    parts = [
        dataset.name,
        *(field.name for field in dataset.fields),
        *dataset.filters,
        *dataset.sources,
        dataset.license,
    ]
    return " ".join(parts).lower()


def search(catalog: Catalog, query: str) -> Catalog:
    """Return the datasets of ``catalog`` that contain every word of ``query``."""
    words = query.lower().split()
    return Catalog(
        data=[
            dataset
            for dataset in catalog.data
            if all(word in searchable_text(dataset) for word in words)
        ]
    )


def search_catalog_tool(read: CatalogReader) -> Callable[[str], Awaitable[Catalog]]:
    """Return the ``search_catalog`` tool over a catalog reader."""

    async def search_catalog(query: str = "") -> Catalog:
        return search(await read(), query)

    return search_catalog
