"""The ``source_dataset`` executor: ingest, then audit the lake records.

After ``run`` succeeds, the records of the last complete run of every
partition between ``--since`` and ``--until`` are read from the lake and
audited together. A partition with no complete run fails the item.
"""

import io
from collections.abc import Iterator
from datetime import datetime
from typing import Any

from lume_ingest.contract import Dataset
from lume_ingest.manifest import Lake, ManifestStore
from lume_ingest.runner import iter_ndjson_gzip

from lume_cli.verify.audit import RecordAudit
from lume_cli.verify.context import PASSED, Context, Outcome, failed
from lume_cli.verify.schema import INGEST, SourceDatasetItem


def _records(
    lake: Lake, dataset: Dataset, files: tuple[str, ...], raw_format: str
) -> Iterator[dict[str, Any]]:
    for key in files:
        data = lake.get_bytes(key)
        if raw_format == "file":
            yield from dataset.parse(io.BytesIO(data))
        else:
            yield from iter_ndjson_gzip(data)


def check(item: SourceDatasetItem, context: Context) -> Outcome:
    """Run the item's ``lume ingest`` and audit what it left in the lake."""
    argv = item.argv
    failure = context.run_all([argv])
    if failure is not None:
        return failure
    command = context.cli.commands[INGEST]
    params = command.make_context(INGEST, list(argv[1:])).params
    source = context.registry.sources[params["source"]]
    dataset = next(d for d in source.datasets if d.name == params["dataset"])
    since: datetime = params["since"]
    until: datetime | None = params["until"]
    first = since.date()
    last = first if until is None else until.date()
    scope = f"{source.name}.{dataset.name} {first}..{last}"
    lake = context.lake_factory()
    store = ManifestStore(lake)
    audit = RecordAudit(item.expect)
    incomplete: list[str] = []
    for partition in sorted(dataset.partitions(first, last), key=lambda p: p.key):
        manifest = store.latest(partition, dataset.schema_version)
        if manifest is None or manifest.last_complete is None:
            incomplete.append(partition.key)
            continue
        files = manifest.last_complete.files
        audit.add_all(_records(lake, dataset, files, manifest.raw_format))
    reasons = [f"partition {key} has no complete run ({scope})" for key in incomplete]
    reasons += audit.reasons(scope)
    if reasons:
        return failed(*reasons)
    return Outcome(PASSED)
