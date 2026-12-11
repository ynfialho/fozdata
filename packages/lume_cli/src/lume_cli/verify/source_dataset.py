"""The ``source_dataset`` executor: ingest, then audit the lake records.

After ``run`` succeeds, the records of the last complete run of every
partition the ingest asked for (the range of ``--since`` and ``--until``, on
the same clock as the ingest) are read from the lake and audited together. A
partition with no complete run fails the item.
"""

from lume_ingest.manifest import ManifestStore, read_files
from lume_ingest.runner import Runner

from lume_cli.ingest_options import IngestOptions
from lume_cli.verify.audit import RecordAudit
from lume_cli.verify.context import PASSED, Context, Outcome, failed
from lume_cli.verify.schema import INGEST, SourceDatasetItem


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
    options = IngestOptions(
        **{k: v for k, v in params.items() if k not in ("source", "dataset")}
    )
    first, last = options.first, options.last
    scope = f"{source.name}.{dataset.name} {first}..{last}"
    lake = context.lake_factory()
    clock = Runner(lake, options.runner_config(context.runner_config))
    today = clock.today(source, dataset, first, last)
    store = ManifestStore(lake)
    audit = RecordAudit(item.expect)
    incomplete: list[str] = []
    partitions = dataset.partitions(first, last, today)
    for partition in sorted(partitions, key=lambda p: p.key):
        manifest = store.latest(partition, dataset.schema_version)
        if manifest is None or manifest.last_complete is None:
            incomplete.append(partition.key)
            continue
        files = manifest.last_complete.files
        audit.add_all(read_files(lake, files, manifest.raw_format, dataset.parse))
    reasons = [f"partition {key} has no complete run ({scope})" for key in incomplete]
    reasons += audit.reasons(scope)
    if reasons:
        return failed(*reasons)
    return Outcome(PASSED)
