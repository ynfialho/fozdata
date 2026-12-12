"""The ``source_dataset`` executor: ingest, then audit the lake records.

"Today" is fixed once, from the item's own flags (``--today``, the cassettes'
``recorded_on`` or the wall clock), and passed to the ingest as ``--today``,
so the ingest and the audit see the same day even across midnight. After the
ingest succeeds, the records of the last complete run of every partition of
the range on that day are read from the lake and audited together. A
partition with no complete run fails the item.

With ``live`` the item's recorded range and cassette flags are dropped: the
ingest runs against the real source over the last ``LIVE_LOOKBACK_DAYS`` days
up to today (closed days for daily sources, the current listing for snapshot
ones), and the record count only has to reach one across that window, since
the item's count describes its cassette and a single day can be legitimately
empty. An item with ``live: false`` is skipped.
"""

from datetime import timedelta

import click
from lume_ingest.manifest import ManifestStore, read_files
from lume_ingest.runner import config_today, wall_today

from lume_cli.ingest_options import IngestOptions
from lume_cli.verify.audit import RecordAudit
from lume_cli.verify.context import PASSED, Context, Outcome, failed, skipped
from lume_cli.verify.schema import INGEST, SourceDatasetItem

TODAY = "--today"
_VALUE_FLAGS = frozenset({"--since", "--until", "--today", "--cassette-dir"})
_BARE_FLAGS = frozenset({"--cassette"})
LIVE_MIN_RECORDS = 1
LIVE_LOOKBACK_DAYS = 7


def live_argv(argv: tuple[str, ...], context: Context) -> tuple[str, ...]:
    """Return ``argv`` aimed at the real source, over the live window."""
    source = context.registry.sources.get(argv[1])
    if source is None:
        msg = f"source {argv[1]!r} is not registered"
        raise click.ClickException(msg)
    today = wall_today(context.runner_config, source)
    kept: list[str] = []
    words = iter(argv)
    for word in words:
        flag = word.split("=", 1)[0]
        if flag in _VALUE_FLAGS:
            if "=" not in word:
                next(words, None)
        elif flag not in _BARE_FLAGS:
            kept.append(word)
    first = (today - timedelta(days=LIVE_LOOKBACK_DAYS)).isoformat()
    last = today.isoformat()
    return (*kept, "--since", first, "--until", last, TODAY, last)


def _pinned(argv: tuple[str, ...], context: Context) -> tuple[str, ...]:
    command = context.cli.commands[INGEST]
    params = command.make_context(INGEST, list(argv[1:])).params
    source = context.registry.sources.get(params["source"])
    found = (
        [d for d in source.datasets if d.name == params["dataset"]] if source else []
    )
    options = IngestOptions(
        **{k: v for k, v in params.items() if k not in ("source", "dataset")}
    )
    if source is None or not found or options.today is not None:
        return argv
    config = options.runner_config(context.runner_config)
    today = config_today(config, source, found[0], options.first, options.last)
    return (*argv, TODAY, today.isoformat())


def check(item: SourceDatasetItem, context: Context, *, live: bool = False) -> Outcome:
    """Fix today, run the item's ``lume ingest`` on it and audit the lake."""
    if live and not item.live:
        return skipped(f"live check disabled: {item.live_reason}")
    argv = item.argv
    try:
        argv = live_argv(argv, context) if live else argv
        argv = _pinned(argv, context)
    except click.ClickException as error:
        return failed(f"`lume {' '.join(argv)}`: {error.format_message()}")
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
    today = config_today(
        options.runner_config(context.runner_config), source, dataset, first, last
    )
    store = ManifestStore(lake)
    expect = item.expect
    if live:
        expect = expect.model_copy(update={"min_records": LIVE_MIN_RECORDS})
    audit = RecordAudit(expect)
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
