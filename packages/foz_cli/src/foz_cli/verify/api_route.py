"""The ``api_route`` executor: call a route and check status, time and records.

The request runs against the repository's own API (see ``local_api``), with
the item's JSON ``body`` and ``headers``. With
``schema: <dataset>`` every record of the reply's ``data`` (or the reply
itself, for a single record) must carry all the dataset's registry fields and
nothing outside them besides the sync columns; ``min_records`` is the least
number of records in ``data``.
"""

import json
from typing import Any, cast

from foz_datasets.registry import SYNC_COLUMNS, DatasetSpec, load_registry

from foz_cli.verify.context import PASSED, ApiReply, Context, Outcome, failed
from foz_cli.verify.schema import ApiRouteItem

MS = 1000


def records_of(body: Any) -> list[dict[str, Any]] | None:
    """Return the records of a reply, or None if ``data`` is not a list.

    A reply with a ``data`` list holds those records; any other JSON object is
    one record.
    """
    if not isinstance(body, dict):
        return []
    document = cast("dict[str, Any]", body)
    if "data" not in document:
        return [document]
    data = document["data"]
    if not isinstance(data, list):
        return None
    return [r for r in cast("list[Any]", data) if isinstance(r, dict)]


def schema_problems(spec: DatasetSpec, records: list[dict[str, Any]]) -> list[str]:
    """Return what is wrong with records measured against a dataset's fields."""
    allowed = {*spec.fields, *SYNC_COLUMNS}
    problems: list[str] = []
    for position, record in enumerate(records):
        missing = sorted(set(spec.fields) - record.keys())
        extra = sorted(record.keys() - allowed)
        if missing:
            problems.append(f"record {position} lacks {', '.join(missing)}")
        if extra:
            problems.append(
                f"record {position} has fields outside {spec.name}: {extra}"
            )
    return problems[:5]


def _reply(item: ApiRouteItem, context: Context) -> ApiReply:
    method, _, target = item.request.partition(" ")
    body = b"" if item.body is None else json.dumps(item.body).encode()
    headers = dict(item.headers)
    if item.body is not None:
        headers.setdefault("Content-Type", "application/json")
    with context.api() as client:
        return client.request(method, target, body, headers)


def check(item: ApiRouteItem, context: Context) -> Outcome:
    """Send the item's request and compare the reply with its expectations."""
    reply = _reply(item, context)
    expect = item.expect
    reasons: list[str] = []
    if reply.status != expect.status:
        reasons.append(f"status {reply.status}, expected {expect.status}")
    elapsed = reply.seconds * MS
    if expect.max_ms is not None and elapsed > expect.max_ms:
        reasons.append(f"took {elapsed:.0f} ms, over {expect.max_ms} ms")
    text = reply.body.decode(errors="replace")
    reasons.extend(
        f"reply lacks {needle!r}" for needle in expect.contains if needle not in text
    )
    if reply.status == expect.status and (
        expect.response_schema or expect.min_records is not None
    ):
        try:
            document = json.loads(reply.body)
        except ValueError:
            return failed(
                *reasons, "reply is not JSON", output=reply.body[:300].decode()
            )
        records = records_of(document)
        if records is None:
            return failed(*reasons, "data is not a list")
        if expect.min_records is not None and len(records) < expect.min_records:
            reasons.append(
                f"{len(records)} records, expected at least {expect.min_records}"
            )
        if expect.response_schema:
            spec = load_registry().get(expect.response_schema)
            if not records:
                reasons.append(f"no records to check against {spec.name}")
            reasons.extend(schema_problems(spec, records))
    if reasons:
        return failed(*reasons, output=text[:300])
    return Outcome(PASSED)
