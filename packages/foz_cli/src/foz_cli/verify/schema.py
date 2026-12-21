"""The schema of feature map items, as written in ``features/*.yaml``.

Every model forbids unknown keys, so a typo in an expectation is an error at
load time instead of a check that silently never runs.

``source_dataset`` and ``bronze_table`` share one expectation schema:

- ``min_records``: the least number of records (lake) or rows (bronze).
- ``unique``: each entry is a field name, unique on its own, or a list of
  field names, unique together.
- ``not_null``: fields that must be present and not null in every record.

``gold_table`` uses the same schema on the live rows (``deleted_at`` null)
of a registry dataset's Postgres table; its fields are column names.

A ``source_dataset`` item may set ``live: false`` with a ``live_reason`` to be
skipped by ``foz verify --live`` (for example a dump too big to download
nightly).

Fields are top-level keys of a record (lake) or of the ``payload`` column
(bronze).
"""

import re
import shlex
from typing import Annotated, Any, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

Name = Annotated[str, StringConstraints(min_length=1)]
KeySpec = Name | tuple[Name, ...]
INGEST = "ingest"
LOAD = "load"
TRANSFORM = "transform"
PUBLISH = "publish"
HISTORY = "history"
PRUNE = "prune"
GOLD_COMMANDS = frozenset({INGEST, LOAD, TRANSFORM, PUBLISH, HISTORY, PRUNE})
SOURCE_DATASET = "source_dataset"
BRONZE_TABLE = "bronze_table"
GOLD_TABLE = "gold_table"
API_ROUTE = "api_route"
PAGE = "page"
KINDS = (SOURCE_DATASET, BRONZE_TABLE, GOLD_TABLE, API_ROUTE, PAGE)
_ID = r"^[a-z0-9_]+(\.[a-z0-9_]+)*$"
_REQUEST = re.compile(r"^(GET|POST|PUT|PATCH|DELETE|HEAD) /\S*$")
_SNAKE = r"^[a-z][a-z0-9_]*$"
_COMMAND_WORDS = 2
_INGEST_WORDS = 3


def foz_argv(command: str, allowed: frozenset[str]) -> tuple[str, ...]:
    """Return the arguments after ``foz`` of a command line.

    Raises ValueError unless the command is ``foz <one of allowed> ...``.
    """
    try:
        words = shlex.split(command)
    except ValueError as error:
        msg = f"cannot split {command!r}: {error}"
        raise ValueError(msg) from error
    choices = " or ".join(f"'foz {name}'" for name in sorted(allowed))
    if len(words) < _COMMAND_WORDS or words[0] != "foz" or words[1] not in allowed:
        msg = f"must be a {choices} command, got {command!r}"
        raise ValueError(msg)
    return tuple(words[1:])


def unique_fields(spec: KeySpec) -> tuple[str, ...]:
    """Return the fields of one ``unique`` entry as a tuple."""
    return (spec,) if isinstance(spec, str) else spec


class _Strict(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class RecordExpect(_Strict):
    """What the records of a dataset must satisfy."""

    min_records: int = Field(default=1, ge=0)
    unique: tuple[KeySpec, ...] = ()
    not_null: tuple[Name, ...] = ()

    @field_validator("unique")
    @classmethod
    def _no_empty_key(cls, value: tuple[KeySpec, ...]) -> tuple[KeySpec, ...]:
        if any(not unique_fields(spec) for spec in value):
            msg = "a unique key needs at least one field"
            raise ValueError(msg)
        return value


class _Item(_Strict):
    id: Annotated[str, StringConstraints(pattern=_ID)]


class SourceDatasetItem(_Item):
    """Ingest one dataset with ``run``, then check its last complete runs."""

    kind: Literal["source_dataset"]
    run: str
    expect: RecordExpect = RecordExpect()
    live: bool = True
    live_reason: str | None = None

    @model_validator(mode="after")
    def _live_opt_out_needs_a_reason(self) -> Self:
        if not self.live and not (self.live_reason or "").strip():
            msg = "live: false needs a live_reason"
            raise ValueError(msg)
        if self.live and self.live_reason is not None:
            msg = "live_reason only goes with live: false"
            raise ValueError(msg)
        return self

    @field_validator("run")
    @classmethod
    def _ingest_command(cls, value: str) -> str:
        argv = foz_argv(value, frozenset({INGEST}))
        named = argv[1:_INGEST_WORDS]
        if len(named) < _INGEST_WORDS - 1 or any(w.startswith("-") for w in named):
            msg = "must name one dataset: foz ingest SOURCE DATASET --since DAY"
            raise ValueError(msg)
        return value

    @property
    def argv(self) -> tuple[str, ...]:
        """Return the ``foz`` arguments of ``run``."""
        return foz_argv(self.run, frozenset({INGEST}))


class BronzeTableItem(_Item):
    """Run ``foz ingest`` / ``foz load`` commands, then check a bronze table."""

    kind: Literal["bronze_table"]
    source: Annotated[str, StringConstraints(pattern=_SNAKE)]
    dataset: Annotated[str, StringConstraints(pattern=_SNAKE)]
    run: tuple[str, ...] = ()
    expect: RecordExpect = RecordExpect()

    @field_validator("run", mode="before")
    @classmethod
    def _one_or_many(cls, value: object) -> object:
        return (value,) if isinstance(value, str) else value

    @field_validator("run")
    @classmethod
    def _foz_commands(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        for command in value:
            foz_argv(command, frozenset({INGEST, LOAD}))
        return value

    @property
    def commands(self) -> list[tuple[str, ...]]:
        """Return the ``foz`` arguments of each command in ``run``."""
        return [foz_argv(command, frozenset({INGEST, LOAD})) for command in self.run]


class GoldTableItem(_Item):
    """Run ``foz`` commands, then audit the Postgres table of a gold dataset.

    ``run`` may hold ``foz ingest``, ``load``, ``transform``, ``publish``,
    ``history`` and ``prune`` commands. ``dataset`` names a dataset of the
    registry. Besides ``expect``, the sync contract is always checked:
    ``row_id`` is unique and not null and ``updated_at`` is not null on every
    row.
    """

    kind: Literal["gold_table"]
    dataset: Annotated[str, StringConstraints(pattern=_SNAKE)]
    run: tuple[str, ...] = ()
    expect: RecordExpect = RecordExpect()

    @field_validator("run", mode="before")
    @classmethod
    def _one_or_many(cls, value: object) -> object:
        return (value,) if isinstance(value, str) else value

    @field_validator("run")
    @classmethod
    def _foz_commands(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        for command in value:
            foz_argv(command, GOLD_COMMANDS)
        return value

    @property
    def commands(self) -> list[tuple[str, ...]]:
        """Return the ``foz`` arguments of each command in ``run``."""
        return [foz_argv(command, GOLD_COMMANDS) for command in self.run]


class ApiRouteExpect(_Strict):
    """What an API response must satisfy."""

    status: int = 200
    max_ms: int | None = Field(default=None, gt=0)
    response_schema: str | None = Field(default=None, alias="schema")
    min_records: int | None = Field(default=None, ge=0)
    contains: tuple[Name, ...] = ()


class ApiRouteItem(_Item):
    """Call an API route as a key of the scale plan and check the reply.

    ``body`` is sent as JSON and ``headers`` are added to the request
    (``Authorization`` is always the key of the run). ``schema`` names a
    registry dataset: every record must carry its fields and no field outside
    them (and the sync columns). ``min_records`` is the least number of
    records in ``data``. ``contains`` texts must be in the reply body.
    """

    kind: Literal["api_route"]
    request: Annotated[str, StringConstraints(pattern=_REQUEST.pattern)]
    body: dict[str, Any] | None = None
    headers: dict[Name, str] = {}
    expect: ApiRouteExpect = ApiRouteExpect()

    @field_validator("headers")
    @classmethod
    def _key_is_not_overridden(cls, value: dict[str, str]) -> dict[str, str]:
        if any(name.lower() == "authorization" for name in value):
            msg = "headers cannot set Authorization: the run's key is always used"
            raise ValueError(msg)
        return value


class PageExpect(_Strict):
    """What a rendered page must satisfy."""

    status: int = 200
    contains: tuple[Name, ...] = ()
    title_contains: tuple[Name, ...] = ()
    description_contains: tuple[Name, ...] = ()
    redirect_to: Annotated[str, StringConstraints(pattern=r"^/")] | None = None
    screenshot: bool = False
    content_type: Name | None = None

    @model_validator(mode="after")
    def _an_asset_is_not_rendered(self) -> Self:
        rendered = (
            self.contains
            or self.title_contains
            or self.description_contains
            or self.redirect_to is not None
            or self.screenshot
        )
        if self.content_type is not None and rendered:
            msg = "content_type cannot go with rendered page expectations"
            raise ValueError(msg)
        return self


class PageItem(_Item):
    """Open a page of the portal in a browser and check what it shows.

    The browser signs in first unless ``login`` is false. ``redirect_to``
    is where the URL must answer a 307 before the browser follows it,
    ``contains`` texts must be visible, ``title_contains`` and
    ``description_contains`` must be in the ``<title>`` and the meta
    description, and ``screenshot`` saves a full-page PNG.

    ``content_type`` turns the item into an asset check: the URL is fetched
    without following redirects, nothing is rendered, and the answer must have
    the expected ``status`` and a ``Content-Type`` starting with it (for example
    ``image/svg+xml``). A redirect to the login therefore fails the item.
    """

    kind: Literal["page"]
    url: Annotated[str, StringConstraints(pattern=r"^/")]
    login: bool = True
    expect: PageExpect = PageExpect()


Item = Annotated[
    SourceDatasetItem | BronzeTableItem | GoldTableItem | ApiRouteItem | PageItem,
    Field(discriminator="kind"),
]
