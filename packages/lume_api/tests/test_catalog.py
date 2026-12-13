"""Tests of ``GET /v1/catalog``: structure of every dataset, no rows, no metering."""

from http import HTTPStatus
from typing import Any

import pytest
from api_testing import call
from api_testing.gold import Gold, make_gold
from api_testing.stack import Stack
from fastapi.routing import APIRoute
from lume_api.core.catalog import json_type
from lume_api.http.routes.catalog import CACHE_CONTROL, install_catalog_routes
from lume_api.http.server import create_documented_app

pytestmark = pytest.mark.anyio

PATH = "/v1/catalog"
INTERNAL = "internal_note"


@pytest.fixture
async def gold(stack: Stack) -> Gold:
    made = await make_gold(stack)
    install_catalog_routes(stack.app, made.registry)
    return made


async def catalog(gold: Gold, key: str) -> dict[str, Any]:
    reply = await call(gold.stack.app, PATH, key=key)
    assert reply.status == HTTPStatus.OK, reply.body
    return {item["name"]: item for item in reply.json()["data"]}


async def test_every_dataset_appears_with_its_registry_structure(gold: Gold) -> None:
    issued = await gold.stack.key()
    found = await catalog(gold, issued.key)
    assert list(found) == gold.registry.names()
    for spec in gold.registry:
        entry = found[spec.name]
        assert [field["name"] for field in entry["fields"]] == list(spec.fields)
        assert entry["primary_key"] == list(spec.primary_key)
        assert entry["filters"] == list(spec.filters)
        assert entry["entity_keys"] == [
            {"type": key.type, "column": key.column} for key in spec.entity_keys
        ]
        assert entry["min_plan"] == spec.min_plan
        assert entry["sources"] == list(spec.sources)
        assert entry["license"] == spec.license
        assert entry["attribution"] == spec.attribution
        assert entry["redistributable"] is spec.redistributable
        assert f"/v1/datasets/{spec.name}" in entry["routes"]


async def test_field_types_follow_the_columns_and_hide_internal_columns(
    gold: Gold,
) -> None:
    issued = await gold.stack.key()
    found = await catalog(gold, issued.key)
    awards = {field["name"]: field["type"] for field in found["awards"]["fields"]}
    assert awards["total_value"] == "string"
    assert awards["item_no"] == "integer"
    assert awards["supplier_cnpj"] == "string"
    assert INTERNAL not in awards
    reply = await call(gold.stack.app, PATH, key=issued.key)
    assert INTERNAL not in reply.body.decode()


async def test_routes_name_the_company_paths_the_app_serves(gold: Gold) -> None:
    issued = await gold.stack.key()
    found = await catalog(gold, issued.key)
    assert found["company"]["routes"] == [
        "/v1/datasets/company",
        "/v1/companies/{cnpj}",
    ]
    assert found["awards"]["routes"] == [
        "/v1/datasets/awards",
        "/v1/companies/{cnpj}/awards",
    ]
    served = {
        route.path for route in gold.stack.app.routes if isinstance(route, APIRoute)
    }
    for entry in found.values():
        assert set(entry["routes"]) <= served


async def test_reply_is_private_cached_and_costs_no_records(gold: Gold) -> None:
    issued = await gold.stack.key()
    reply = await call(gold.stack.app, PATH, key=issued.key)
    assert reply.headers["cache-control"] == CACHE_CONTROL == "private, max-age=300"
    assert "ratelimit-limit" in reply.headers
    await gold.stack.meter.flush()
    me = await call(gold.stack.app, "/v1/me", key=issued.key)
    assert me.json()["usage"]["records"] == 0


async def test_a_key_is_required(gold: Gold) -> None:
    reply = await call(gold.stack.app, PATH)
    assert reply.status == HTTPStatus.UNAUTHORIZED


def test_json_types_match_what_responses_carry() -> None:
    assert json_type("bigint") == "integer"
    assert json_type("double precision") == "number"
    assert json_type("boolean") == "boolean"
    assert json_type("ARRAY") == "array"
    assert json_type("numeric") == "string"
    assert json_type("timestamp with time zone") == "string"
    assert json_type(None) == "string"


def test_openapi_documents_the_catalog_route() -> None:
    document = create_documented_app().openapi()
    operation = document["paths"][PATH]["get"]
    schema = operation["responses"]["200"]["content"]["application/json"]["schema"]
    assert schema == {"$ref": "#/components/schemas/Catalog"}
    assert "Catalog" in document["components"]["schemas"]
