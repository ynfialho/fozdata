"""Every settings field is documented in .env.example and in the Railway manifest."""

import importlib
import re
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
from pydantic_settings import BaseSettings

REPO = Path(__file__).resolve().parents[1]
ENV_EXAMPLE = REPO / ".env.example"
MANIFEST = REPO / "deploy" / "railway" / "environment.toml"
SOURCE_ROOTS = (
    *sorted(REPO.glob("packages/*/src")),
    *sorted(REPO.glob("sources/*/src")),
)
ASSIGNMENT = re.compile(r"^#?\s*([A-Z][A-Z0-9_]*)=")
DEFAULT_ON_RAILWAY = "runs on its code default on Railway"
MANIFEST_EXEMPTIONS = {
    "FOZ_LAKE_DUCKDB_MEMORY_LIMIT": DEFAULT_ON_RAILWAY,
    "FOZ_LAKE_DUCKDB_THREADS": DEFAULT_ON_RAILWAY,
    "FOZ_LAKE_DUCKDB_EXTENSION_DIRECTORY": "unset on Railway: extensions download",
    "FOZ_LAKE_DUCKDB_PATH": "unset on Railway: DuckDB runs in memory",
    "FOZ_LAKE_DUCKDB_TEMP_DIRECTORY": "runs on a temp directory under the container",
    "FOZ_API_REDIS_PREFIX": DEFAULT_ON_RAILWAY,
    "FOZ_API_PLAN_CACHE_SECONDS": DEFAULT_ON_RAILWAY,
    "FOZ_API_FLUSH_INTERVAL_SECONDS": DEFAULT_ON_RAILWAY,
    "FOZ_API_UPGRADE_URL": DEFAULT_ON_RAILWAY,
    "FOZ_API_PROBLEM_BASE": DEFAULT_ON_RAILWAY,
    "FOZ_API_POOL_MIN_SIZE": DEFAULT_ON_RAILWAY,
    "FOZ_API_POOL_MAX_SIZE": DEFAULT_ON_RAILWAY,
    "FOZ_API_SYNC_LAG_SECONDS": DEFAULT_ON_RAILWAY,
    "FOZ_API_MAX_STREAMS": DEFAULT_ON_RAILWAY,
    "FOZ_API_ACQUIRE_TIMEOUT_SECONDS": DEFAULT_ON_RAILWAY,
    "FOZ_API_STREAM_RETRY_AFTER_SECONDS": DEFAULT_ON_RAILWAY,
    "FOZ_API_EXPORTS_ROOT": DEFAULT_ON_RAILWAY,
    "FOZ_API_SIGNED_URL_SECONDS": DEFAULT_ON_RAILWAY,
    "FOZ_API_EXPORT_LEASE_SECONDS": DEFAULT_ON_RAILWAY,
    "FOZ_API_EXPORT_MAX_ATTEMPTS": DEFAULT_ON_RAILWAY,
}


def all_subclasses(base: type[BaseSettings]) -> set[type[BaseSettings]]:
    found: set[type[BaseSettings]] = set()
    for child in base.__subclasses__():
        found.add(child)
        found |= all_subclasses(child)
    return found


def discover_settings(roots: tuple[Path, ...]) -> list[type[BaseSettings]]:
    modules: set[str] = set()
    for root in roots:
        for path in root.rglob("*.py"):
            parts = path.relative_to(root).with_suffix("").parts
            if parts[-1] == "__main__":
                continue
            if parts[-1] == "__init__":
                parts = parts[:-1]
            if parts:
                modules.add(".".join(parts))
    for module in sorted(modules):
        importlib.import_module(module)
    found = [cls for cls in all_subclasses(BaseSettings) if cls.__module__ in modules]
    return sorted(found, key=lambda cls: f"{cls.__module__}.{cls.__qualname__}")


SETTINGS_CLASSES = discover_settings(SOURCE_ROOTS)


def variable_names(settings: type[BaseSettings]) -> list[str]:
    prefix = str(settings.model_config.get("env_prefix", ""))
    names: list[str] = []
    for name, field in settings.model_fields.items():
        alias = field.validation_alias or field.alias
        assert alias is None or isinstance(alias, str), f"{settings.__name__}.{name}"
        names.append(alias or f"{prefix}{name}".upper())
    return names


def settings_variables() -> list[str]:
    return [name for cls in SETTINGS_CLASSES for name in variable_names(cls)]


def env_example_names() -> set[str]:
    names: set[str] = set()
    for line in ENV_EXAMPLE.read_text().splitlines():
        match = ASSIGNMENT.match(line.strip())
        if match:
            names.add(match.group(1))
    return names


def manifest_names() -> set[str]:
    manifest: dict[str, Any] = tomllib.loads(MANIFEST.read_text())
    names = set(manifest.get("app_variables", {}))
    for service in manifest.get("services", {}).values():
        names.update(service.get("variables", {}))
        names.update(service.get("secrets", []))
    return names


def test_every_settings_class_is_discovered() -> None:
    found = {cls.__name__ for cls in SETTINGS_CLASSES}
    assert {"Settings", "ApiSettings", "CguSettings"} <= found


@pytest.mark.parametrize("settings", SETTINGS_CLASSES, ids=lambda cls: cls.__qualname__)
def test_no_settings_class_echoes_a_rejected_value(
    settings: type[BaseSettings],
) -> None:
    assert settings.model_config.get("hide_input_in_errors") is True


def test_a_new_settings_class_is_picked_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = tmp_path / "src" / "foz_discovery_probe"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (package / "settings.py").write_text(
        "from pydantic_settings import BaseSettings, SettingsConfigDict\n\n\n"
        "class ProbeSettings(BaseSettings):\n"
        '    model_config = SettingsConfigDict(env_prefix="FOZ_PROBE_")\n'
        "    knob: int = 1\n"
    )
    monkeypatch.setattr(sys, "path", [str(tmp_path / "src"), *sys.path])
    try:
        found = discover_settings((tmp_path / "src",))
    finally:
        sys.modules.pop("foz_discovery_probe.settings", None)
        sys.modules.pop("foz_discovery_probe", None)
    assert [cls.__name__ for cls in found] == ["ProbeSettings"]
    assert variable_names(found[0]) == ["FOZ_PROBE_KNOB"]


def test_a_commented_assignment_counts_as_documented(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    example = tmp_path / ".env.example"
    example.write_text("# A note\n# FOZ_ONE=\nFOZ_TWO=2\n#not an assignment\n")
    monkeypatch.setattr(sys.modules[__name__], "ENV_EXAMPLE", example)
    assert env_example_names() == {"FOZ_ONE", "FOZ_TWO"}


def test_the_settings_classes_expose_variables() -> None:
    assert "FOZ_LOG_LEVEL" in settings_variables()
    assert "FOZ_API_MAX_STREAMS" in settings_variables()
    assert "FOZ_CGU_API_KEY" in settings_variables()
    assert len(settings_variables()) == len(set(settings_variables()))


@pytest.mark.parametrize("name", settings_variables())
def test_every_setting_has_a_line_in_env_example(name: str) -> None:
    assert name in env_example_names(), f"add {name}= to .env.example"


@pytest.mark.parametrize("name", settings_variables())
def test_every_setting_is_in_the_railway_manifest_or_exempt(name: str) -> None:
    if name in MANIFEST_EXEMPTIONS:
        assert name not in manifest_names(), f"drop the exemption of {name}"
    else:
        assert name in manifest_names(), f"add {name} to environment.toml or exempt it"


def test_every_exemption_names_a_setting_with_a_reason() -> None:
    known = set(settings_variables())
    assert set(MANIFEST_EXEMPTIONS) <= known
    assert all(reason.strip() for reason in MANIFEST_EXEMPTIONS.values())


@pytest.mark.parametrize("cls", SETTINGS_CLASSES)
def test_env_example_loads_into_every_settings_class(cls: type[BaseSettings]) -> None:
    loaded = cls(_env_file=ENV_EXAMPLE)  # type: ignore[call-arg]
    assert loaded is not None
