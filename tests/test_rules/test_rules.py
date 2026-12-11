"""Each architecture rule fails on its example in tests/test_rules/examples.

The examples are excluded from the repository-wide checks. Here they are
copied into a temporary tree, at a path the rule applies to, and the real
configuration (.semgrep, .importlinter, scripts/check_no_comments.py) is run
against them.
"""

import configparser
import json
import os
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import pytest

REPO = Path(__file__).resolve().parents[2]
EXAMPLES = Path(__file__).resolve().parent / "examples"
SEMGREP = REPO / "scripts" / "semgrep.sh"
CHECK_NO_COMMENTS = REPO / "scripts" / "check_no_comments.py"
LINT_IMPORTS = Path(sys.executable).parent / "lint-imports"

ACTIVE_PREFIX = "importlinter:contract:"
PENDING_PREFIX = "pending:contract:"

SEMGREP_CASES: dict[str, tuple[str, str]] = {
    "semgrep_http_client.py": (
        "packages/lume_ingest/src/lume_ingest/fetch.py",
        "http-client-outside-lume-http",
    ),
    "semgrep_lake_delete.py": (
        "packages/lume_lake/src/lume_lake/client.py",
        "delete-in-lume-lake",
    ),
    "semgrep_cpf_identifier.py": (
        "packages/lume_datasets/src/lume_datasets/fields.py",
        "cpf-identifier",
    ),
    "semgrep_cpf_column.sql": (
        "transform/models/gold/awards.sql",
        "cpf-column",
    ),
    "semgrep_print.py": (
        "packages/lume_bronze/src/lume_bronze/load.py",
        "print-outside-lume-cli",
    ),
    "semgrep_api_offset.py": (
        "packages/lume_api/src/lume_api/core/query.py",
        "offset-in-lume-api-sql",
    ),
    "semgrep_api_offset.sql": (
        "packages/lume_api/src/lume_api/core/sql/page.sql",
        "offset-in-lume-api-sql-file",
    ),
}

IMPORTLINTER_CASES: dict[str, tuple[str, str]] = {
    "importlinter_common_imports_lake.py": (
        "lume_common/__init__.py",
        "common-is-leaf",
    ),
    "importlinter_lake_imports_http.py": ("lume_lake/__init__.py", "lake-boundary"),
    "importlinter_http_imports_ingest.py": ("lume_http/__init__.py", "http-boundary"),
    "importlinter_ingest_imports_bronze.py": (
        "lume_ingest/runner.py",
        "ingest-boundary",
    ),
    "importlinter_source_imports_runner.py": (
        "lume_source_pncp/__init__.py",
        "sources-boundary",
    ),
    "importlinter_source_imports_other_source.py": (
        "lume_source_pncp/__init__.py",
        "sources-independent",
    ),
    "importlinter_bronze_imports_runner.py": (
        "lume_bronze/__init__.py",
        "bronze-boundary",
    ),
    "importlinter_datasets_imports_lake.py": (
        "lume_datasets/__init__.py",
        "datasets-boundary",
    ),
    "importlinter_api_imports_http.py": ("lume_api/__init__.py", "api-boundary"),
    "importlinter_api_core_imports_fastapi.py": (
        "lume_api/core/__init__.py",
        "api-core-framework-free",
    ),
}

COMMENT_CASES: dict[str, str] = {
    "comments_hash_comment.py": "packages/lume_common/src/lume_common/answer.py",
}

IMPORTLINTER_STUB_SUBMODULES = (
    "lume_api/core/__init__.py",
    "lume_ingest/contract.py",
    "lume_ingest/manifest.py",
    "lume_ingest/registry.py",
    "lume_ingest/runner.py",
)

ALLOWED_IMPORTS: dict[str, tuple[str, ...]] = {
    "lume_lake/allowed.py": ("lume_common",),
    "lume_http/allowed.py": ("lume_common",),
    "lume_ingest/allowed.py": ("lume_common", "lume_http", "lume_lake"),
    "lume_source_pncp/__init__.py": ("lume_ingest.contract",),
    "lume_source_pncp/allowed.py": ("lume_common", "lume_http", "lume_ingest.contract"),
    "lume_bronze/__init__.py": ("lume_ingest.manifest",),
    "lume_bronze/allowed.py": ("lume_common", "lume_lake"),
    "lume_datasets/allowed.py": ("lume_common",),
    "lume_api/allowed.py": ("lume_common", "lume_datasets", "lume_lake"),
    "lume_api/http.py": ("fastapi", "starlette"),
    "lume_cli/allowed.py": ("lume_api", "lume_bronze", "lume_ingest"),
}


@dataclass(frozen=True)
class Contract:
    """A contract section of .importlinter."""

    contract_id: str
    pending: bool
    options: dict[str, str]

    def modules(self, option: str) -> list[str]:
        """Return the module expressions listed under an option."""
        return self.options.get(option, "").split()

    def source_packages(self) -> set[str]:
        """Return the top-level packages whose imports the contract restricts."""
        sources = self.modules("source_modules") or self.modules("modules")
        return {module.split(".")[0] for module in sources}


def read_importlinter() -> tuple[configparser.ConfigParser, list[Contract]]:
    """Parse .importlinter into the parser and its contract sections."""
    parser = configparser.ConfigParser()
    parser.read(REPO / ".importlinter")
    contracts: list[Contract] = []
    for section in parser.sections():
        for prefix, pending in ((ACTIVE_PREFIX, False), (PENDING_PREFIX, True)):
            if section.startswith(prefix):
                contracts.append(
                    Contract(
                        contract_id=section.removeprefix(prefix),
                        pending=pending,
                        options=dict(parser[section]),
                    )
                )
    return parser, contracts


def semgrep_rule_ids() -> set[str]:
    """Return the rule ids declared in .semgrep/*.yml."""
    ids: set[str] = set()
    for config in (REPO / ".semgrep").glob("*.yml"):
        ids.update(re.findall(r"^\s*- id: (\S+)$", config.read_text(), re.MULTILINE))
    return ids


def workspace_packages() -> set[str]:
    """Return the import names of every package in the workspace."""
    found: set[str] = set()
    for group in ("packages", "sources"):
        for init in (REPO / group).glob("*/src/*/__init__.py"):
            found.add(init.parent.name)
    return found


def place(example: str, root: Path, relative: str) -> Path:
    """Copy an example file to root/relative and return the new path."""
    target = root / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(EXAMPLES / example, target)
    return target


def test_every_example_is_mapped_to_a_rule() -> None:
    mapped = SEMGREP_CASES.keys() | IMPORTLINTER_CASES.keys() | COMMENT_CASES.keys()
    on_disk = {path.name for path in EXAMPLES.iterdir() if path.is_file()}
    assert on_disk == mapped


def test_every_semgrep_rule_has_an_example() -> None:
    assert {rule for _, rule in SEMGREP_CASES.values()} == semgrep_rule_ids()


def test_every_import_contract_has_an_example() -> None:
    _, contracts = read_importlinter()
    declared = {contract.contract_id for contract in contracts}
    assert {contract for _, contract in IMPORTLINTER_CASES.values()} == declared


def test_every_workspace_package_is_a_root_package() -> None:
    parser, _ = read_importlinter()
    roots = set(parser["importlinter"]["root_packages"].split())
    missing = workspace_packages() - roots
    assert not missing, f"add {sorted(missing)} to root_packages in .importlinter"


def test_pending_contracts_are_activated_once_their_package_exists() -> None:
    _, contracts = read_importlinter()
    existing = workspace_packages()
    due = {
        contract.contract_id: sorted(contract.source_packages() & existing)
        for contract in contracts
        if contract.pending and contract.source_packages() & existing
    }
    assert not due, (
        f"activate {due} in .importlinter: rename [pending:contract:<id>] to "
        "[importlinter:contract:<id>], keeping only source packages that exist "
        "and leaving the others in a pending copy"
    )


@pytest.fixture(scope="module")
def semgrep_findings(tmp_path_factory: pytest.TempPathFactory) -> dict[str, set[str]]:
    root = tmp_path_factory.mktemp("semgrep")
    for example, (relative, _) in SEMGREP_CASES.items():
        place(example, root, relative)
    result = subprocess.run(
        [str(SEMGREP), "--config", str(REPO / ".semgrep"), "--json", "--quiet", "."],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    report = cast(dict[str, list[dict[str, str]]], json.loads(result.stdout))
    assert not report["errors"], report["errors"]
    findings: dict[str, set[str]] = {}
    for finding in report["results"]:
        rule = finding["check_id"].rsplit(".", 1)[-1]
        findings.setdefault(finding["path"], set()).add(rule)
    return findings


@pytest.mark.parametrize("example", sorted(SEMGREP_CASES))
def test_semgrep_rule_fails_on_example(
    example: str, semgrep_findings: dict[str, set[str]]
) -> None:
    relative, rule = SEMGREP_CASES[example]
    assert semgrep_findings.get(relative) == {rule}


def importlinter_tree(root: Path) -> Path:
    """Stub every package named in .importlinter and activate all contracts."""
    parser, contracts = read_importlinter()
    packages: set[str] = set()
    for contract in contracts:
        for option in ("source_modules", "forbidden_modules", "modules"):
            packages.update(m.split(".")[0] for m in contract.modules(option))
    packages = {package for package in packages if package.startswith("lume_")}
    for package in packages:
        (root / package).mkdir()
        (root / package / "__init__.py").touch()
    for stub in IMPORTLINTER_STUB_SUBMODULES:
        (root / stub).parent.mkdir(parents=True, exist_ok=True)
        (root / stub).touch()

    active = configparser.ConfigParser()
    active["importlinter"] = dict(parser["importlinter"])
    active["importlinter"]["root_packages"] = "\n" + "\n".join(sorted(packages))
    for contract in contracts:
        active[ACTIVE_PREFIX + contract.contract_id] = contract.options
    config = root / "importlinter.ini"
    with config.open("w") as handle:
        active.write(handle)
    return config


def run_lint_imports(
    root: Path, config: Path, *args: str
) -> subprocess.CompletedProcess[str]:
    """Run lint-imports against the stub tree in root."""
    env = {**os.environ, "PYTHONPATH": str(root)}
    return subprocess.run(
        [str(LINT_IMPORTS), "--no-cache", "--no-logo", str(config), *args],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_import_contracts_allow_the_permitted_imports(tmp_path: Path) -> None:
    config = importlinter_tree(tmp_path)
    for relative, modules in ALLOWED_IMPORTS.items():
        (tmp_path / relative).write_text("".join(f"import {m}\n" for m in modules))
    result = run_lint_imports(tmp_path, config)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("example", sorted(IMPORTLINTER_CASES))
def test_import_contract_fails_on_example(example: str, tmp_path: Path) -> None:
    relative, contract_id = IMPORTLINTER_CASES[example]
    config = importlinter_tree(tmp_path)
    place(example, tmp_path, relative)
    result = run_lint_imports(tmp_path, config, "--contract", contract_id)
    output = result.stdout + result.stderr
    assert result.returncode == 1, output
    assert "is not allowed to import" in output, output


@pytest.mark.parametrize("example", sorted(COMMENT_CASES))
def test_comment_check_fails_on_example(example: str, tmp_path: Path) -> None:
    place(example, tmp_path, COMMENT_CASES[example])
    result = subprocess.run(
        [sys.executable, str(CHECK_NO_COMMENTS), "--root", str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert "comment not allowed" in result.stderr


def test_comment_check_allows_pragmas_shebang_and_tests(tmp_path: Path) -> None:
    allowed = tmp_path / "packages" / "lume_common" / "allowed.py"
    allowed.parent.mkdir(parents=True)
    allowed.write_text(
        "#!/usr/bin/env python3\n"
        "import os  # noqa: F401\n"
        "value = 1  # type: ignore[assignment]\n"
        'text = "# not a comment"\n'
    )
    in_tests = tmp_path / "packages" / "lume_common" / "tests" / "test_x.py"
    in_tests.parent.mkdir()
    in_tests.write_text("x = 1  # comments are fine in tests\n")
    result = subprocess.run(
        [sys.executable, str(CHECK_NO_COMMENTS), "--root", str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
