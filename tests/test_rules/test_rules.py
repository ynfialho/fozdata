"""Each architecture rule fails on its example in tests/test_rules/examples.

The examples are excluded from the repository-wide checks. Here they are
copied into a temporary tree, at a path the rule applies to, and the real
configuration (.semgrep, .importlinter, scripts/check_no_comments.py) is run
against them. In semgrep examples, every line that must be reported ends with
an ``expect`` marker comment, and no other line may be reported.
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
from typing import Any, cast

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
    "semgrep_http_client_stdlib.py": (
        "packages/lume_bronze/src/lume_bronze/fetch.py",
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
    "semgrep_cpf_camel_case.py": (
        "sources/pncp/src/lume_source_pncp/procurements.py",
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
    "importlinter_source_imports_ingest_root.py": (
        "lume_source_pncp/__init__.py",
        "sources-boundary",
    ),
    "importlinter_bronze_imports_ingest_root.py": (
        "lume_bronze/__init__.py",
        "bronze-boundary",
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
    "comments_fake_pragma.py": "packages/lume_common/src/lume_common/pragma.py",
}

EXPECT_MARKER = re.compile(r"(#|--) expect$")
SOURCE_PREFIX = "lume_source_"
SOURCE_LIST_OPTIONS = ("source_modules", "forbidden_modules", "modules")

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

    def listed_packages(self) -> dict[str, set[str]]:
        """Return the top-level packages named by each module-list option.

        For ignore_imports, the importing side of each ``a -> b`` is used.
        """
        listed = {
            option: {module.split(".")[0] for module in self.modules(option)}
            for option in SOURCE_LIST_OPTIONS
        }
        ignored = self.options.get("ignore_imports", "").splitlines()
        listed["ignore_imports"] = {
            line.split("->")[0].strip().split(".")[0]
            for line in ignored
            if "->" in line
        }
        return listed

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


def unlisted_sources(contracts: list[Contract], packages: set[str]) -> list[str]:
    """Return 'contract option: package' for each source missing from a list."""
    sources = {package for package in packages if package.startswith(SOURCE_PREFIX)}
    problems: list[str] = []
    for contract in contracts:
        for option, listed in contract.listed_packages().items():
            if any(package.startswith(SOURCE_PREFIX) for package in listed):
                problems.extend(
                    f"{contract.contract_id} {option}: {package}"
                    for package in sorted(sources - listed)
                )
    return problems


def expected_lines(example: str) -> set[int]:
    """Return the line numbers carrying an expect marker in an example."""
    lines = (EXAMPLES / example).read_text().splitlines()
    return {
        number for number, text in enumerate(lines, 1) if EXPECT_MARKER.search(text)
    }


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


def test_every_source_package_is_listed_wherever_sources_are() -> None:
    _, contracts = read_importlinter()
    problems = unlisted_sources(contracts, workspace_packages())
    assert not problems, f"add the source packages to .importlinter: {problems}"


def test_source_ratchet_catches_a_new_source() -> None:
    _, contracts = read_importlinter()
    problems = unlisted_sources(contracts, {"lume_common", "lume_source_new"})
    assert "sources-boundary source_modules: lume_source_new" in problems
    assert "sources-boundary ignore_imports: lume_source_new" in problems
    assert "sources-independent modules: lume_source_new" in problems
    assert "common-is-leaf forbidden_modules: lume_source_new" in problems


def test_pending_contracts_are_activated_once_their_package_exists() -> None:
    _, contracts = read_importlinter()
    existing = workspace_packages()
    active = {
        contract.contract_id: contract.source_packages()
        for contract in contracts
        if not contract.pending
    }
    due = {
        contract.contract_id: sorted(missing)
        for contract in contracts
        if contract.pending
        and (
            missing := (contract.source_packages() & existing)
            - active.get(contract.contract_id, set())
        )
    }
    assert not due, (
        f"activate {due} in .importlinter: rename [pending:contract:<id>] to "
        "[importlinter:contract:<id>], keeping only source packages that exist "
        "and leaving the others in a pending copy"
    )


@pytest.fixture(scope="module")
def semgrep_findings(
    tmp_path_factory: pytest.TempPathFactory,
) -> dict[str, set[tuple[str, int]]]:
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
    if result.returncode != 0:
        pytest.fail(f"semgrep exited {result.returncode}:\n{result.stderr}")
    try:
        report = cast(dict[str, list[dict[str, Any]]], json.loads(result.stdout))
    except json.JSONDecodeError:
        pytest.fail(f"semgrep printed no JSON report:\n{result.stdout}{result.stderr}")
    assert not report["errors"], report["errors"]
    findings: dict[str, set[tuple[str, int]]] = {}
    for finding in report["results"]:
        rule = cast(str, finding["check_id"]).rsplit(".", 1)[-1]
        line = cast(int, finding["start"]["line"])
        findings.setdefault(cast(str, finding["path"]), set()).add((rule, line))
    return findings


@pytest.mark.parametrize("example", sorted(SEMGREP_CASES))
def test_semgrep_rule_fails_on_example(
    example: str, semgrep_findings: dict[str, set[tuple[str, int]]]
) -> None:
    relative, rule = SEMGREP_CASES[example]
    found = semgrep_findings.get(relative, set())
    assert {found_rule for found_rule, _ in found} == {rule}
    assert {line for _, line in found} == expected_lines(example)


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


def test_comment_check_reports_undecodable_files(tmp_path: Path) -> None:
    broken = tmp_path / "packages" / "lume_common" / "broken.py"
    broken.parent.mkdir(parents=True)
    broken.write_bytes(b'x = 1\ny = "\xff"\n')
    result = subprocess.run(
        [sys.executable, str(CHECK_NO_COMMENTS), "--root", str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert f"{broken}:2: cannot decode" in result.stderr


@pytest.mark.parametrize(
    "comment",
    ["# noqa reason", "# noqa: because", "# type: int", "# type: ignore why"],
)
def test_comment_check_rejects_text_after_pragmas(comment: str, tmp_path: Path) -> None:
    module = tmp_path / "module.py"
    module.write_text(f"x = 1  {comment}\n")
    result = subprocess.run(
        [sys.executable, str(CHECK_NO_COMMENTS), str(module)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1, comment


def test_comment_check_allows_pragmas_shebang_and_tests(tmp_path: Path) -> None:
    allowed = tmp_path / "packages" / "lume_common" / "allowed.py"
    allowed.parent.mkdir(parents=True)
    allowed.write_text(
        "#!/usr/bin/env python3\n"
        "import os  # noqa: F401\n"
        "import re  # noqa\n"
        "import io  # noqa: F401, E501\n"
        "value = 1  # type: ignore[assignment]\n"
        "other = 2  # type: ignore\n"
        "both = 3  # type: ignore[misc]  # noqa: E501\n"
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
