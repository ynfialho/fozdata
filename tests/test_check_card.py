"""scripts/check_card.py: a card's Files name real paths and real testpaths."""

import importlib.util
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPTS = REPO / "scripts"
CARDS = REPO / "tests" / "fixtures" / "cards"
TESTPATHS = ["packages", "sources", "tests"]
TRACKED = [
    "Dockerfile.api",
    ".gitignore",
    "pyproject.toml",
    "scripts/check.sh",
    "scripts/check_card.py",
    "tests/test_person_id_cases.py",
    "packages/foz_api/src/foz_api/core/limits.py",
    "packages/foz_api/src/foz_api/core/auth.py",
    "packages/foz_api/src/foz_api/migrations/0001_billing.sql",
    "packages/foz_api/tests/test_core.py",
    "packages/foz_cli/src/foz_cli/bench.py",
    "transform/macros/latest_version.sql",
    "transform/models/silver/a.sql",
    "transform/models/top.sql",
    "transform/tests/has_person_id.sql",
    "transform/tests/generic/null_when.sql",
    "transform/tests/fixtures/person_id_cases.csv",
    "tools/tests/helper.py",
    "ação/relatório.py",
]
CHECK_HINT = "name a real path (git ls-files) or mark it (new)"


def load() -> ModuleType:
    sys.path.insert(0, str(SCRIPTS))
    spec = importlib.util.spec_from_file_location(
        "check_card", SCRIPTS / "check_card.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["check_card"] = module
    spec.loader.exec_module(module)
    return module


check_card = load()


def problems(card: str, tracked: list[str] | None = None) -> list[str]:
    return check_card.check_card(card, tracked or TRACKED, TESTPATHS)


def card_with(*bullets: str) -> str:
    lines = "\n".join(f"  - {bullet}" for bullet in bullets)
    return f"- **Goal:** x.\n- **Files:**\n{lines}\n- **Steps:**\n  1. y.\n"


def test_foz_20_card_naming_a_path_that_does_not_exist_fails() -> None:
    found = problems((CARDS / "foz-20-wrong-path.md").read_text())
    assert len(found) == 1
    assert found[0].startswith(f"core/limits.py: {CHECK_HINT}")
    assert "packages/foz_api/src/foz_api/core/limits.py" in found[0]


def test_foz_17_card_with_pytest_tests_under_transform_tests_fails() -> None:
    found = problems((CARDS / "foz-17-outside-testpaths.md").read_text())
    assert len(found) == 1
    assert found[0].startswith("transform/tests/test_person_id_cases.py")
    assert "testpaths (packages, sources, tests)" in found[0]


def test_a_correct_card_passes() -> None:
    assert problems((CARDS / "correct.md").read_text()) == []


def test_a_bare_wrong_name_at_the_root_fails() -> None:
    for path in ["limits.py", "core/", "**/limts.py", "Dockerfile.apii"]:
        found = problems(card_with(f"`{path}`"))
        assert len(found) == 1, path
        assert found[0].startswith(f"{path}: {CHECK_HINT}")
    assert (
        "packages/foz_api/src/foz_api/core/limits.py"
        in problems(card_with("`limits.py`"))[0]
    )


def test_tracked_root_files_without_a_known_extension_pass() -> None:
    assert problems(card_with("`Dockerfile.api`", "`.gitignore`")) == []


def test_a_new_file_needs_a_tracked_or_listed_new_parent() -> None:
    assert problems(card_with("`scripts/new.py` (new)")) == []
    assert problems(card_with("`new_root_file.py` (new)")) == []
    found = problems(card_with("`nowhere/file.py` (new)"))
    assert len(found) == 1
    assert "parent folder `nowhere/` is not tracked" in found[0]
    both = card_with("`nowhere/` (new)", "`nowhere/deep/file.py` (new)")
    assert problems(both) == []


def test_a_new_file_does_not_hide_a_missing_file_next_to_it() -> None:
    found = problems(card_with("`scripts/check_cardd.py`"))
    assert len(found) == 1
    assert "scripts/check_card.py" in found[0]


@pytest.mark.parametrize(
    "path",
    [
        "tools/test_helper.py",
        "tools/helper_test.py",
        "tools/conftest.py",
        "tools/*_test.py",
        "tools/**/test_*.py",
        "tools/test_*",
    ],
)
def test_python_test_files_and_globs_outside_the_testpaths_fail(path: str) -> None:
    found = problems(card_with(f"`{path}` (new)"))
    assert len(found) == 1
    assert found[0].startswith(f"{path}: a Python test must live under")


def test_python_tests_inside_the_testpaths_pass() -> None:
    card = card_with(
        "`packages/foz_api/tests/test_new.py` (new)",
        "`tests/test_x_test.py` (new)",
        "`packages/conftest.py` (new)",
    )
    assert problems(card) == []


def test_a_tests_folder_without_the_slash_is_told_to_add_it() -> None:
    found = problems(card_with("`transform/tests`"))
    assert found == ["transform/tests: a folder ends in `/`; write `transform/tests/`"]


def test_a_tests_folder_outside_the_testpaths_needs_the_dbt_marker() -> None:
    assert problems(card_with("`transform/tests/` (dbt tests)")) == []
    found = problems(card_with("`transform/tests/`"))
    assert len(found) == 1
    assert "must be marked (dbt tests)" in found[0]


def test_a_tests_subfolder_outside_the_testpaths_needs_the_dbt_marker() -> None:
    assert len(problems(card_with("`transform/tests/generic/`"))) == 1
    assert problems(card_with("`transform/tests/generic/` (dbt tests)")) == []


def test_a_tests_folder_inside_the_testpaths_needs_no_marker() -> None:
    assert problems(card_with("`packages/foz_api/tests/`", "`tests/`")) == []


def test_a_glob_does_not_cross_folders_with_a_single_star() -> None:
    assert problems(card_with("`transform/models/*.sql`")) == []
    assert len(problems(card_with("`transform/macros/*/*.sql`"))) == 1
    only_nested = [name for name in TRACKED if name != "transform/models/top.sql"]
    found = problems(card_with("`transform/models/*.sql`"), only_nested)
    assert len(found) == 1
    assert found[0].startswith("transform/models/*.sql")


def test_a_double_star_glob_crosses_folders() -> None:
    assert problems(card_with("`transform/**/a.sql`")) == []


def test_a_comma_separated_bullet_is_rejected_with_a_clear_message() -> None:
    found = problems(card_with("`scripts/check.sh`, `pyproject.toml`"))
    assert len(found) == 1
    assert "`- `scripts/check.sh`, `pyproject.toml``" in found[0]
    assert "one path per bullet" in found[0]
    assert "- `path` [(new)] [(dbt tests)] [: note]" in found[0]


def test_a_files_line_with_inline_text_is_rejected() -> None:
    card = "- **Files:** `scripts/check.sh`, `pyproject.toml`\n- **Steps:**\n"
    found = problems(card)
    assert len(found) == 1
    assert "must be a bullet list" in found[0]


def test_a_non_ascii_tracked_name_is_accepted() -> None:
    assert problems(card_with("`ação/relatório.py`", "`ação/`")) == []


def test_backticks_and_slashes_in_a_note_are_never_paths() -> None:
    card = card_with(
        "`scripts/check.sh`: serves `/v1/companies` as text/csv and `a/b.py`",
        "`pyproject.toml` (new): see `nowhere/x.py`, also text/csv",
    )
    assert problems(card) == []


def test_indented_note_continuations_are_allowed_but_stray_lines_are_not() -> None:
    card = (
        "- **Files:**\n"
        "  - `scripts/check.sh`: first line\n"
        "    still the note, with `nowhere/x.py` in it\n"
        "  - `pyproject.toml`\n"
        "- **Steps:**\n"
    )
    assert problems(card) == []
    stray = card.replace("  - `pyproject.toml`", "  other words")
    assert len(problems(stray)) == 1


def test_a_card_without_files_or_bullets_fails() -> None:
    assert problems("- **Goal:** x.\n") == ["the card has no Files field"]
    empty = "- **Files:**\n- **Steps:**\n"
    assert problems(empty) == ["the Files field has no bullets"]


def run_cli(card: Path, *extra: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPTS / "check_card.py"), str(card), *extra],
        capture_output=True,
        text=True,
        check=False,
    )


def test_command_line_exit_codes() -> None:
    wrong = run_cli(CARDS / "foz-20-wrong-path.md")
    assert wrong.returncode == 1
    assert "name a real path" in wrong.stderr
    assert run_cli(CARDS / "foz-17-outside-testpaths.md").returncode == 1
    assert run_cli(CARDS / "correct.md").returncode == 0
