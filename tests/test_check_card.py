"""scripts/check_card.py: a card's Files name real paths and real testpaths."""

import importlib.util
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

REPO = Path(__file__).resolve().parents[1]
CARDS = REPO / "tests" / "fixtures" / "cards"
TESTPATHS = ["packages", "sources", "tests"]
TRACKED = [
    "pyproject.toml",
    "scripts/check.sh",
    "scripts/check_card.py",
    "tests/test_person_id_cases.py",
    "tests/fixtures/fake_source/a.py",
    "packages/foz_api/src/foz_api/core/limits.py",
    "packages/foz_api/src/foz_api/core/auth.py",
    "packages/foz_api/src/foz_api/migrations/0001_billing.sql",
    "packages/foz_api/tests/test_core.py",
    "packages/foz_cli/src/foz_cli/bench.py",
    "transform/macros/latest_version.sql",
    "transform/tests/has_person_id.sql",
    "transform/tests/generic/null_when.sql",
    "transform/tests/fixtures/person_id_cases.csv",
    "tools/tests/helper.py",
]


def load() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "check_card", REPO / "scripts" / "check_card.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["check_card"] = module
    spec.loader.exec_module(module)
    return module


check_card = load()


def problems(card: str, tracked: list[str] | None = None) -> list[str]:
    return check_card.check_card(card, tracked or TRACKED, TESTPATHS)


def card_with(files: str) -> str:
    return f"- **Goal:** x.\n- **Files:** {files}\n- **Steps:**\n  1. y.\n"


def test_foz_20_card_naming_a_path_that_does_not_exist_fails() -> None:
    found = problems((CARDS / "foz-20-wrong-path.md").read_text())
    assert len(found) == 1
    assert found[0].startswith("core/limits.py: name a real path (git ls-files)")


def test_the_error_suggests_close_matches_from_git_ls_files() -> None:
    found = problems((CARDS / "foz-20-wrong-path.md").read_text())
    assert "packages/foz_api/src/foz_api/core/limits.py" in found[0]


def test_foz_17_card_with_pytest_tests_under_transform_tests_fails() -> None:
    found = problems((CARDS / "foz-17-outside-testpaths.md").read_text())
    assert len(found) == 1
    assert found[0].startswith("transform/tests/test_person_id_cases.py")
    assert "testpaths (packages, sources, tests)" in found[0]


def test_a_correct_card_passes() -> None:
    assert problems((CARDS / "correct.md").read_text()) == []


def test_a_bullet_list_card_passes_and_a_bad_bullet_fails() -> None:
    good = (CARDS / "correct-list.md").read_text()
    assert problems(good) == []
    bad = good.replace("`scripts/check_card.py`", "`script/check_card.py`")
    found = problems(bad)
    assert len(found) == 1
    assert found[0].startswith("script/check_card.py: name a real path")


def test_dbt_test_folders_and_files_are_accepted_outside_the_testpaths() -> None:
    card = card_with(
        "`transform/tests/` (dbt tests), `transform/tests/generic/`, "
        "`transform/tests/new_check.sql` (new)"
    )
    assert problems(card) == []


def test_a_tests_folder_named_as_the_place_for_pytest_tests_fails() -> None:
    card = card_with("pytest tests in `transform/tests/`, `scripts/check.sh`")
    found = problems(card)
    assert len(found) == 1
    assert found[0].startswith("transform/tests/:")


def test_a_tests_folder_that_already_holds_python_files_fails() -> None:
    found = problems(card_with("`tools/tests/`"))
    assert len(found) == 1
    assert found[0].startswith("tools/tests/:")


@pytest.mark.parametrize(
    "path",
    [
        "tools/test_helper.py",
        "tools/helper_test.py",
        "tools/conftest.py",
        "tools/tests/*.py",
    ],
)
def test_python_test_files_and_globs_outside_the_testpaths_fail(path: str) -> None:
    found = problems(card_with(f"`{path}` (new), `scripts/check.sh`"))
    assert len(found) == 1
    assert found[0].startswith(path)


def test_a_new_python_test_inside_the_testpaths_passes() -> None:
    card = card_with("`packages/foz_api/tests/test_new.py` (new), `tests/test_x.py`")
    assert problems(card) == []


def test_a_new_file_in_an_existing_folder_needs_no_marker() -> None:
    assert problems(card_with("`scripts/check_pr_files.py`")) == []


def test_a_missing_file_in_a_missing_folder_fails_unless_marked_new() -> None:
    assert len(problems(card_with("`nowhere/file.py`"))) == 1
    assert problems(card_with("`nowhere/file.py` (new)")) == []


def test_globs_pass_when_they_match_or_their_folder_exists() -> None:
    assert problems(card_with("`transform/macros/*.sql`, `scripts/*.md`")) == []
    assert len(problems(card_with("`nowhere/*.sql`"))) == 1


def test_prose_and_identifiers_in_backticks_are_not_paths() -> None:
    card = card_with(
        "`scripts/check.sh` (`PlanLimits.history` and `billing.plans.history`)"
    )
    assert problems(card) == []


def test_a_card_without_files_or_paths_fails() -> None:
    assert problems("- **Goal:** x.\n") == ["the card has no Files field"]
    assert len(problems(card_with("something vague"))) == 1


def test_command_line_exit_codes(tmp_path: Path) -> None:
    script = REPO / "scripts" / "check_card.py"

    def run(card: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(script), str(CARDS / card)],
            capture_output=True,
            text=True,
            check=False,
        )

    wrong = run("foz-20-wrong-path.md")
    assert wrong.returncode == 1
    assert "name a real path" in wrong.stderr
    assert run("foz-17-outside-testpaths.md").returncode == 1
    assert run("correct-list.md").returncode == 0
