"""scripts/check_pr_files.py: a PR changes only files its body lists."""

import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path
from types import ModuleType

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "check_pr_files.py"
PR57 = (REPO / "tests/fixtures/pr_files/pr57_changed.txt").read_text().split()
GIT = shutil.which("git") or "git"
PR57_FILES = 8
LAKE_BRONZE = "transform/macros/lake_bronze.sql"

BODY_FOR_PR57 = """## FOZ-23: dbt lake target reads bronze Parquet

## What changed

- `x`: y

## Files

- `packages/foz_cli/src/foz_cli/transform.py`
- `packages/foz_cli/tests/test_transform_lake.py`
- `packages/foz_common/src/foz_common/settings.py`
- `pyproject.toml`
- `transform/models/sources.yml`
- `transform/profiles.yml`

## Authorized additions

- `transform/macros/lake_bronze.sql`: the sources need the views to resolve

## Acceptance commands
"""


def load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("check_pr_files", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["check_pr_files"] = module
    spec.loader.exec_module(module)
    return module


check_pr_files = load()


def problems(body: str, changed: list[str]) -> list[str]:
    return check_pr_files.find_problems(body, changed)


def body_with(files: str, additions: str | None = None) -> str:
    text = f"## Files\n\n{files}\n"
    if additions is not None:
        text += f"\n## Authorized additions\n\n{additions}\n"
    return text + "\n## Acceptance commands\n"


def test_the_fixture_is_the_changed_files_of_pr_57() -> None:
    assert LAKE_BRONZE in PR57
    assert "uv.lock" in PR57
    assert len(PR57) == PR57_FILES


def test_a_missing_file_in_files_is_flagged_for_pr_57() -> None:
    body = BODY_FOR_PR57.split("## Authorized additions", maxsplit=1)[0]
    found = problems(body, PR57)
    assert found == [
        f"`{LAKE_BRONZE}` changed but is not in Files; list it under "
        "Authorized additions with a reason"
    ]


def test_the_same_file_under_authorized_additions_with_a_reason_passes() -> None:
    assert problems(BODY_FOR_PR57, PR57) == []


def test_an_authorized_addition_without_a_reason_fails() -> None:
    body = BODY_FOR_PR57.replace(": the sources need the views to resolve", "")
    found = problems(body, PR57)
    assert any("has no reason" in line for line in found)
    assert any(f"`{LAKE_BRONZE}` changed" in line for line in found)


def test_an_empty_reason_after_the_colon_fails() -> None:
    body = body_with("- `a.py`", "- `b.py`:   ")
    assert any("has no reason" in line for line in problems(body, ["a.py", "b.py"]))


def test_a_body_without_a_files_section_fails() -> None:
    found = problems("## What changed\n\n- `a.py`: x\n", ["a.py"])
    assert found == ["the PR body has no Files section; list every changed file there"]
    assert len(problems("", ["a.py"])) == 1


def test_folders_and_globs_cover_what_is_under_them() -> None:
    body = body_with("- `packages/foz_api/tests/`\n- `transform/models/*.sql`")
    changed = [
        "packages/foz_api/tests/test_core.py",
        "packages/foz_api/tests/deep/test_x.py",
        "transform/models/a.sql",
    ]
    assert problems(body, changed) == []
    assert problems(body, ["transform/models/silver/a.sql"]) == [
        "`transform/models/silver/a.sql` changed but is not in Files; list it under "
        "Authorized additions with a reason"
    ]


def test_a_double_star_glob_crosses_folders() -> None:
    body = body_with("- `transform/models/**/*.sql`")
    assert problems(body, ["transform/models/silver/pncp/a.sql"]) == []


def test_a_folder_entry_without_a_slash_covers_only_that_path() -> None:
    body = body_with("- `packages/foz_api`")
    assert len(problems(body, ["packages/foz_api/a.py"])) == 1


def test_uv_lock_is_covered_when_a_pyproject_changed() -> None:
    body = body_with("- `packages/foz_api/pyproject.toml`")
    assert problems(body, ["packages/foz_api/pyproject.toml", "uv.lock"]) == []
    assert len(problems(body_with("- `a.py`"), ["a.py", "uv.lock"])) == 1


def test_bullets_may_carry_a_description_after_the_path() -> None:
    body = body_with("- `a.py`: new module\n* `b.py` - tweak")
    assert problems(body, ["a.py", "b.py"]) == []


def test_headings_are_matched_by_title_in_any_case_and_level() -> None:
    body = "### files\n\n- `a.py`\n\n### Authorized Additions\n\n- `b.py`: why\n"
    assert problems(body, ["a.py", "b.py"]) == []


def test_a_hash_line_inside_a_code_fence_does_not_end_the_section() -> None:
    body = "## Files\n\n```text\n# not a heading\n```\n\n- `a.py`\n"
    assert problems(body, ["a.py"]) == []


def test_a_none_line_under_authorized_additions_is_fine() -> None:
    body = body_with("- `a.py`", "None.")
    assert problems(body, ["a.py"]) == []


def run(
    tmp_path: Path, body: str, changed: list[str], env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    changed_file = tmp_path / "changed.txt"
    changed_file.write_text("\n".join(changed) + "\n")
    args = [sys.executable, str(SCRIPT), "--changed", str(changed_file)]
    if env is None:
        body_file = tmp_path / "body.md"
        body_file.write_text(body)
        args += ["--body-file", str(body_file)]
    return subprocess.run(args, capture_output=True, text=True, check=False, env=env)


def test_command_line_reads_the_body_file(tmp_path: Path) -> None:
    ok = run(tmp_path, body_with("- `a.py`"), ["a.py"])
    assert ok.returncode == 0
    bad = run(tmp_path, body_with("- `a.py`"), ["a.py", "b.py"])
    assert bad.returncode == 1
    assert "`b.py` changed but is not in Files" in bad.stderr


def test_command_line_reads_the_body_from_the_pr_body_variable(
    tmp_path: Path,
) -> None:
    result = run(tmp_path, "", ["a.py"], env={"PR_BODY": body_with("- `a.py`")})
    assert result.returncode == 0
    missing = run(tmp_path, "", ["a.py"], env={})
    assert missing.returncode == 1
    assert "no Files section" in missing.stderr


def test_changed_files_come_from_git_diff_against_the_base(tmp_path: Path) -> None:
    def git(*args: str) -> None:
        subprocess.run(
            [GIT, "-C", str(tmp_path), *args], check=True, capture_output=True
        )

    git("init", "-q", "-b", "main")
    git("config", "user.email", "t@example.com")
    git("config", "user.name", "t")
    (tmp_path / "a.py").write_text("a\n")
    git("add", ".")
    git("commit", "-q", "-m", "base")
    git("checkout", "-q", "-b", "feature")
    (tmp_path / "b.py").write_text("b\n")
    git("add", ".")
    git("commit", "-q", "-m", "change")
    body = tmp_path / "body.md"
    body.write_text(body_with("- `a.py`"))
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--base", "main", "--body-file", str(body)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert "`b.py` changed" in result.stderr
    assert "`a.py` changed" not in result.stderr
