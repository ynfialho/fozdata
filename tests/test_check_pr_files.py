"""scripts/check_pr_files.py: a PR changes only files its body lists."""

import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path
from types import ModuleType

REPO = Path(__file__).resolve().parents[1]
SCRIPTS = REPO / "scripts"
SCRIPT = SCRIPTS / "check_pr_files.py"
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
    sys.path.insert(0, str(SCRIPTS))
    spec = importlib.util.spec_from_file_location("check_pr_files", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["check_pr_files"] = module
    spec.loader.exec_module(module)
    return module


check_pr_files = load()
parse_entries = sys.modules["file_entries"].parse_entries


def problems(body: str, changed: list[str]) -> list[str]:
    return check_pr_files.find_problems(body, changed)


def body_with(files: str, additions: str | None = None) -> str:
    text = f"## Files\n\n{files}\n"
    if additions is not None:
        text += f"\n## Authorized additions\n\n{additions}\n"
    return text + "\n## Acceptance commands\n"


def not_listed(path: str) -> str:
    return (
        f"`{path}` changed but is not in Files; list it under "
        "Authorized additions with a reason"
    )


def test_the_fixture_is_the_changed_files_of_pr_57() -> None:
    assert LAKE_BRONZE in PR57
    assert "uv.lock" in PR57
    assert len(PR57) == PR57_FILES


def test_a_missing_file_in_files_is_flagged_for_pr_57() -> None:
    body = BODY_FOR_PR57.split("## Authorized additions", maxsplit=1)[0]
    assert problems(body, PR57) == [not_listed(LAKE_BRONZE)]


def test_the_same_file_under_authorized_additions_with_a_reason_passes() -> None:
    assert problems(BODY_FOR_PR57, PR57) == []


def test_an_authorized_addition_without_a_reason_fails() -> None:
    body = BODY_FOR_PR57.replace(": the sources need the views to resolve", "")
    found = problems(body, PR57)
    assert any("has no reason" in line for line in found)
    assert not any(not_listed(LAKE_BRONZE) == line for line in found[1:])


def test_an_empty_note_after_the_colon_fails() -> None:
    body = body_with("- `a.py`", "- `b.py`:   ")
    assert any("has no reason" in line for line in problems(body, ["a.py", "b.py"]))


def test_a_body_without_a_files_section_fails() -> None:
    found = problems("## What changed\n\n- `a.py`: x\n", ["a.py"])
    assert found == ["the PR body has no Files section; list every changed file there"]
    assert len(problems("", ["a.py"])) == 1


def test_a_single_star_glob_does_not_cover_a_subfolder() -> None:
    body = body_with("- `transform/models/*.sql`")
    assert problems(body, ["transform/models/a.sql"]) == []
    nested = "transform/models/silver/a.sql"
    assert problems(body, [nested]) == [not_listed(nested)]


def test_a_double_star_glob_crosses_folders() -> None:
    body = body_with("- `transform/models/**/*.sql`")
    assert problems(body, ["transform/models/silver/pncp/a.sql"]) == []


def test_folders_cover_what_is_under_them_and_bare_names_only_themselves() -> None:
    body = body_with("- `packages/foz_api/tests/`")
    assert problems(body, ["packages/foz_api/tests/deep/test_x.py"]) == []
    bare = body_with("- `packages/foz_api`")
    assert len(problems(bare, ["packages/foz_api/a.py"])) == 1


def test_uv_lock_is_covered_when_a_pyproject_changed() -> None:
    body = body_with("- `packages/foz_api/pyproject.toml`")
    assert problems(body, ["packages/foz_api/pyproject.toml", "uv.lock"]) == []
    assert len(problems(body_with("- `a.py`"), ["a.py", "uv.lock"])) == 1


def test_markers_and_notes_follow_the_path() -> None:
    body = body_with(
        "- `a.py` (new): new module\n- `b.py` (new) (dbt tests)\n- `c.py`:why"
    )
    assert problems(body, ["a.py", "b.py", "c.py"]) == []


def test_backticks_and_slashes_in_a_note_are_never_paths() -> None:
    body = body_with("- `a.py`: serves `/v1/companies` as text/csv and `b.py`")
    assert problems(body, ["a.py"]) == []
    assert problems(body, ["a.py", "b.py"]) == [not_listed("b.py")]
    assert problems(body, ["a.py", "v1/companies"]) == [not_listed("v1/companies")]


def test_a_comma_separated_bullet_is_rejected_with_a_clear_message() -> None:
    found = problems(body_with("- `a.py`, `b.py`"), ["a.py", "b.py"])
    assert any("one path per bullet" in line for line in found)
    assert any("`- `a.py`, `b.py``" in line for line in found)


def test_a_line_that_is_not_a_bullet_is_rejected() -> None:
    body = body_with("- `a.py`\nNone.\n")
    assert any(
        "`None.` is not a file bullet" in line for line in problems(body, ["a.py"])
    )


def test_headings_are_matched_by_title_in_any_case_and_level() -> None:
    body = "### files\n\n- `a.py`\n\n### Authorized Additions\n\n- `b.py`: why\n"
    assert problems(body, ["a.py", "b.py"]) == []


def test_a_hash_line_inside_a_code_fence_does_not_end_the_section() -> None:
    body = "## Files\n\n```text\n# not a heading\n```\n- `a.py`\n"
    found = problems(body, ["a.py"])
    assert all("not a file bullet" in line for line in found)


def test_a_missing_authorized_additions_section_is_fine() -> None:
    assert problems(body_with("- `a.py`"), ["a.py"]) == []


def test_html_comments_are_ignored_including_multi_line_ones() -> None:
    body = body_with(
        "<!-- explanation\nspanning lines with `x.py` -->\n- `a.py`\n<!-- one -->"
    )
    assert problems(body, ["a.py"]) == []
    assert problems(body, ["a.py", "x.py"]) == [not_listed("x.py")]


def test_an_unterminated_comment_hides_the_rest_of_the_section() -> None:
    body = "## Files\n\n- `a.py`\n<!-- never closed\n- `b.py`\n"
    assert problems(body, ["a.py", "b.py"]) == [not_listed("b.py")]


def test_the_real_pr_template_filled_in_passes() -> None:
    template = (REPO / ".claude/templates/pr-body.md").read_text()
    body = (
        template.replace("- `<new path>` (new)", "- `new_file.py` (new)")
        .replace("- `<folder>/`", "- `some/folder/`")
        .replace("- `<path>`: why the task needed it\n", "")
        .replace("- `<path>`\n", "- `existing.py`\n", 1)
    )
    assert problems(body, ["existing.py", "new_file.py", "some/folder/x.py"]) == []
    assert problems(body, ["existing.py", "other.py"]) == [not_listed("other.py")]


def test_the_unfilled_pr_template_is_not_silently_accepted() -> None:
    template = (REPO / ".claude/templates/pr-body.md").read_text()
    found = problems(template, ["existing.py"])
    assert found == [not_listed("existing.py")]


def test_a_reason_on_the_indented_line_after_the_bullet_counts() -> None:
    body = body_with(
        "- `a.py`", "- `b.py`\n    the card forgot it\n    and the next line"
    )
    assert problems(body, ["a.py", "b.py"]) == []
    entries, errors = parse_entries(["- `b.py`", "    first", "    second"])
    assert errors == []
    assert entries[0].note == "first second"


def test_a_nested_bullet_with_a_path_is_an_error() -> None:
    body = body_with("- `a.py`\n  - `b.py`: nested")
    found = problems(body, ["a.py", "b.py"])
    assert any("is a nested bullet" in line for line in found)
    assert not_listed("b.py") in found


def test_a_nested_bullet_in_a_card_is_an_error_too() -> None:
    entries, errors = parse_entries(["  - `a.py`", "      - `b.py`"])
    assert [entry.path for entry in entries] == ["a.py"]
    assert len(errors) == 1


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
    assert run(tmp_path, body_with("- `a.py`"), ["a.py"]).returncode == 0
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


def git(repo: Path, *args: str) -> None:
    subprocess.run([GIT, "-C", str(repo), *args], check=True, capture_output=True)


def init_repo(repo: Path) -> None:
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.email", "t@example.com")
    git(repo, "config", "user.name", "t")
    git(repo, "config", "core.quotepath", "true")


def commit(repo: Path, message: str) -> None:
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", message)


def run_in_repo(
    repo: Path, body: str, env: dict[str, str], *args: str
) -> subprocess.CompletedProcess[str]:
    body_file = repo.parent / f"{repo.name}-body.md"
    body_file.write_text(body)
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--body-file", str(body_file), *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )


def test_a_rename_out_of_an_unlisted_folder_flags_the_old_path(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    (repo / "old").mkdir(parents=True)
    init_repo(repo)
    (repo / "old" / "a.py").write_text("print(1)\n" * 20)
    commit(repo, "base")
    git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(repo, "checkout", "-q", "-b", "feature")
    (repo / "new").mkdir()
    git(repo, "mv", "old/a.py", "new/a.py")
    commit(repo, "move")
    result = run_in_repo(repo, body_with("- `new/`"), {})
    assert result.returncode == 1
    assert not_listed("old/a.py") in result.stderr
    assert "new/a.py" not in result.stderr


def test_a_non_ascii_file_name_is_compared_unquoted(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    init_repo(repo)
    (repo / "base.txt").write_text("x\n")
    commit(repo, "base")
    git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(repo, "checkout", "-q", "-b", "feature")
    (repo / "relatório ação.py").write_text("x\n")
    commit(repo, "add")
    ok = run_in_repo(repo, body_with("- `relatório ação.py` (new)"), {})
    assert ok.returncode == 0, ok.stderr
    bad = run_in_repo(repo, body_with("- `base.txt`"), {})
    assert bad.returncode == 1
    assert not_listed("relatório ação.py") in bad.stderr


def test_the_base_comes_from_base_ref_so_a_stacked_pr_uses_its_own(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    init_repo(repo)
    (repo / "base.txt").write_text("x\n")
    commit(repo, "base")
    git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(repo, "checkout", "-q", "-b", "parent")
    (repo / "parent.py").write_text("x\n")
    commit(repo, "parent change")
    git(repo, "update-ref", "refs/remotes/origin/parent", "HEAD")
    git(repo, "checkout", "-q", "-b", "child")
    (repo / "child.py").write_text("x\n")
    commit(repo, "child change")
    body = body_with("- `child.py` (new)")
    stacked = run_in_repo(repo, body, {"BASE_REF": "parent"})
    assert stacked.returncode == 0, stacked.stderr
    against_main = run_in_repo(repo, body, {"BASE_REF": "main"})
    assert against_main.returncode == 1
    assert not_listed("parent.py") in against_main.stderr
    default = run_in_repo(repo, body, {})
    assert default.returncode == 1
    assert not_listed("parent.py") in default.stderr
