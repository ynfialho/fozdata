"""The ``page`` executor and the helpers of the portal it serves."""

import subprocess
import sys
from pathlib import Path
from typing import Any

import click
import pytest
from fake_source.site import CREDENTIALS, static_site
from lume_cli.main import build_cli
from lume_cli.verify.context import FAILED, PASSED, Context, Outcome, no_web
from lume_cli.verify.page import check
from lume_cli.verify.schema import PageItem
from lume_cli.verify.web_site import (
    CREDENTIAL_ENVS,
    SiteError,
    auth_env,
    clear_isr_cache,
    find_web_dir,
    free_ports,
    password_hash,
    portal,
    stop,
    verify_credentials,
    wait_until_up,
)
from lume_ingest.registry import Registry
from pydantic import ValidationError

MIN_MADE_UP_LENGTH = 24
MIN_SECRET_LENGTH = 32


def context(tmp_path: Path, credentials: tuple[str, str] | None = None) -> Context:
    base = build_cli(load=lambda: Registry(sources={}))
    return Context(
        base,
        Registry(sources={}),
        lambda: pytest.fail("no lake"),
        lambda: pytest.fail("no database"),
        web=lambda: static_site(credentials),
        screens_dir=tmp_path / "screens",
    )


def item(url: str, login: bool = True, **expect: Any) -> PageItem:
    return PageItem.model_validate(
        {"id": "web.t", "kind": "page", "url": url, "login": login, "expect": expect}
    )


def run(tmp_path: Path, url: str, **expect: Any) -> Outcome:
    return check(item(url, **expect), context(tmp_path))


def run_signed(
    tmp_path: Path,
    url: str,
    credentials: tuple[str, str] = CREDENTIALS,
    login: bool = True,
    **expect: Any,
) -> Outcome:
    return check(item(url, login, **expect), context(tmp_path, credentials))


def test_a_page_with_every_expectation_passes_and_is_screenshotted(
    tmp_path: Path, chromium: None
) -> None:
    outcome = run(
        tmp_path,
        "/",
        status=200,
        contains=["vendeu"],
        title_contains=["R$"],
        description_contains=["R$"],
        screenshot=True,
    )
    assert outcome == Outcome(PASSED)
    assert (tmp_path / "screens" / "web.t.png").stat().st_size > 0


def test_no_screenshot_is_written_unless_asked(tmp_path: Path, chromium: None) -> None:
    assert run(tmp_path, "/").status == PASSED
    assert not (tmp_path / "screens").exists()


def test_every_unmet_expectation_is_named(tmp_path: Path, chromium: None) -> None:
    outcome = run(
        tmp_path,
        "/bare",
        contains=["vendeu"],
        title_contains=["R$"],
        description_contains=["R$"],
    )
    assert outcome.status == FAILED
    assert outcome.reasons == (
        "text 'vendeu' not on the page",
        "title '' lacks 'R$'",
        "meta description '' lacks 'R$'",
    )


def test_a_missing_page_matches_its_expected_status(
    tmp_path: Path, chromium: None
) -> None:
    assert run(tmp_path, "/nope", status=404).status == PASSED
    outcome = run(tmp_path, "/nope")
    assert outcome.reasons == ("status 404, expected 200",)


def test_the_screenshot_option_is_off_by_default() -> None:
    assert item("/").expect.screenshot is False


def test_unknown_expectations_are_refused() -> None:
    with pytest.raises(ValidationError):
        item("/", titles=["x"])


def test_a_context_without_a_site_fails_with_a_usage_error() -> None:
    with pytest.raises(click.UsageError):
        no_web()


def test_a_missing_browser_fails_the_item_with_the_fix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PLAYWRIGHT_BROWSERS_PATH", str(tmp_path / "none"))
    outcome = run(tmp_path, "/")
    assert outcome.status == FAILED
    assert outcome.reasons == (
        "Chromium is not available; run `playwright install chromium`",
    )


def test_the_web_folder_is_found_in_an_ancestor(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    (repo / "web").mkdir(parents=True)
    (repo / "web" / "package.json").write_text("{}")
    nested = repo / "a" / "b"
    nested.mkdir(parents=True)
    assert find_web_dir(nested) == repo / "web"
    with pytest.raises(SiteError):
        find_web_dir(tmp_path)


def test_free_ports_are_distinct() -> None:
    ports = free_ports(5)
    assert len(set(ports)) == len(ports)
    assert all(port > 0 for port in ports)


def test_waiting_ends_when_the_server_answers() -> None:
    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        with static_site() as site:
            wait_until_up(int(site.base_url.rsplit(":", 1)[1]), process)
    finally:
        stop(process)


def test_waiting_fails_when_the_server_exits() -> None:
    process = subprocess.Popen([sys.executable, "-c", "pass"])
    process.wait()
    with pytest.raises(SiteError, match="exited with code 0"):
        wait_until_up(1, process)


def test_waiting_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("lume_cli.verify.web_site.START_TIMEOUT_SECONDS", 0.3)
    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        with pytest.raises(SiteError, match="did not open"):
            wait_until_up(1, process)
    finally:
        stop(process)


def test_stop_kills_a_process_that_ignores_termination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("lume_cli.verify.web_site.STOP_TIMEOUT_SECONDS", 0.5)
    code = (
        "import signal, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "print('ready', flush=True)\n"
        "time.sleep(30)\n"
    )
    process = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE)
    assert process.stdout is not None
    process.stdout.readline()
    stop(process)
    assert process.poll() is not None
    stop(process)


def test_the_isr_cache_is_cleared_but_the_built_pages_stay(tmp_path: Path) -> None:
    web = tmp_path / "web"
    fetches = web / ".next" / "cache" / "fetch-cache"
    route = web / ".next" / "server" / "app" / "fornecedor"
    fetches.mkdir(parents=True)
    (fetches / "entry").write_text("x")
    (route / "[cnpj]").mkdir(parents=True)
    (route / "123.html").write_text("x")
    (route / "123.rsc").write_text("x")
    (route / "[cnpj]" / "page.js").write_text("x")
    other = web / ".next" / "server" / "app" / "orgao"
    other.mkdir(parents=True)
    (other / "456.meta").write_text("x")
    clear_isr_cache(web)
    assert list(other.iterdir()) == []
    assert not fetches.exists()
    assert sorted(path.name for path in route.iterdir()) == ["[cnpj]"]
    assert (route / "[cnpj]" / "page.js").is_file()


def test_the_portal_needs_a_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "web").mkdir()
    (tmp_path / "web" / "package.json").write_text("{}")
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SiteError, match="is not built"), portal():
        pytest.fail("not started")


def test_the_portal_needs_pnpm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "web" / ".next").mkdir(parents=True)
    (tmp_path / "web" / "package.json").write_text("{}")
    (tmp_path / "web" / ".next" / "BUILD_ID").write_text("x")
    monkeypatch.chdir(tmp_path)

    def nothing(name: str) -> None:
        return None

    monkeypatch.setattr("lume_cli.verify.web_site.shutil.which", nothing)
    with pytest.raises(SiteError, match="pnpm is not installed"), portal():
        pytest.fail("not started")


def test_the_browser_signs_in_before_opening_a_protected_page(
    tmp_path: Path, chromium: None
) -> None:
    outcome = run_signed(tmp_path, "/privado", contains=["private"])
    assert outcome == Outcome(PASSED)


def test_wrong_credentials_fail_the_item(tmp_path: Path, chromium: None) -> None:
    outcome = run_signed(tmp_path, "/privado", credentials=(CREDENTIALS[0], "wrong"))
    assert outcome.status == FAILED
    assert outcome.reasons == ("signing in as 'ana' did not leave /entrar",)


def test_a_redirect_without_a_session_is_proven(tmp_path: Path, chromium: None) -> None:
    outcome = run_signed(
        tmp_path,
        "/privado",
        login=False,
        redirect_to="/entrar?next=%2Fprivado",
        contains=["Entrar"],
    )
    assert outcome == Outcome(PASSED)


def test_a_wrong_redirect_is_named(tmp_path: Path, chromium: None) -> None:
    outcome = run_signed(
        tmp_path, "/privado", login=False, redirect_to="/entrar", contains=["Entrar"]
    )
    assert len(outcome.reasons) == 1
    assert outcome.reasons[0].startswith("redirect to 'http://127.0.0.1:")
    assert outcome.reasons[0].endswith("/entrar?next=%2Fprivado', expected '/entrar'")
    signed = run_signed(tmp_path, "/privado", redirect_to="/entrar")
    assert signed.reasons == ("status 200, expected a 307 to /entrar",)


def test_the_page_signs_in_by_default_and_redirects_must_be_paths() -> None:
    assert item("/").login is True
    with pytest.raises(ValidationError):
        item("/", redirect_to="https://evil.example/")


def test_an_asset_check_needs_the_expected_status_and_content_type(
    tmp_path: Path, chromium: None
) -> None:
    assert run(tmp_path, "/", content_type="text/html").status == PASSED
    wrong = run(tmp_path, "/", content_type="image/")
    assert wrong.status == FAILED
    assert wrong.reasons == (
        "content type 'text/html; charset=utf-8', expected 'image/'",
    )


def test_an_asset_check_fails_on_a_redirect_instead_of_following_it(
    tmp_path: Path, chromium: None
) -> None:
    outcome = run_signed(tmp_path, "/privado", login=False, content_type="text/html")
    assert outcome.status == FAILED
    assert outcome.reasons == ("status 307, expected 200",)
    signed = run_signed(tmp_path, "/privado", content_type="text/html")
    assert signed.status == PASSED


def test_an_asset_check_does_not_render_the_page(
    tmp_path: Path, chromium: None
) -> None:
    outcome = run(tmp_path, "/nope", status=404, content_type="text/html")
    assert outcome == Outcome(PASSED)
    assert not (tmp_path / "screens").exists()


def test_a_content_type_cannot_go_with_rendered_expectations() -> None:
    extras: list[dict[str, Any]] = [
        {"contains": ["x"]},
        {"title_contains": ["x"]},
        {"description_contains": ["x"]},
        {"redirect_to": "/entrar"},
        {"screenshot": True},
    ]
    for extra in extras:
        with pytest.raises(ValidationError):
            item("/", content_type="image/", **extra)


def test_the_password_hash_matches_the_portal_format() -> None:
    salt = bytes(range(16))
    stored = password_hash("pw", salt)
    assert stored == (
        "pbkdf2_sha256$210000$AAECAwQFBgcICQoLDA0ODw$"
        "wkhdQ1kgUE2p9E8L3tPiNpxXEnMmAwHaXfLeo-0YT4c"
    )
    assert password_hash("pw") != password_hash("pw")


def test_credentials_come_from_the_environment_or_are_made_up() -> None:
    assert verify_credentials(dict(zip(CREDENTIAL_ENVS, ("u", "p"), strict=True))) == (
        "u",
        "p",
    )
    user, password = verify_credentials({})
    assert user == "lume-verify"
    assert len(password) >= MIN_MADE_UP_LENGTH
    assert verify_credentials({})[1] != password


def test_the_portal_gets_a_hash_and_a_secret_never_the_password() -> None:
    env = auth_env(("u", "plain-password"))
    assert env["LUME_PORTAL_AUTH_USER"] == "u"
    assert env["LUME_PORTAL_AUTH_PASSWORD_HASH"].startswith("pbkdf2_sha256$210000$")
    assert len(env["LUME_PORTAL_SESSION_SECRET"]) >= MIN_SECRET_LENGTH
    assert "plain-password" not in "".join(env.values())
