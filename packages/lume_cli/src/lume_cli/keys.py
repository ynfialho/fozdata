"""``lume keys``: issue API keys for accounts on a plan."""

import asyncio
import json
from collections.abc import Callable
from dataclasses import asdict

import asyncpg
import click
from lume_api.core.auth import Environment, IssuedKey, KeyIssueError, create_key
from lume_api.migrations import migrate
from lume_common.settings import Settings

DsnFactory = Callable[[], str]


def dsn_from_settings() -> str:
    """Return the database configured by LUME_DATABASE_URL."""
    return Settings.load().database_url


async def issue(
    dsn: str, account: str, plan: str, environment: Environment
) -> IssuedKey:
    """Apply billing migrations, then create a key for ``account``."""
    connection = await asyncpg.connect(dsn)
    try:
        await migrate(connection)
        return await create_key(connection, account, plan, environment)
    finally:
        await connection.close()


def keys_command(dsn_factory: DsnFactory = dsn_from_settings) -> click.Group:
    """Return the ``lume keys`` command group."""

    @click.group(name="keys")
    def keys() -> None:
        """Manage API keys."""

    @keys.command(name="create")
    @click.option("--account", required=True, help="Account name; created if new.")
    @click.option(
        "--plan",
        required=True,
        help="Plan id in billing.plans (free, essential, pro, scale).",
    )
    @click.option("--test", "test_key", is_flag=True, help="Issue a lume_test_ key.")
    def create(account: str, plan: str, test_key: bool) -> None:
        """Create an API key. The key is printed once and never stored."""
        environment: Environment = "test" if test_key else "live"
        try:
            issued = asyncio.run(issue(dsn_factory(), account, plan, environment))
        except KeyIssueError as error:
            raise click.ClickException(str(error)) from error
        except (OSError, asyncpg.PostgresError) as error:
            msg = f"cannot create the key: {error}"
            raise click.ClickException(msg) from error
        print(json.dumps(asdict(issued)), flush=True)
        click.echo("Store the key now: it is shown only once.", err=True)

    return keys
