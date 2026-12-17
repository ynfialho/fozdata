"""Install the DuckDB extensions the lake needs, ahead of any connection."""

import sys

import duckdb
from foz_common.settings import Settings

from foz_lake.duckdb import LAKE_EXTENSIONS, extension_config


def install(settings: Settings) -> list[str]:
    """Install every lake extension into the configured directory."""
    con = duckdb.connect(config=extension_config(settings))
    try:
        for name in LAKE_EXTENSIONS:
            con.execute(f"INSTALL {name}")
    finally:
        con.close()
    return list(LAKE_EXTENSIONS)


def main() -> None:
    """Install the lake extensions and report which ones."""
    settings = Settings.load()
    names = install(settings)
    where = settings.lake_duckdb_extension_directory or "the DuckDB default directory"
    sys.stdout.write(f"installed {', '.join(names)} into {where}\n")


if __name__ == "__main__":
    main()
