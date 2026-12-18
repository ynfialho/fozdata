"""Render the gold row_hash macros with plain Jinja, outside dbt.

``transform/macros/gold_candidates.sql`` is loaded with an ``adapter.dispatch``
stand-in that picks the ``<target>__<name>`` variant, so tests can run the
canonical text of each kind on Postgres and DuckDB and ask which kind a column
type falls in.
"""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import jinja2

MACROS = Path(__file__).resolve().parents[3] / "transform" / "macros"
GOLD_MACROS = MACROS / "gold_candidates.sql"


class MacroReturnError(Exception):
    def __init__(self, value: Any) -> None:
        super().__init__()
        self.value = value


class CompilerError(Exception):
    pass


class Exceptions:
    def raise_compiler_error(self, message: str) -> None:
        raise CompilerError(message)


class Dispatcher:
    def __init__(self, target: str, namespace: dict[str, Any]) -> None:
        self.target = target
        self.namespace = namespace

    def dispatch(self, name: str) -> Callable[..., str]:
        return self.namespace[f"{self.target}__{name}"]


class Model:
    name = "gold_model"


def raise_return(value: Any) -> None:
    raise MacroReturnError(value)


def returning(macro: Callable[..., Any]) -> Callable[..., Any]:
    def call(*args: Any, **kwargs: Any) -> Any:
        try:
            return macro(*args, **kwargs)
        except MacroReturnError as stop:
            return stop.value

    return call


def gold_namespace(target: str) -> dict[str, Any]:
    """Return the gold macros by name, dispatching to ``target`` variants."""
    namespace: dict[str, Any] = {}
    environment = jinja2.Environment(extensions=["jinja2.ext.do"], autoescape=True)
    environment_globals: dict[str, Any] = environment.globals
    environment_globals["adapter"] = Dispatcher(target, namespace)
    environment_globals["return"] = raise_return
    environment_globals["exceptions"] = Exceptions()
    environment_globals["model"] = Model()
    module = environment.from_string(GOLD_MACROS.read_text(encoding="utf-8")).module
    for name in dir(module):
        if not name.startswith("_"):
            macro = getattr(module, name)
            namespace[name] = macro if "__" in name else returning(macro)
    return namespace


def gold_kind(type_name: str) -> str:
    """Return the row_hash kind of a column type, or raise CompilerError."""
    return str(
        gold_namespace("postgres")["gold_type_kind"]("column", type_name.lower())
    )


def gold_text(target: str, expression: str, kind: str) -> str:
    """Return the SQL of the canonical text of ``expression`` on ``target``."""
    return str(gold_namespace(target)["gold_text"](expression, kind)).strip()
