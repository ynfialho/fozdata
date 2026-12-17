from collections.abc import Callable
from types import SimpleNamespace
from typing import Any


def dispatch(name: str) -> Callable[..., str]:
    def render(expression: Any, *_: Any) -> str:
        return str(expression)

    return render


def get_columns_in_relation(relation: Any) -> list[SimpleNamespace]:
    return [SimpleNamespace(name="row_hash")]


def quote(identifier: str) -> str:
    return f'"{identifier}"'
