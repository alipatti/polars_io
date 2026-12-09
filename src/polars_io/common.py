from collections.abc import Callable
from typing import ParamSpec

import polars as pl

DEFAULT_BATCH_SIZE = 50_000

P = ParamSpec("P")


def _make_eager(
    lazy_function: Callable[P, pl.LazyFrame],
) -> Callable[P, pl.DataFrame]:
    def f(*args: P.args, **kwargs: P.kwargs) -> pl.DataFrame:
        return lazy_function(*args, **kwargs).collect()

    f.__doc__ = f"""See `{__package__}.{getattr(lazy_function, "__name__")}`"""

    return f
