"""
.. include:: ../../README.md
   :start-line: 1
"""  # noqa

import importlib.metadata
from collections.abc import Callable
from typing import ParamSpec

import polars as pl

from polars_io.fixed_width import scan_fwf

__version__ = importlib.metadata.version("polars_io")

__docformat__ = "numpy"

P = ParamSpec("P")


def _make_eager(
    lazy_function: Callable[P, pl.LazyFrame],
) -> Callable[P, pl.DataFrame]:
    def f(*args: P.args, **kwargs: P.kwargs) -> pl.DataFrame:
        return lazy_function(*args, **kwargs).collect()

    f.__doc__ = f"""See `{__package__}.{getattr(lazy_function, "__name__")}`"""

    return f


read_fwf = _make_eager(scan_fwf)

__all__ = [
    "scan_fwf",
    "read_fwf",
]
