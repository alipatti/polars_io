from collections.abc import Mapping, Sequence
from itertools import accumulate
from pathlib import Path
from typing import no_type_check

import polars as pl
from beartype import beartype
from beartype.door import is_bearable
from polars._typing import PolarsDataType

from polars_io.common import _make_eager

# ways to specify column locations
NameStartEnd = Mapping[str, tuple[int, int]]
NameLength = Sequence[tuple[str | None, int]]  # none as name => discard

ColLocations = NameStartEnd | NameLength


@beartype
@no_type_check
def _standardize_col_locations(locs: ColLocations) -> NameStartEnd:
    if is_bearable(locs, NameStartEnd):
        return locs

    if is_bearable(locs, NameLength):
        names, lengths = zip(*locs)

        locations = [
            (end - length, end) for end, length in zip(accumulate(lengths), lengths)
        ]

        return {name: loc for name, loc in zip(names, locations) if name is not None}


RAW_LINE = "raw"


def _extract_columns(
    col_locations: NameStartEnd,
    *,
    strip_whitespace: bool,
) -> list[pl.Expr]:
    def extract(start: int, end: int) -> pl.Expr:
        field = pl.col(RAW_LINE).str.slice(start, end - start)

        return field.str.strip_chars().replace("", None) if strip_whitespace else field

    return [
        extract(start, end).alias(name) for name, (start, end) in col_locations.items()
    ]


def _infer_schema(lf: pl.LazyFrame, n_rows: int) -> pl.Schema:
    # polars only exposes its type inference through the csv reader,
    # so round-trip a sample of rows through csv
    # see: https://github.com/pola-rs/polars/issues/2043
    return pl.read_csv(lf.head(n_rows).collect().write_csv().encode()).schema


def scan_fwf(
    file: str | Path,
    cols: ColLocations,
    infer_schema: bool = True,
    infer_schema_length: int = 100,
    *,
    strip_whitespace: bool = True,
    schema_overrides: Mapping[str, PolarsDataType] | None = None,
    **kwargs,
) -> pl.LazyFrame:
    """
    Lazily read from a fixed width file.

    Parameters
    ----------
    file
        The file to read.

    cols
        The locations of the relevant columns in the fixed-width file. Either a mapping from column names to `(start, end)` pairs or a sequence of `(name, width)` pairs.

    infer_schema
        Whether to infer column types from the first `infer_schema_length` rows. If false, read every column as a string.

    infer_schema_length
        The number of rows to use for schema inference.

    strip_whitespace
        Whether to strip leading and trailing whitespace from each field and read blank fields as null. If false, padded numbers are read as strings.

    schema_overrides
        Data types for specific columns, taking precedence over inferred types.

    kwargs
        Other kwargs to pass to [`pl.scan_lines`](https://docs.pola.rs/api/python/stable/reference/api/polars.scan_lines.html).
    """
    col_locations = _standardize_col_locations(cols)

    lf = pl.scan_lines(file, name=RAW_LINE, **kwargs).select(
        _extract_columns(col_locations, strip_whitespace=strip_whitespace)
    )

    inferred = _infer_schema(lf, infer_schema_length) if infer_schema else {}

    return lf.cast({**inferred, **(schema_overrides or {})})


read_fwf = _make_eager(scan_fwf)
