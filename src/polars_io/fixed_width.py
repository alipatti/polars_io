from collections.abc import Mapping, Sequence
from itertools import accumulate
from pathlib import Path

import polars as pl
from polars._typing import PolarsDataType

# ways to specify column locations
NameStartEnd = Mapping[str, tuple[int, int]]
NameLength = Sequence[tuple[str | None, int]]  # none as name => discard

ColLocations = NameStartEnd | NameLength


def _standardize_col_locations(locs: ColLocations) -> NameStartEnd:
    if isinstance(locs, Mapping):
        return locs

    if isinstance(locs, Sequence) and not isinstance(locs, str):
        names, lengths = zip(*locs)

        return {
            name: (end - length, end)
            for name, length, end in zip(names, lengths, accumulate(lengths))
            if name is not None
        }

    raise TypeError(
        "Column locations must be a mapping of name to (start, end) "
        f"or a sequence of (name, width) pairs, not {type(locs).__name__}."
    )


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


def _parse(name: str, dtype: PolarsDataType) -> pl.Expr:
    # polars can't cast strings to booleans or temporal types
    col = pl.col(name)

    if dtype == pl.Boolean:
        return col.str.to_lowercase() == "true"

    if dtype.is_temporal():
        return col.str.strptime(dtype)

    return col.cast(dtype)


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
        The locations of the relevant columns in the fixed-width file. Either a mapping from column names to `(start, end)` pairs or a sequence of `(name, width)` pairs. Positions are zero-indexed character offsets and `end` is exclusive.

    infer_schema
        Whether to infer column types from the first `infer_schema_length` rows. If false, read every column as a string.

    infer_schema_length
        The number of rows to use for schema inference.

    strip_whitespace
        Whether to strip leading and trailing whitespace from each field and read blank fields as null. If false, padded numbers are read as strings.

    schema_overrides
        Data types for specific columns, taking precedence over inferred types. For example, use `pl.String` to keep leading zeros.

    kwargs
        Other kwargs to pass to `pl.scan_lines`.
    """
    col_locations = _standardize_col_locations(cols)

    lf = pl.scan_lines(file, name=RAW_LINE, **kwargs).select(
        _extract_columns(col_locations, strip_whitespace=strip_whitespace)
    )

    inferred = _infer_schema(lf, infer_schema_length) if infer_schema else {}

    schema = {**inferred, **(schema_overrides or {})}

    return lf.with_columns(_parse(name, dtype) for name, dtype in schema.items())
