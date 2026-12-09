import gzip
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
import requests
from polars.testing import assert_frame_equal

import polars_io

URL = "https://seer.cancer.gov/popdata/yr1969_2024.20ages/ma.1969_2024.20ages.txt.gz"

COL_LENGTHS = {
    "Year": (0, 4),
    "State postal abbreviation": (4, 6),
    "State FIPS code": (6, 8),
    "County FIPS code": (8, 11),
    "Race": (13, 14),
    "Origin": (14, 15),
    "Sex": (15, 16),
    "Age": (16, 18),
    "Population": (18, 26),
}


def test_fwf(data=Path("./data/fwf/seer.txt")):
    if not data.exists():
        with requests.get(URL) as r:
            print("Getting SEER data")
            data.parent.mkdir(exist_ok=True, parents=True)
            data.write_bytes(gzip.decompress(r.content))

    ours = polars_io.read_fwf(data, COL_LENGTHS)
    pandas = pl.from_pandas(
        pd.read_fwf(data, colspecs=list(COL_LENGTHS.values()), header=None)
    )

    pandas.columns = list(COL_LENGTHS.keys())

    assert_frame_equal(ours, pandas)

    assert_frame_equal(
        polars_io.read_fwf(data, COL_LENGTHS, n_rows=1000),
        polars_io.read_fwf(data, COL_LENGTHS).head(1000),
    )


PADDED_COLS = {"id": (0, 4), "amount": (4, 8), "name": (8, 12)}


@pytest.fixture
def padded_file(tmp_path: Path) -> Path:
    """A file with space-padded numbers, padded strings and a blank field."""
    file = tmp_path / "padded.txt"
    file.write_text("0012 1.5  ab\n  7 2    c  \n 345    de  \n")

    return file


def test_fwf_strips_whitespace_by_default(padded_file: Path):
    """Infer numeric types from padded fields and read blank fields as null."""
    expected = pl.DataFrame(
        {
            "id": [12, 7, 345],
            "amount": [1.5, 2.0, None],
            "name": ["ab", "c", "de"],
        }
    )

    assert_frame_equal(polars_io.read_fwf(padded_file, PADDED_COLS), expected)


def test_fwf_keeps_whitespace_when_asked(padded_file: Path):
    """Leave fields untouched when `strip_whitespace` is false."""
    expected = pl.DataFrame(
        {
            "id": ["0012", "  7 ", " 345"],
            "amount": [" 1.5", "2   ", "    "],
            "name": ["  ab", " c  ", "de  "],
        }
    )

    assert_frame_equal(
        polars_io.read_fwf(padded_file, PADDED_COLS, strip_whitespace=False),
        expected,
    )


@pytest.mark.parametrize("infer_schema", [True, False])
def test_fwf_schema_overrides_take_precedence(padded_file: Path, infer_schema: bool):
    """Apply `schema_overrides` with and without schema inference."""
    df = polars_io.read_fwf(
        padded_file,
        PADDED_COLS,
        infer_schema=infer_schema,
        schema_overrides={"id": pl.String},
    )

    assert df.get_column("id").to_list() == ["0012", "7", "345"]
    assert df.schema["amount"] == (pl.Float64 if infer_schema else pl.String)


def test_fwf_accepts_name_width_pairs(padded_file: Path):
    """Read the same frame from `(name, width)` pairs as from `(start, end)` pairs."""
    widths = [("id", 4), ("amount", 4), ("name", 4)]

    assert_frame_equal(
        polars_io.read_fwf(padded_file, widths),
        polars_io.read_fwf(padded_file, PADDED_COLS),
    )


def test_fwf_skips_unnamed_fields(padded_file: Path):
    """Discard fields whose name is `None`."""
    df = polars_io.read_fwf(padded_file, [("id", 4), (None, 4), ("name", 4)])

    assert df.columns == ["id", "name"]
    assert df.get_column("name").to_list() == ["ab", "c", "de"]


def test_fwf_rejects_invalid_column_locations(padded_file: Path):
    """Raise a `TypeError` for column locations of an unsupported type."""
    with pytest.raises(TypeError, match="Column locations"):
        polars_io.read_fwf(padded_file, "id")  # type: ignore
