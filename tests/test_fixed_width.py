from pathlib import Path

import polars as pl
import pytest
from polars._typing import PolarsDataType
from polars.testing import assert_frame_equal

import polars_io

DATA = Path(__file__).parent / "data"

# column locations and expected types for each checked-in file
# see tests/data/README.md for sources
FIXTURES: dict[str, dict[str, tuple[tuple[int, int], PolarsDataType]]] = {
    "ghcnd-stations": {
        "id": ((0, 11), pl.String),
        "latitude": ((12, 20), pl.Float64),
        "longitude": ((21, 30), pl.Float64),
        "elevation": ((31, 37), pl.Float64),
        "state": ((38, 40), pl.String),
        "name": ((41, 71), pl.String),
        "gsn_flag": ((72, 75), pl.String),
        "hcn_crn_flag": ((76, 79), pl.String),
        "wmo_id": ((80, 85), pl.Int64),
    },
    "ghcnd-countries": {
        "code": ((0, 2), pl.String),
        "name": ((3, 64), pl.String),
    },
    "seer-ma": {
        "year": ((0, 4), pl.Int64),
        "state": ((4, 6), pl.String),
        "state_fips": ((6, 8), pl.Int64),
        "county_fips": ((8, 11), pl.Int64),
        "race": ((13, 14), pl.Int64),
        "origin": ((14, 15), pl.Int64),
        "sex": ((15, 16), pl.Int64),
        "age": ((16, 18), pl.Int64),
        "population": ((18, 26), pl.Int64),
    },
}


def col_locations(name: str) -> dict[str, tuple[int, int]]:
    return {col: location for col, (location, _) in FIXTURES[name].items()}


@pytest.mark.parametrize("name", FIXTURES)
def test_fwf_matches_expected_values(name: str):
    """Read real-world files into the values and types recorded alongside them."""
    schema = {col: dtype for col, (_, dtype) in FIXTURES[name].items()}

    assert_frame_equal(
        polars_io.read_fwf(DATA / f"{name}.txt", col_locations(name)),
        pl.read_csv(DATA / f"{name}.expected.csv", schema=schema),
    )


def test_fwf_n_rows_limits_rows_read():
    """Read only the first `n_rows` rows when asked."""
    file, cols = DATA / "seer-ma.txt", col_locations("seer-ma")

    assert_frame_equal(
        polars_io.read_fwf(file, cols, n_rows=100),
        polars_io.read_fwf(file, cols).head(100),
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


def test_fwf_parses_booleans_and_dates(tmp_path: Path):
    """Read inferred booleans and overridden dates, which polars cannot cast to."""
    file = tmp_path / "typed.txt"
    file.write_text("true 2020-01-02\nFALSE2021-03-04\n               \n")

    df = polars_io.read_fwf(
        file,
        {"flag": (0, 5), "day": (5, 15)},
        schema_overrides={"day": pl.Date},
    )

    assert df.schema == {"flag": pl.Boolean, "day": pl.Date}
    assert df.get_column("flag").to_list() == [True, False, None]
    assert df.get_column("day").dt.year().to_list() == [2020, 2021, None]
