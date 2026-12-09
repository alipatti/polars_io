# polars_io

Lazily read fixed-width files
(`.txt`, `.dat`, etc.) in [`polars`](https://pola.rs).

## Installation

```bash
pip install polars_io
# Or:
uv add polars_io
```

## Usage

```python
import polars as pl
import polars_io as pio

# Lazily load a fixed-width file.
col_locations = {"year": (10, 14), "population": (14, 20)}
lf = pio.scan_fwf("populations.txt", col_locations)

# Or give (name, width) pairs in file order.
col_widths = [(None, 10), ("year", 4), ("population", 6)]
lf = pio.scan_fwf("populations.txt", col_widths)

# Get its schema.
lf.collect_schema()

# Take a look at the first few rows.
lf.head().collect()

# Projection and predicate pushdown work!
(
    lf.filter(pl.col("year").is_between(2000, 2010))
    .select(pl.col("population").mean())
    .collect()
)

# Eager versions of all functions are also available.
pio.read_fwf("populations.txt", col_locations)
```

See [the documentation](https://alipatti.com/polars_io) for more info.

## SAS and Stata Files

Versions after 0.5.0 no longer read SAS or Stata files.
Use one of these instead:

- [`polars_readstat`](https://github.com/jrothbaum/polars_readstat)
  for `.sas7bdat` and `.dta` files.
- [`pyreadstat`](https://github.com/Roche/pyreadstat) with
  `output_format="polars"` for `.xpt` files.

Pin `polars_io==0.5.0` to keep the old readers.

## Newline-Delimited Files

Versions after 0.5.0 no longer include `scan_lines` and `read_lines`.
Use the built-in `pl.scan_lines` and `pl.read_lines` instead.
