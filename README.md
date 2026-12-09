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

# lazily load a fixed-width file.
col_locations = {"year": (10, 14), "population": (14, 20)}
lf = pio.scan_fwf("populations.txt", col_locations)

# or give (name, width) pairs in file order.
col_widths = [(None, 10), ("year", 4), ("population", 6)]
lf = pio.scan_fwf("populations.txt", col_widths)

# get its schema.
lf.collect_schema()

# take a look at the first few rows.
lf.head().collect()

# projection and predicate pushdown work!
(
    lf.filter(pl.col("year").is_between(2000, 2010))
    .select(pl.col("population").mean())
    .collect()
)

# eager versions of all functions are also available.
pio.read_fwf("populations.txt", col_locations)

# see the docstring for other options.
help(pio.scan_fwf)
```

## Related Projects

Previous versions of this package provided other IO formats.
These are now covered by other projects:

- [`ffwf`](https://github.com/abstractqqq/ffwf) reads
  and writes fixed-width files with via Rust core.
  It's much heavier, but it likely faster for compliant files.
- [`polars_readstat`](https://github.com/jrothbaum/polars_readstat)
  and [`pyreadstat`](https://github.com/Roche/pyreadstat) both read SAS,
  Stata, and SPSS files into Polars.
- `pl.scan_lines` and `pl.read_lines` are now built into `polars`.
