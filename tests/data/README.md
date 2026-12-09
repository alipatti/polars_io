# Test Data

Real-world fixed-width files and the values they should parse to.

| File                  | Source                                                                                    | Contents                                           |
| --------------------- | ----------------------------------------------------------------------------------------- | -------------------------------------------------- |
| `ghcnd-stations.txt`  | [NOAA GHCN-Daily](https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-stations.txt)       | Every 260th line of the station list.              |
| `ghcnd-countries.txt` | [NOAA GHCN-Daily](https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-countries.txt)      | The full country code list.                        |
| `seer-ma.txt`         | [NCI SEER](https://seer.cancer.gov/popdata/yr1969_2024.20ages/ma.1969_2024.20ages.txt.gz) | Every 100th line of the Massachusetts populations. |

Column layouts come from the
[GHCN-Daily readme](https://www.ncei.noaa.gov/pub/data/ghcn/daily/readme.txt)
and the
[SEER population data dictionary](https://seer.cancer.gov/popdata/popdic.html).

The files were downloaded on 2026-12-08.
They cover space-padded numbers, blank fields, lines of unequal length
(`ghcnd-countries.txt`), and CRLF line endings (`seer-ma.txt`).

Each `*.expected.csv` holds the output of `pandas.read_fwf` on the matching
file, with every column read as a string and blank fields left empty.
Do not edit the `.txt` files:
whitespace and line endings are part of the test.
