"""
.. include:: ../../README.md
   :start-line: 1
"""  # noqa

import importlib.metadata

from polars_io.fixed_width import read_fwf, scan_fwf

__version__ = importlib.metadata.version("polars_io")

__docformat__ = "numpy"


__all__ = [
    "scan_fwf",
    "read_fwf",
]
