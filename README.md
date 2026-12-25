# sdmx-client

Read SDMX 2.1 REST APIs (OECD, Eurostat, ECB, ILO, BIS, ...) in Python and turn any dataflow into the same four Parquet files.

```bash
pip install "sdmx-client[convert]"
```

Python 3.11 or later. No dependencies; `convert` needs DuckDB (`sdmx-client[convert]`).

```python
from pathlib import Path
import sdmx_client as sdmx

source = sdmx.Source("https://data-api.ecb.europa.eu/service", data_accept="text/csv")
flow = next(f for f in sdmx.dataflows(source) if f.id == "EXR")
sdmx.download(source, flow, Path("exr.csv"), key="A.JPY.EUR.SP00.A")
sdmx.convert(Path("exr.csv"), sdmx.structure(source, flow), Path("exr"), flow)
```

| File | Columns |
|---|---|
| `series` | dataflow, series_key, dimensions, attributes |
| `observations` | dataflow, series_key, time_period, value, attributes |
| `dimensions` | dataflow, position, dimension, name |
| `codes` | dataflow, dimension, code, name |

`Source` waits 3 seconds between requests; change it with `interval`.

## Development

```bash
uv sync
uv run pytest
```

## Release

Raise `version` in `pyproject.toml` with `uv version <version>` in the pull request. Merging it uploads that version to PyPI and creates the GitHub release. A merge that keeps the version releases nothing.

## License

MIT
