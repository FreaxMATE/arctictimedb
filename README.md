# ArcticTimeDB

**ArcticTimeDB** is a lightweight temporal series layer on top of [ArcticDB](https://github.com/man-group/ArcticDB), providing a three-dimensional time model for time series data:

- **valid_time** — when the data point is valid (DataFrame index)
- **known_time** — when the data was first known (ArcticDB version timestamp, set automatically)
- **versions** — audit trail of all changes (immutable history)

## Features

- **Flat series** (`overlapping=False`): Immutable facts (e.g., meter readings). New inserts accumulate via upsert; corrections update in-place.
- **Overlapping series** (`overlapping=True`): Versioned/revised data (e.g., forecasts). Each insert creates a new version; time-travel queries show what was known at any past time.
- **Efficient storage**: Built on LMDB via ArcticDB, with compression and high throughput.
- **Rich metadata**: Series metadata (name, unit, labels, description, overlapping) is stored in ArcticDB symbol metadata.
- **Corrections & annotations**: Track changes and annotate corrections for full auditability.
- **Time-travel reads**: Query the state of any series as of any past time.

## Installation

```sh
pip install .
```

For notebook support:

```sh
pip install .[notebook]
```

## Quickstart

See [`notebooks/quickstart.ipynb`](notebooks/quickstart.ipynb) for a full walkthrough.

```python
from arctictimedb import ArcticTimeDB

db = ArcticTimeDB(clean=True)

# Create a flat series for meter readings
db.create_series(
    'meter_kwh',
    unit='kWh',
    labels={'building': 'HQ'},
    description='Hourly power consumption',
    overlapping=False,
)

# Insert data
import pandas as pd
idx = pd.date_range('2024-01-01', periods=7*24, freq='h', tz='UTC')
readings = pd.DataFrame({'value': ...}, index=idx)
readings.index.name = 'valid_time'
db.series('meter_kwh').where(building='HQ').insert(readings)

# Read latest
df = db.series('meter_kwh').where(building='HQ').read()

# Correct a value (with annotation)
db.series('meter_kwh').where(building='HQ').update_records([
    {'valid_time': idx[0], 'value': 48.5, 'annotation': 'Sensor glitch', 'changed_by': 'alice'}
])
```

## Benchmarks & Storage Estimation

- [`notebooks/benchmark.ipynb`](notebooks/benchmark.ipynb): Micro-benchmarks for insert and read throughput, latency, and time-travel queries.
- [`notebooks/storage_estimation.ipynb`](notebooks/storage_estimation.ipynb): Realistic storage measurement and annual cost projections for large-scale workflow data.

## Project Structure

```
arctictimedb/
    __init__.py
    core.py
notebooks/
    quickstart.ipynb
    benchmark.ipynb
    storage_estimation.ipynb
    data/...
pyproject.toml
README.md
LICENSE
```

## Development

- Requires Python 3.10+
- Main code in [`arctictimedb/core.py`](arctictimedb/core.py)
- Notebooks demonstrate usage and performance

## License

This project is licensed under the terms of the GNU General Public License v3.0. See [LICENSE](LICENSE) for details.

---

For more details, see the docstrings in [`arctictimedb/core.py`](arctictimedb/core.py) and the example notebooks.# arctictimedb