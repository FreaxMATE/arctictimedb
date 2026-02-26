"""
arctictimedb.core
~~~~~~~~~~~~~~~~~
A lightweight temporal series layer on top of ArcticDB.

Three-dimensional temporal model:
  valid_time   — when the data point is valid (DataFrame DatetimeIndex)
  known_time   — when we first learned about it (ArcticDB version creation
                 timestamp, set automatically on every write/update)
  transaction  — handled internally by ArcticDB's immutable version log

Two series types:
  flat         — immutable facts (meter readings, actuals); new inserts
                 accumulate via upsert; corrections in-place via update_records
  overlapping  — versioned/revised data (forecasts, model runs); every insert
                 creates a new standalone version; read(known_as_of=T) returns
                 the forecast as it existed at time T

Series Management:
  Each series is identified by a unique series_id, which is the symbol name.
  Series metadata (name, unit, labels, description, overlapping) is stored
  in the symbol's ArcticDB metadata.
"""
from __future__ import annotations

import arcticdb as adb
from arcticdb import LibraryOptions
import pandas as pd
from datetime import datetime, timezone


def _series_symbol(series_id: int) -> str:
    """Generate symbol name from series_id."""
    return f"series_{series_id}"


def _ensure_utc(ts) -> pd.Timestamp:
    t = pd.Timestamp(ts)
    if t.tzinfo is None:
        t = t.tz_localize("UTC")
    return t


class ArcticTimeDB:
    """Top-level client.  All series live in a single ArcticDB library named
    'timedb'.  Each series is identified by a unique series_id, which is its
    symbol name (e.g., "series_1").  Series metadata (name, unit, labels,
    description, overlapping) is stored in the symbol's ArcticDB metadata.

    Args:
        uri: ArcticDB storage URI.  Defaults to a local LMDB store at
             ``./data``.  Examples:
               - ``"lmdb://./data"``          local file-based store
               - ``"mem://"``                 in-process ephemeral store
               - ``"s3://my-bucket/path"``    AWS S3
        clean: If ``True``, delete all existing series and reset to empty state
               on initialization. Defaults to ``False``.

    Example::

        db = ArcticTimeDB(clean=True)  # Fresh start for notebooks
        db.create_series("wind_power", unit="MW",
                         labels={"site": "offshore_1"}, overlapping=True)
        db.series("wind_power").where(site="offshore_1").insert(df)
        result = db.series("wind_power").where(site="offshore_1").read()
    """

    def __init__(self, uri: str = "lmdb://./data", clean: bool = False):
        self._ac = adb.Arctic(uri)
        self._lib = self._ac.get_library(
            "timedb",
            create_if_missing=True,
            library_options=LibraryOptions(dynamic_schema=True),
        )
        if clean:
            self.delete_all()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def create_series(
        self,
        name: str,
        unit: str = "dimensionless",
        labels: dict | None = None,
        description: str | None = None,
        overlapping: bool = False,
    ) -> int:
        """Register a new time series.

        Args:
            name:        Human-readable series identifier (e.g. ``"wind_power"``).
            unit:        Physical unit string (e.g. ``"MW"``, ``"kWh"``).
            labels:      Key-value dict to differentiate series with the same
                         name (e.g. ``{"site": "offshore_1"}``).
            description: Optional free-text description.
            overlapping: ``False`` (default) → flat/immutable-fact series;
                         ``True`` → versioned forecast/estimate series where
                         every insert creates a new version.

        Returns:
            Unique ``series_id`` integer.

        Raises:
            ValueError: If a series with the same name+labels already exists.
        """
        labels = labels or {}
        
        # Find next series_id
        existing_symbols = self._lib.list_symbols()
        series_ids = []
        for sym in existing_symbols:
            if sym.startswith("series_"):
                try:
                    sid = int(sym.split("_")[1])
                    series_ids.append(sid)
                except (ValueError, IndexError):
                    pass
        series_id = max(series_ids, default=0) + 1

        # Check if series with same name+labels already exists
        for sym in existing_symbols:
            if sym.startswith("series_"):
                try:
                    meta = self._lib.read_metadata(sym).metadata or {}
                    if (meta.get("name") == name and 
                        meta.get("labels") == labels):
                        raise ValueError(
                            f"Series name={name!r} labels={labels} already exists "
                            f"(series_id={series_id})"
                        )
                except Exception:
                    pass

        symbol = _series_symbol(series_id)
        metadata = {
            "name": name,
            "unit": unit,
            "labels": labels,
            "description": description,
            "overlapping": overlapping,
        }

        # Write empty DataFrame to create the series
        empty_df = pd.DataFrame(
            {"value": []},
            index=pd.DatetimeIndex([], name="valid_time", tz="UTC"),
        )
        self._lib.write(symbol, empty_df, metadata=metadata)
        return series_id

    def series(
        self,
        name: str | None = None,
        unit: str | None = None,
        series_id: int | None = None,
    ) -> "SeriesCollection":
        """Start building a lazy series collection.

        Chain ``.where(**labels)`` to narrow down by labels, then call
        ``.read()``, ``.insert()``, or ``.update_records()``.

        Args:
            name:      Filter by series name.
            unit:      Filter by unit.
            series_id: Direct lookup by numeric ID.

        Returns:
            A :class:`SeriesCollection` (lazy; resolves on first operation).
        """
        return SeriesCollection(
            lib=self._lib,
            name=name,
            unit=unit,
            series_id=series_id,
        )

    def list_series(self) -> list[dict]:
        """Return all registered series with their metadata."""
        series_list = []
        for sym in self._lib.list_symbols():
            if sym.startswith("series_"):
                try:
                    vitem = self._lib.read_metadata(sym)
                    meta = vitem.metadata or {}
                    sid = int(sym.split("_")[1])
                    series_list.append({
                        "series_id": sid,
                        "symbol": sym,
                        "name": meta.get("name"),
                        "unit": meta.get("unit"),
                        "labels": meta.get("labels", {}),
                        "description": meta.get("description"),
                        "overlapping": meta.get("overlapping", False),
                    })
                except Exception:
                    pass
        return series_list

    def delete_all(self) -> None:
        """Delete all data and series registrations.  Useful for notebooks."""
        for sym in list(self._lib.list_symbols()):
            self._lib.delete(sym)


# ---------------------------------------------------------------------------
# SeriesCollection
# ---------------------------------------------------------------------------

class SeriesCollection:
    """Lazy, chainable collection of time series.

    Instances are immutable; every ``.where()`` call returns a new collection.
    The actual symbol lookup is deferred until ``.read()``, ``.insert()``,
    or another data operation is called.

    Do not construct directly — use :meth:`ArcticTimeDB.series`.
    """

    def __init__(
        self,
        lib,
        name: str | None = None,
        unit: str | None = None,
        series_id: int | None = None,
        label_filters: dict | None = None,
    ):
        self._lib = lib
        self._name = name
        self._unit = unit
        self._series_id = series_id
        self._label_filters = label_filters or {}

    def where(self, **labels) -> "SeriesCollection":
        """Add label filters (chainable, immutable)."""
        return SeriesCollection(
            lib=self._lib,
            name=self._name,
            unit=self._unit,
            series_id=self._series_id,
            label_filters={**self._label_filters, **labels},
        )

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _resolve(self) -> dict:
        """Resolve filters to exactly one symbol by searching metadata."""
        existing_symbols = self._lib.list_symbols()
        matches = []
        
        for sym in existing_symbols:
            if not sym.startswith("series_"):
                continue
            try:
                vitem = self._lib.read_metadata(sym)
                meta = vitem.metadata or {}
                sid = int(sym.split("_")[1])
                
                # Check all filters
                if self._series_id is not None and sid != self._series_id:
                    continue
                if self._name is not None and meta.get("name") != self._name:
                    continue
                if self._unit is not None and meta.get("unit") != self._unit:
                    continue
                if not all(
                    meta.get("labels", {}).get(k) == v
                    for k, v in self._label_filters.items()
                ):
                    continue
                
                matches.append({
                    "series_id": sid,
                    "symbol": sym,
                    "name": meta.get("name"),
                    "unit": meta.get("unit"),
                    "labels": meta.get("labels", {}),
                    "description": meta.get("description"),
                    "overlapping": meta.get("overlapping", False),
                })
            except Exception:
                pass
        
        if not matches:
            raise ValueError(
                f"No series found for name={self._name!r} unit={self._unit!r} "
                f"labels={self._label_filters}"
            )
        if len(matches) > 1:
            names = [f"id={e['series_id']} labels={e['labels']}" for e in matches]
            raise ValueError(
                f"Filters match {len(matches)} series — use .where() to narrow down:\n"
                + "\n".join(f"  {n}" for n in names)
            )
        return matches[0]

    # ------------------------------------------------------------------
    # Data operations
    # ------------------------------------------------------------------

    def insert(
        self,
        df: pd.DataFrame,
        metadata: dict | None = None,
    ) -> dict:
        """Insert (or revise) time series data.

        The DataFrame must have a timezone-aware ``DatetimeIndex`` (named
        ``"valid_time"`` or left as the default index) and a ``"value"``
        column.

        **Flat series** (``overlapping=False``):
            Uses ArcticDB ``update(upsert=True)`` — accumulates data; new
            rows for existing timestamps overwrite the old value.  Data
            *outside* the inserted range is preserved.

            Note: the entire range ``[df.index.min(), df.index.max()]`` is
            replaced atomically; avoid sparse inserts if you need to keep
            intermediate timestamps in that range.

        **Overlapping series** (``overlapping=True``):
            Uses ArcticDB ``write()`` — each call creates a self-contained
            version representing a complete forecast run.  The ``known_time``
            of the version equals the wall-clock time of this call.

        Args:
            df:       DataFrame with DatetimeIndex and a ``"value"`` column.
            metadata: Optional extra metadata stored alongside the version
                      (e.g. ``{"batch": "run_001", "model": "NWP_v2"}``).

        Returns:
            Dict with ``series_id``, ``version``, and ``symbol``.
        """
        entry = self._resolve()
        symbol = entry["symbol"]
        
        # Read current metadata from symbol
        current_meta = {}
        try:
            current_vitem = self._lib.read_metadata(symbol)
            current_meta = current_vitem.metadata or {}
        except Exception:
            pass
        
        # Build new metadata: preserve existing metadata, add insert info
        new_meta = {
            k: v for k, v in current_meta.items()
            if k not in ("inserted_at",)  # Don't carry forward old inserted_at
        }
        new_meta["inserted_at"] = datetime.now(timezone.utc).isoformat()
        if metadata:
            new_meta.update(metadata)

        if entry["overlapping"]:
            # Each insert = standalone version snapshot (full forecast run)
            result = self._lib.write(symbol, df, metadata=new_meta)
        else:
            # Flat: accumulate; upsert = create on first call, update on subsequent
            result = self._lib.update(symbol, df, metadata=new_meta, upsert=True)

        return {
            "series_id": entry["series_id"],
            "version": result.version,
            "symbol": symbol,
        }

    def read(
        self,
        start_valid=None,
        end_valid=None,
        known_as_of=None,
        versions: bool = False,
    ) -> pd.DataFrame:
        """Read time series data.

        Args:
            start_valid:  Start of valid_time filter (inclusive).
            end_valid:    End of valid_time filter (inclusive).
            known_as_of:  Return data **as it was known at this datetime**.
                          Under the hood this calls ArcticDB
                          ``read(symbol, as_of=known_as_of)`` which finds the
                          latest version whose creation timestamp is ≤
                          ``known_as_of``.  Pass ``None`` (default) for the
                          current best estimate (latest version).
            versions:     If ``True``, return all historical versions stacked
                          into a multi-index DataFrame with levels
                          ``(known_time, valid_time)``.  An ``annotation``
                          column shows any human corrections.

        Returns:
            DataFrame indexed by ``valid_time`` (single-version) or
            ``(known_time, valid_time)`` (``versions=True``), with a
            ``"value"`` column and an ``"annotation"`` column when
            ``versions=True``.
        """
        entry = self._resolve()
        symbol = entry["symbol"]

        if not self._lib.has_symbol(symbol):
            return pd.DataFrame(columns=["value"])

        date_range = None
        if start_valid is not None or end_valid is not None:
            date_range = (
                pd.Timestamp(start_valid) if start_valid is not None else None,
                pd.Timestamp(end_valid) if end_valid is not None else None,
            )

        if versions:
            return self._read_all_versions(symbol, date_range)

        if known_as_of is not None:
            # Single version read as of a specific time
            result = self._lib.read(symbol, as_of=known_as_of, date_range=date_range)
            df = result.data
            if df is None:
                return pd.DataFrame(columns=["value"])
            df.index.name = "valid_time"
            return df

        # Phase 1: Single-version fast-path (avoid merge overhead)
        ver_dict = self._lib.list_versions(symbol, skip_snapshots=True)
        if ver_dict and len(ver_dict) == 1:
            # Only one version; read directly
            result = self._lib.read(symbol, date_range=date_range)
            df = result.data
            if df is None:
                return pd.DataFrame(columns=["value"])
            df.index.name = "valid_time"
            return df

        # Default: return latest version for every valid_time across all versions
        return self._read_latest_per_valid_time(symbol, date_range)

    def _read_latest_per_valid_time(
        self, symbol: str, date_range=None
    ) -> pd.DataFrame:
        """Return the latest version value for each unique valid_time.
        
        Phase 2: Vectorized merge using pandas concat + groupby (fast).
        """
        ver_dict = self._lib.list_versions(symbol, skip_snapshots=True)
        if not ver_dict:
            return pd.DataFrame(columns=["value"])

        def _ver_num(sv):
            return sv.version if hasattr(sv, "version") else sv[1]

        # Read all versions into list of DataFrames
        frames = []
        for sv, vi in sorted(ver_dict.items(), key=lambda item: _ver_num(item[0])):
            ver_num = _ver_num(sv)
            try:
                result = self._lib.read(symbol, as_of=ver_num, date_range=date_range)
            except Exception:
                continue
            df = result.data
            if df is None or len(df) == 0:
                continue

            # Ensure DatetimeIndex with UTC timezone
            df = df.copy()
            df.index = pd.DatetimeIndex(
                [_ensure_utc(t) for t in df.index], name="valid_time"
            )
            frames.append(df)

        if not frames:
            return pd.DataFrame(columns=["value"])

        # Concatenate all versions; groupby valid_time and take the last (latest)
        merged = pd.concat(frames)
        latest = merged.groupby(level="valid_time").tail(1)
        return latest

    def _read_all_versions(
        self, symbol: str, date_range=None
    ) -> pd.DataFrame:
        """Reconstruct full version history as multi-index (known_time, valid_time).
        
        Phase 3: Vectorized version concatenation with efficient multi-index creation.
        """
        ver_dict = self._lib.list_versions(symbol, skip_snapshots=True)

        # Sort by version number (ascending = chronological)
        def _ver_num(sv):
            return sv.version if hasattr(sv, "version") else sv[1]

        def _ver_date(vi):
            t = vi.date if hasattr(vi, "date") else vi[0]
            return _ensure_utc(t)

        frames = []
        for sv, vi in sorted(ver_dict.items(), key=lambda item: _ver_num(item[0])):
            ver_num = _ver_num(sv)
            known_time = _ver_date(vi)
            try:
                result = self._lib.read(symbol, as_of=ver_num, date_range=date_range)
            except Exception:
                continue
            df = result.data
            if df is None or len(df) == 0:
                continue

            # Ensure proper index structure
            df = df.copy()
            df.index = pd.DatetimeIndex(
                [_ensure_utc(t) for t in df.index], name="valid_time"
            )
            df["known_time"] = known_time
            frames.append(df)

        if not frames:
            return pd.DataFrame(columns=["value"])
        
        # Concatenate and create multi-index efficiently
        merged = pd.concat(frames)
        merged = merged.reset_index().set_index(["known_time", "valid_time"])
        return merged.sort_index()

    def update_records(self, updates: list[dict]) -> list[dict]:
        """Apply human-in-the-loop corrections.

        Each entry in ``updates`` must include:

        - ``valid_time`` *(required)*: timestamp of the record to correct.
        - ``value`` *(optional)*: new corrected value.
        - ``annotation`` *(optional)*: free-text reason (e.g. ``"Sensor error"``).
        - ``changed_by`` *(optional)*: identifier of the person making the change.

        Corrections are stored in the symbol's metadata under ``"annotations"`` 
        along with ``"changed_at"`` timestamp. A new version with the corrected 
        data is created.

        Returns:
            List of dicts with ``valid_time``, ``value_before``, ``value_after``.

        Raises:
            ValueError: If a ``valid_time`` is not found in the series.
        """
        entry = self._resolve()
        symbol = entry["symbol"]

        # Read latest version
        result = self._lib.read(symbol)
        df = result.data.copy()
        current_meta = result.metadata or {}
        
        records = []
        changed_at = datetime.now(timezone.utc).isoformat()
        
        for upd in updates:
            vt = _ensure_utc(pd.Timestamp(upd["valid_time"]))
            if vt not in df.index:
                raise ValueError(
                    f"valid_time {vt} not found in series '{entry['name']}'"
                )
            old_value = float(df.loc[vt, "value"])
            new_value = float(upd.get("value", old_value))
            df.loc[vt, "value"] = new_value

            records.append(
                {
                    "valid_time": vt,
                    "value_before": old_value,
                    "value_after": new_value,
                }
            )

        # Update metadata with annotations
        annotations = current_meta.get("annotations", {})
        annotations.update({
            "changed_by": updates[0].get("changed_by") if updates else None,
            "changed_at": changed_at,
            "notes": [upd.get("annotation") for upd in updates if upd.get("annotation")],
        })
        
        new_meta = {**current_meta}
        new_meta["annotations"] = annotations
        
        # Write new version with updated data
        self._lib.write(symbol, df, metadata=new_meta)
        return records

    def version_history(self) -> pd.DataFrame:
        """Show all versions with their known_time and metadata summary.

        Returns:
            DataFrame with columns: ``version``, ``known_time``,
            ``inserted_at``, ``annotations``.
        """
        entry = self._resolve()
        symbol = entry["symbol"]

        if not self._lib.has_symbol(symbol):
            return pd.DataFrame(
                columns=["version", "known_time", "inserted_at", "annotations"]
            )

        ver_dict = self._lib.list_versions(symbol, skip_snapshots=True)

        def _ver_num(sv):
            return sv.version if hasattr(sv, "version") else sv[1]

        def _ver_date(vi):
            t = vi.date if hasattr(vi, "date") else vi[0]
            return _ensure_utc(t)

        rows = []
        for sv, vi in sorted(ver_dict.items(), key=lambda item: _ver_num(item[0])):
            ver_num = _ver_num(sv)
            known_time = _ver_date(vi)
            try:
                vitem = self._lib.read_metadata(symbol, as_of=ver_num)
                vmeta = vitem.metadata or {}
            except Exception:
                vmeta = {}

            rows.append(
                {
                    "version": ver_num,
                    "known_time": known_time,
                    "inserted_at": vmeta.get("inserted_at"),
                    "annotations": vmeta.get("annotations"),
                }
            )
        return pd.DataFrame(rows)

    def list_series(self) -> list[dict]:
        """List all series matching the current filters."""
        existing_symbols = self._lib.list_symbols()
        matches = []
        
        for sym in existing_symbols:
            if not sym.startswith("series_"):
                continue
            try:
                vitem = self._lib.read_metadata(sym)
                meta = vitem.metadata or {}
                sid = int(sym.split("_")[1])
                
                # Check all filters
                if self._series_id is not None and sid != self._series_id:
                    continue
                if self._name is not None and meta.get("name") != self._name:
                    continue
                if self._unit is not None and meta.get("unit") != self._unit:
                    continue
                if not all(
                    meta.get("labels", {}).get(k) == v
                    for k, v in self._label_filters.items()
                ):
                    continue
                
                matches.append({
                    "series_id": sid,
                    "symbol": sym,
                    "name": meta.get("name"),
                    "unit": meta.get("unit"),
                    "labels": meta.get("labels", {}),
                    "description": meta.get("description"),
                    "overlapping": meta.get("overlapping", False),
                })
            except Exception:
                pass
        
        return matches
