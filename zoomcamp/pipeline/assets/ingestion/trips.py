"""@bruin

# TODO: Set the asset name (recommended pattern: schema.asset_name).
# - Convention in this module: use an `ingestion.` schema for raw ingestion tables.
name: ingestion.trips

# TODO: Set the asset type.
# Docs: https://getbruin.com/docs/bruin/assets/python
type: python

# TODO: Pick a Python image version (Bruin runs Python in isolated environments).
# Example: python:3.11
image: python:3.11

# TODO: Set the connection.
connection: duckdb-default

# TODO: Choose materialization (optional, but recommended).
# Bruin feature: Python materialization lets you return a DataFrame (or list[dict]) and Bruin loads it into your destination.
# This is usually the easiest way to build ingestion assets in Bruin.
# Alternative (advanced): you can skip Bruin Python materialization and write a "plain" Python asset that manually writes
# into DuckDB (or another destination) using your own client library and SQL. In that case:
# - you typically omit the `materialization:` block
# - you do NOT need a `materialize()` function; you just run Python code
# Docs: https://getbruin.com/docs/bruin/assets/python#materialization
materialization:
  # TODO: choose `table` or `view` (ingestion generally should be a table)
  type: table
  # TODO: pick a strategy.
  # suggested strategy: append
  strategy: append

# TODO: Define output columns (names + types) for metadata, lineage, and quality checks.
# Tip: mark stable identifiers as `primary_key: true` if you plan to use `merge` later.
# Docs: https://getbruin.com/docs/bruin/assets/columns
columns:
  - name: trip_id
    type: string
    description: Unique identifier for each trip
    primary_key: true
  - name: pickup_datetime
    type: timestamp
    description: Date and time when the trip started
  - name: dropoff_datetime
    type: timestamp
    description: Date and time when the trip ended
  - name: passenger_count
    type: integer
    description: Number of passengers in the trip
  - name: trip_distance
    type: float
    description: Distance of the trip in miles 
  - name: extracted_at
    type: timestamp
    description: Timestamp when the trip data was extracted

@bruin"""

# : Add imports needed for your ingestion (e.g., pandas, requests).
# - Put dependencies in the nearest `requirements.txt` (this template has one at the pipeline root).
# Docs: https://getbruin.com/docs/bruin/assets/python

import os
import json
import io
import hashlib
import requests
import pandas as pd
import datetime as dt
import pyarrow


# : Only implement `materialize()` if you are using Bruin Python materialization.
# If you choose the manual-write approach (no `materialization:` block), remove this function and implement ingestion
# as a standard Python script instead.
def _months_between(start_date: str, end_date: str):
  start = pd.to_datetime(start_date).normalize().replace(day=1)
  end = pd.to_datetime(end_date).normalize()
  if start > end:
    return []
  months = pd.date_range(start=start, end=end, freq="MS")
  return [(d.year, d.month) for d in months]


def _normalize_df(df: pd.DataFrame) -> pd.DataFrame:
  # Map common pickup/dropoff column names to canonical names
  rename_map = {}
  for col in df.columns:
    if col.lower() in ("tpep_pickup_datetime", "lpep_pickup_datetime"):
      rename_map[col] = "pickup_datetime"
    if col.lower() in ("tpep_dropoff_datetime", "lpep_dropoff_datetime"):
      rename_map[col] = "dropoff_datetime"
    if col.lower() == "pickup_datetime":
      rename_map[col] = "pickup_datetime"
    if col.lower() == "dropoff_datetime":
      rename_map[col] = "dropoff_datetime"
    if col.lower() == "passenger_count":
      rename_map[col] = "passenger_count"
    if col.lower() == "trip_distance":
      rename_map[col] = "trip_distance"

  df = df.rename(columns=rename_map)

  # Ensure timestamp columns
  if "pickup_datetime" in df.columns:
    df["pickup_datetime"] = pd.to_datetime(df["pickup_datetime"], errors="coerce")
  else:
    df["pickup_datetime"] = pd.NaT

  if "dropoff_datetime" in df.columns:
    df["dropoff_datetime"] = pd.to_datetime(df["dropoff_datetime"], errors="coerce")
  else:
    df["dropoff_datetime"] = pd.NaT

  # Numeric conversions
  if "passenger_count" in df.columns:
    df["passenger_count"] = pd.to_numeric(df["passenger_count"], errors="coerce").astype("Int64")
  else:
    df["passenger_count"] = pd.Series([pd.NA] * len(df), dtype="Int64")

  if "trip_distance" in df.columns:
    df["trip_distance"] = pd.to_numeric(df["trip_distance"], errors="coerce")
  else:
    df["trip_distance"] = pd.Series([pd.NA] * len(df))

  # Generate a deterministic trip_id if not present
  if "trip_id" not in df.columns:
    # Use a hash of key fields + row index to create an id
    def make_id(row):
      key = f"{row.get('pickup_datetime')}-{row.get('dropoff_datetime')}-{row.get('passenger_count')}-{row.name}"
      return hashlib.md5(key.encode("utf-8")).hexdigest()

    df = df.reset_index(drop=True)
    df["trip_id"] = df.apply(make_id, axis=1)

  # Add extracted_at
  df["extracted_at"] = pd.Timestamp.utcnow()

  # Keep only expected columns and return
  cols = ["trip_id", "pickup_datetime", "dropoff_datetime", "passenger_count", "trip_distance", "extracted_at"]
  for c in cols:
    if c not in df.columns:
      df[c] = pd.NA

  return df[cols]


def materialize():
  start_date = os.environ.get("BRUIN_START_DATE")
  end_date = os.environ.get("BRUIN_END_DATE")
  if not start_date or not end_date:
    # sensible defaults: yesterday
    today = dt.date.today()
    start_date = today.isoformat()
    end_date = today.isoformat()

  taxi_types = []
  try:
    taxi_types = json.loads(os.environ.get("BRUIN_VARS", "{}")).get("taxi_types", ["yellow"])
  except Exception:
    taxi_types = ["yellow"]

  months = _months_between(start_date, end_date)
  dfs = []

  for taxi in taxi_types:
    for year, month in months:
      url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{taxi}_tripdata_{year}-{month:02d}.parquet"
      try:
        resp = requests.get(url, timeout=30)
        if resp.status_code != 200:
          continue
        buf = io.BytesIO(resp.content)
        # rely on pandas/pyarrow to read parquet
        df = pd.read_parquet(buf)
        df = _normalize_df(df)
        dfs.append(df)
      except Exception:
        # skip files we can't fetch/parse
        continue

  if not dfs:
    # return empty dataframe with expected schema
    empty = pd.DataFrame(columns=["trip_id", "pickup_datetime", "dropoff_datetime", "passenger_count", "trip_distance", "extracted_at"]) 
    return empty

  final_df = pd.concat(dfs, ignore_index=True)
  # Drop duplicates on trip_id if any
  final_df = final_df.drop_duplicates(subset=["trip_id"])

  return final_df
    


