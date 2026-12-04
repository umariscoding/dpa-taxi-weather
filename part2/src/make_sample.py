"""
Make the recorded sample: raw taxi events of one time range as a json lines file.

By default the afternoon and evening of a snow storm day, Monday 2026-02-23
from 14:00 to 20:00 (6 hours).
The events are NOT cleaned, the cleaning is done on the stream in the notebook.
We only add a trip_id and keep a few rows with a strange pickup time (the raw
file has some), so the notebook has timestamps outside the range to catch
(the file keeps the sending order: it is not sorted by time).

Run inside docker, from the project folder:
  docker compose -f part2/compose.yaml run --rm --no-deps jupyter python part2/src/make_sample.py
"""

import argparse
import json

import pandas as pd

parser = argparse.ArgumentParser()
parser.add_argument("--file", default="data/raw/replay/yellow_tripdata_2026-02.parquet")
parser.add_argument("--start", default="2026-02-23 14:00:00")
parser.add_argument("--end", default="2026-02-23 20:00:00")
parser.add_argument("--out", default="part2/sample/trips_sample.jsonl")
args = parser.parse_args()

columns = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
           "trip_distance", "fare_amount", "passenger_count"]
df = pd.read_parquet(args.file, columns=columns)
print("rows in the month file:", len(df))

pickup = df["tpep_pickup_datetime"]
in_range = df[(pickup >= args.start) & (pickup < args.end)]
# rows with a pickup time outside the month (wrong clock in the taxi), a few of them
month_start = pickup.dt.to_period("M").mode()[0].start_time
month_end = month_start + pd.offsets.MonthBegin(1)
strange = df[(pickup < month_start) | (pickup >= month_end)].head(20)
print("rows in the time range:", len(in_range), "| strange timestamps kept:", len(strange))

# the file order is the order we send them: normal events by time, the strange ones
# spread in between (a strange one is sent right away, with its wrong old time)
sample = in_range.sort_values("tpep_pickup_datetime").reset_index(drop=True)
step = len(sample) // (len(strange) + 1)
parts = [sample.iloc[:step]]
for i in range(len(strange)):
    parts.append(strange.iloc[i:i + 1])
    parts.append(sample.iloc[(i + 1) * step:(i + 2) * step] if i < len(strange) - 1 else sample.iloc[(i + 1) * step:])
sample = pd.concat(parts).reset_index(drop=True)

time_format = "%Y-%m-%dT%H:%M:%S"
strange_rows = {step * (k + 1) + k for k in range(len(strange))}  # where the strange ones are in the file
previous_time = None
with open(args.out, "w") as f:
    for i, row in sample.iterrows():
        event = {
            "trip_id": f"t{i:06d}",
            "event_time": row["tpep_pickup_datetime"].strftime(time_format),  # pickup = when the event happened
            "dropoff_time": row["tpep_dropoff_datetime"].strftime(time_format),
            "pu_zone": int(row["PULocationID"]),
            "do_zone": int(row["DOLocationID"]),
            "distance": float(row["trip_distance"]),
            "fare": float(row["fare_amount"]),
            "passengers": None if pd.isna(row["passenger_count"]) else int(row["passenger_count"]),
        }
        if i in strange_rows:
            # the producer sends a strange one at the time of the event before it, not at its wrong event time
            event["send_at"] = previous_time
        previous_time = event["event_time"]
        f.write(json.dumps(event) + "\n")
print("wrote", len(sample), "events to", args.out)
