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
month_start = pickup.dt.to_period("M").mode()[0].start_time
month_end = month_start + pd.offsets.MonthBegin(1)
strange = df[(pickup < month_start) | (pickup >= month_end)].head(20)
print("rows in the time range:", len(in_range), "| strange timestamps kept:", len(strange))

sample = in_range.sort_values("tpep_pickup_datetime").reset_index(drop=True)
step = len(sample) // (len(strange) + 1)
parts = [sample.iloc[:step]]
for i in range(len(strange)):
    parts.append(strange.iloc[i:i + 1])
    parts.append(sample.iloc[(i + 1) * step:(i + 2) * step] if i < len(strange) - 1 else sample.iloc[(i + 1) * step:])
sample = pd.concat(parts).reset_index(drop=True)

time_format = "%Y-%m-%dT%H:%M:%S"
strange_rows = {step * (k + 1) + k for k in range(len(strange))} 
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
            event["send_at"] = previous_time
        previous_time = event["event_time"]
        f.write(json.dumps(event) + "\n")
print("wrote", len(sample), "events to", args.out)
