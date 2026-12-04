"""
Download the taxi month that we replay as a stream in part 2.

Part 1 used July 2023 to December 2025, so we replay a month of 2026
(default 2026-02). Same source as part 1 (NYC TLC yellow taxi trips).

Usage (on your computer, standard library only):
  python3 part2/src/download_replay.py
"""

import argparse
import os
import urllib.request

URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "data", "raw", "replay")

parser = argparse.ArgumentParser()
parser.add_argument("--month", default="2026-02", help="month to download (YYYY-MM)")
args = parser.parse_args()

os.makedirs(OUT, exist_ok=True)
path = os.path.join(OUT, f"yellow_tripdata_{args.month}.parquet")
if os.path.exists(path):
    print("already there:", path)
else:
    print("downloading", args.month)
    urllib.request.urlretrieve(URL.format(month=args.month), path + ".part")
    os.rename(path + ".part", path)  # only rename when the download finished
    print("saved", path)
