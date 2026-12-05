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
