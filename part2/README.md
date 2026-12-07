# Taxi demand in a storm (Part 2, streaming)

DISS-DPA Fall 2026.

Group: same as part 1, see the [main README](../README.md).

This is part 2 (Velocity) of our project. Part 1 used Spark SQL on historic data (July 2023 to December 2025). Here we use Spark Structured Streaming on a live-looking stream and compare it with the part 1 numbers.

**Part 2 question:** during a snow storm, how far does taxi demand drop below the normal level in every zone, and how fast does it come back? Is the pattern the same as what part 1 found for snow days in general?

A stream answers this because the drop and the recovery happen *now*, in 15 minute steps, during the storm. Part 1 only gives one average number per zone for "a snow day".

## Data: what you need, what gets created

| What | Where | Already in git? | How you get it |
|---|---|---|---|
| Part 1 tables (`trips_clean`, `zones`) | `data/parquet/` | no | run part 1 first, see the [main README](../README.md) |
| Part 1 snow result (`snow_change.csv`) | `outputs/results/` | no | made by part 1's `02_analysis.ipynb` |
| Recorded sample (`trips_sample.jsonl`) | `part2/sample/` | **yes** | already here, nothing to do |
| Baseline (`baseline_normal`) | `data/parquet/` | no | made by `./run.sh` (or `make_baseline.py`), needs part 1's tables |
| Stream results (`outputs/windows`, charts) | `part2/outputs/` | no | made by the notebooks when you run them |

So before running part 2, you only need part 1's 2 files to already exist. Everything else, part 2 makes for itself.

## How to run this

There are 2 ways to run part 2:

- **The easy way** ("Quick start" below): one script, `./run.sh`, does everything for you.
- **The manual way** ("Running it step by step instead", further down): the same steps, run one by one yourself, useful if you want to retry just one step or see exactly what is happening.

Either way, after that you still open Jupyter yourself and run the 3 notebooks by hand.

## Quick start

1. Docker Desktop running, at least 6 GB memory.
2. Part 1 already finished (`data/parquet/trips_clean` and `data/parquet/zones` exist). If not, do that first.
3. From the `part2` folder:
   ```
   ./run.sh
   ```
   This builds the images, starts Kafka and Jupyter, builds the baseline from part 1, and replays the sample into Kafka (about 6 minutes). It stops with a clear message if something is missing.
4. Open http://localhost:8888/lab/tree/notebooks/ (no password) and run these 3 notebooks, **one at a time, in order**, with *Run > Run All Cells*:
   1. `01_stream.ipynb`
   2. `02_experiments.ipynb`
   3. `03_analysis.ipynb`

That's it. The notebooks already contain the results of our own run, so you can also just read them on GitHub without running anything.

To start over from scratch: `docker compose down -v` (also deletes the Kafka topic), then `./run.sh` again.

## Running it step by step instead

If you'd rather run each step yourself, or `run.sh` failed on one step and you want to retry just that one, here's what it does under the hood (run from the project root unless noted):

```
docker compose run --rm --no-deps jupyter python part2/src/make_baseline.py   # needs part 1's data/parquet/
cd part2
docker compose build
docker compose up -d
docker compose --profile replay run --rm producer                             # sends sample/trips_sample.jsonl to kafka
```

The producer's speed is set by `SPEED` in `compose.yaml` (default `60`, one hour of event time per real minute, so our 6 hours take 6 minutes). For a quick test you can speed it up:

```
docker compose --profile replay run --rm -e SPEED=3000 producer
```

Wait until it prints `done: {...}` before running the notebooks.

## What each notebook does

**Notebook 1: the stream** (`01_stream.ipynb`, about 2 minutes). Measures the delay of the events, picks a watermark, cleans the stream, counts trips per zone in 15 minute windows, joins with the part 1 baseline, and writes the result to `outputs/windows` with a checkpoint.

**Notebook 2: experiments** (`02_experiments.ipynb`, a few minutes). Needs the topic from the producer step still in Kafka. Four small experiments: a watermark that is too small, the three output modes, stopping and restarting a query from its checkpoint, and the memory of the duplicate check.

**Notebook 3: analysis** (`03_analysis.ipynb`, under a minute). Run after notebook 1. Reads `outputs/windows`, draws the charts, and compares with the part 1 snow result.

## What we replay

Part 1 only covers July 2023 to December 2025, so part 2 uses a month part 1 never saw: **February 2026**. We picked one day with a lot of snow, **Monday 23 February 2026** (27.7 cm of snow, from the same NOAA Central Park file as part 1), and replay the afternoon and evening, **14:00 to 20:00** (6 hours of event time).

The raw trip file for that month (NYC TLC yellow taxi, same source as part 1) is downloaded once with `src/download_replay.py`. From it, `src/make_sample.py` cuts out our 6 hours and saves them as the recorded sample, `sample/trips_sample.jsonl` (12,590 events). Every line is one trip, in the order it is sent, with the fields in the table below. A few trips with timestamps outside February (a taxi with a wrong clock) are mixed in on purpose, they are part of the cleaning test.

| Field | What it is |
|---|---|
| `trip_id` | made up by us, just to identify a trip |
| `event_time` | pick up time (this is the event time) |
| `dropoff_time` | drop off time |
| `pu_zone`, `do_zone` | pick up and drop off zone id, same ids as part 1 `zones` |
| `distance`, `fare`, `passengers` | same meaning as in part 1 |

## How we link to part 1

`make_baseline.py` reads part 1's `trips_clean` and makes `baseline_normal`: for every zone, weekday and hour, the normal number of trips and the normal fare (this is "what part 1 predicts"). The stream joins its windows with `baseline_normal` and with `zones` (zone names), using `PULocationID` / `pu_zone`, the same ids in both. Notebook 3 also compares the storm numbers with part 1's `snow_change.csv`.

## Event time, delay and the watermark (notebook 1)

Every message carries `event_time` (when the trip started) and `replay_clock` (when our producer sent it). The producer holds back 5% of the events on purpose, by up to 10 minutes, so we have real late data to measure. In our run:

| | |
|---|---|
| median delay | 0 s (most events arrive right away) |
| 95th percentile | 73 s |
| 99th percentile | 481 s |
| biggest delay | 701 s |

**Watermark: 12 minutes** (the biggest delay, rounded up). Spark closes a window only after it has seen an event time 12 minutes past the window's end, so even our latest event is still counted.

## Cleaning the stream (notebook 1)

Same rules as part 1, applied message by message:

| Step | What it catches | Removed (one run) |
|---|---|---|
| malformed | not valid json, or a required field is missing or the wrong type | 157 (1.2%) |
| wrong timestamp | pick up time outside February 2026 | 16 (0.1%) |
| unknown zone | zone id not in part 1 `zones`, or pick up in zone 264/265 | 33 (0.3%) |
| outlier | fare, distance or trip time outside the part 1 limits | 2,989 (23.3%) |
| duplicate | same `trip_id` seen again within the watermark | 195 (1.5%) |

Malformed messages are dropped (we cannot trust them). Duplicates are removed with `dropDuplicatesWithinWatermark`, which only remembers a trip id for the watermark time, so its memory does not keep growing (experiment 4 in notebook 2 shows this: it stays near 1,000-1,500 rows, while a plain `dropDuplicates` grew to 9,458 and keeps growing).

Most outliers are trips with distance 0 (cancelled rides?), much more common on this storm day (23%) than on a normal day (about 4%, checked separately). We kept part 1's rule anyway, so the stream and the baseline are cleaned the same way.

## Windows, join and output (notebook 1)

- **Tumbling windows of 15 minutes**, grouped by pick up zone. 15 minutes is short enough to follow the storm and long enough to have a few trips per zone.
- Joined with `baseline_normal` (normal trips for that zone/weekday/hour) and `zones` (names). `ratio = trips / normal_trips`. Zones with less than 5 normal trips per 15 minutes are flagged "too quiet to judge" (same idea as part 1's 100 trips/day cutoff).
- **Output mode: append**, written to parquet with a checkpoint. Append only writes a window once it is final (watermark passed), which fits files that should not be rewritten.

## Experiments (notebook 2)

- **Watermark too small (1 minute):** loses the late trips, 536 fewer trips counted than with a safe watermark. With 12 minutes (our choice) or more, nothing is lost.
- **Output modes:** `complete` rewrites the whole table every batch (grows without limit, not good for a stream that never ends). `update` writes only the windows that changed. `append` writes a window exactly once, when it is final, so it is the right one for files.
- **Stop and restart:** we stopped the windows query after 3 micro batches and started it again with the same checkpoint. It picked up from the exact offsets and the open windows where it stopped, and the final result was identical to a run with no stop. Without the checkpoint, a restart reads the topic from the beginning again and redoes everything, so the checkpoint is not optional.
- **Duplicate check memory:** `dropDuplicates` alone keeps growing (it reached 9,458 remembered trip ids). `dropDuplicatesWithinWatermark` forgets old ones and stayed around 1,000-1,500.

## Results (notebook 3)

- City-wide, demand during the storm afternoon stayed at **18% to 29% of normal**, and was still at about 28% by 19:30, the last window we had.
- Hit hardest: **JFK Airport (-98%)**, Midtown Center (-86%), Midtown East (-84%), Battery Park City (-84%), Murray Hill (-83%).
- Over the whole afternoon, 93-95% of judged zone/window pairs were "quieter than normal"; none were busier.
- Compared with part 1's snow-day result (`snow_change.csv`): rank correlation 0.5, the same zones tend to suffer in both, but this storm's drop is far bigger than an average snow day (part 1's snow days lose 20-30% at the airports, this storm loses almost all trips there).

Things to remember: one storm day is one data point, not a trend; we only replay 6 hours, so we never see demand recover to 100%; "normal" compares against all weekdays and hours of 2023-2025, a single very snowy day is naturally far below that average.

## Project folder

```
run.sh                         runs everything end to end, see "quick start" above
compose.yaml                   kafka + jupyter in docker
jupyter/, producer/            docker images (based on the TP)
src/download_replay.py         downloads the february 2026 trip file
src/make_sample.py             cuts out the recorded sample
src/make_baseline.py           part 1 trips_clean -> normal trips per zone/weekday/hour
src/stream_common.py           shared code: read kafka, parse, clean, windows, join
sample/trips_sample.jsonl       the recorded sample (in git)
producer/producer.py           replays the sample into kafka, with late/duplicate/broken events
notebooks/01_stream.ipynb      the stream: clean, window, join, write
notebooks/02_experiments.ipynb late events, output modes, restart, duplicate memory
notebooks/03_analysis.ipynb    charts and the answer
outputs/                       created by the notebooks (not in git)
checkpoints/                   created by the streaming queries (not in git)
```

## If something goes wrong

- `baseline_normal not found`: run `make_baseline.py` from the project root, after part 1.
- A notebook cannot connect to Kafka: check `docker compose ps`, `kafka` should say `healthy`.
- The stream reads 0 messages: run the producer again, or check the topic has messages with `docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic taxi-trips`.
- Starting over: `docker compose down -v` deletes the Kafka topic and its data, so the next producer run starts clean.
- Docker Desktop crashed or "server connection error" in the browser: restart Docker Desktop, then `docker compose up -d`, then run the producer again (the Kafka topic is gone once the broker restarts), then re-run the notebook you were on from the top.
