# Taxi network (Part 3, graphs with GraphFrames)

DISS-DPA Fall 2026.

Group: same as part 1, see the [main README](../README.md).

This is part 3 (Variety) of our project. Part 1 used Spark SQL on the historic trips and part 2 used Spark Structured Streaming. Here we turn the same trips into a **graph** (zones are the vertices, trips between zones are the edges) and look at it with GraphFrames.

**Main question:** which New York taxi zones are the most important, and does bad weather change taxi demand there more than past data predicts?

**Part 3 question:** which zones are the hubs of the taxi network, and are the zones that lost most in snow (part 1) and in the storm of 23 Feb 2026 (part 2) also the hubs?

A graph answers this because a hub is about how zones are connected (who sends trips to whom), not about how many trips one zone has. Part 1 and 2 only count trips per zone.

## What you need

- Docker Desktop, with at least 6 GB memory (Settings > Resources). Spark uses 4 GB of it.
- Part 1 finished, so that `data/parquet/trips_clean`, `zones` and `weather_clean` exist. Part 3 starts from these 3 tables.
- Internet the first time you build the image (it downloads the GraphFrames jar). After that everything also works offline.
- about 1 GB of free disk on top of part 1 (the graph tables are tiny, the image shares its layers with part 1).

Part 3 needs nothing from part 2 to run. The link to part 2 only works if `part2/outputs/windows` exists (you get it by running part 2). If it is missing, that one section of notebook 2 says so and is skipped.

## How to run everything

The easy way, from the `part3` folder:

```
./run.sh
```

This checks that Docker is up and part 1 is done, builds the image, builds the graph tables from the trips, and starts jupyter. It stops with a clear message if something is missing. Once it says "all set", open http://localhost:8890/lab/tree/part3/notebooks/ (no password) and run the 2 notebooks below, one at a time, in order, with *Run > Run All Cells*.

If you'd rather run the steps yourself, here is what it does under the hood. Run all commands from the `part3` folder, in order. **Run only one thing at a time**, every Spark job takes 4 GB of the docker memory.

**1. Build the docker image** (a few minutes the first time)

```
docker compose build
```

The image is the same as in part 1 (`jupyter/pyspark-notebook`: Spark 3.5, Python 3.11, Java 17, pandas, matplotlib, networkx). While it is built, Spark starts once (`warmup.py`) so the GraphFrames jar is already inside the image.

**2. Build the graph tables** (about 2 minutes)

```
docker compose run --rm graph python part3/src/build_graph.py
```

Reads the 3 part 1 tables and writes the raw graph tables to `data/parquet/graph/`. It checks that the edges hold all 101,088,746 trips, and at the end it prints:

```
trips in trips_clean       : 101,088,746
trips on the edges (all)   : 101,088,746  (same)
vertices                   : 265
edges (all / snow / normal): 56,191 / 30,589 / 51,721
```

**3. Start jupyter**

```
docker compose up
```

1. Leave this terminal open, jupyter runs in it.
2. Open http://localhost:8890/lab/tree/part3/notebooks/ (no password). Part 3 uses port 8890 so it does not clash with part 1 (8889).
3. When you are done, stop jupyter with Ctrl+C in the terminal, or `docker compose down`.

**4. Notebook 1: cleaning** (about 3 minutes)

1. Double click `01_graph_clean.ipynb`, then *Run > Run All Cells*.
2. Wait until the status at the bottom left says `Idle`.
3. Check the last output, the cleaning log. The last row is `4 weak edges (trips < 100)` with 255 vertices and 17,724 edges.
4. Save with Ctrl+S (Cmd+S on a Mac).

What it creates: the clean graph tables in `data/parquet/graph/` (`vertices_clean`, `edges_clean`, `edges_snow_clean`, `edges_normal_clean`, `merge_map`) and two csv files in `part3/outputs/`.

**5. Notebook 2: analysis** (about 10 minutes, most of it is the sensitivity analysis). Do this after notebook 1 is finished.

1. Double click `02_graph_analysis.ipynb`, then *Run > Run All Cells*.
2. Wait until the status says `Idle`. The last printed line is the top 5 hubs.
3. Save with Ctrl+S (Cmd+S on a Mac).

What it creates: tables and charts in `part3/outputs/`.

To run the notebooks without a browser:

```
docker compose run --rm graph bash -c "cd part3/notebooks && jupyter nbconvert --to notebook --execute --inplace 01_graph_clean.ipynb 02_graph_analysis.ipynb"
```

The two notebooks in this repository already contain the results of our run (tables, counts and charts), so you can read them here on github without running anything.

## How to install GraphFrames

GraphFrames is a Spark package, so we don't install it with pip. Like in the course graph TP, the Spark session asks for it:

```
spark.jars.packages = graphframes:graphframes:0.8.4-spark3.5-s_2.12
```

(see `get_spark` in `src/graph_common.py`). Spark downloads the jar. The python part (`import graphframes`) is inside the jar, so in the code you first create the Spark session and only after that `import graphframes`. In the docker image this is already done for you.

Without docker you would need Spark 3.5 with Python 3.11 and the same package name.

## How it works (in short)

Three steps, one after the other. Step 1 is a python script, steps 2 and 3 are jupyter notebooks. Everything runs in docker.

| Step | What it does | Where the result goes |
|---|---|---|
| 1. `src/build_graph.py` | turns the 101 million trips into one edge per pair of zones (with trips and sums of distance, time and fare), for all days, snow days and normal days | `data/parquet/graph/` (raw tables) |
| 2. `notebooks/01_graph_clean.ipynb` | structural cleaning and 3 data quality rules | clean tables in `data/parquet/graph/`, counts in `part3/outputs/` |
| 3. `notebooks/02_graph_analysis.ipynb` | degrees, components, motifs, PageRank, sensitivity, link to part 1 and 2, charts | tables and charts in `part3/outputs/` |

The pipeline in one line: part 1 tables (`trips_clean`, `zones`, `weather_clean`) -> vertices and edges -> cleaning -> GraphFrame -> algorithms -> results. Part 1's `snow_change.csv` and part 2's `windows` come in at the end, to compare with the results.

## Data

Part 3 does not download anything new. All the data comes from part 1 (and part 2), so the licences are the same as in the [main README](../README.md).

| Input | What it is | Made by |
|---|---|---|
| `data/parquet/trips_clean` | 101,088,746 clean taxi trips | part 1 |
| `data/parquet/zones` | the 265 zones with borough and name | part 1 |
| `data/parquet/weather_clean` | 915 days of rain, snow and temperature (Central Park) | part 1 |
| `outputs/results/snow_change.csv` | change of trips per zone on snow days (66 busy zones) | part 1 |
| `part2/outputs/windows` | trips per zone in 15 minute windows on 23 Feb 2026, with the normal level | part 2 |

## The graph model

| Choice | What we did | Why |
|---|---|---|
| vertices | the 265 zones of the zone table, `id` = `LocationID` | same ids as in the part 1 tables |
| edges | one edge per (pick up zone `src`, drop off zone `dst`) | each edge is made of real trips. a trip has a direction (a to b is not b to a), so the graph is **directed** |
| weight | number of trips (`trips`). we also keep the sums of distance, duration and fare | the graph is **weighted**. one edge with a weight instead of millions of trips. we keep sums (not averages), so merging two zones stays exact |
| many trips on one pair | added up with `groupBy` in `build_graph.py` | so there are no parallel edges |
| time period | all 915 days (jul 2023 to dec 2025). also the 22 snow days and the 357 normal days (same definitions as part 1) | we compare the snow graph with the normal graph |
| labels (property graph) | `borough` and `service_zone` on the vertices, `scope` (internal or external) on the edges | zones and trips that leave NYC are different things |
| self-loops (252 edges, 3.76 million trips) | dropped, kept as the vertex property `self_trips` | the question is about flows between zones, and a loop only makes busy zones look more important |
| weak edges | edges with fewer than 100 trips are dropped (scaled by the number of days for the snow and normal graph) | that is about 1 trip every 9 days. without it the graph is almost complete (density 0.82) and says nothing |

Size of the final graph: **255 vertices, 17,724 edges, density 0.27**, mean degree 69.5. It is less than 1 MB, so it fits on one machine (see the end of this file).

### Where every attribute comes from

| Attribute | Where it comes from |
|---|---|
| vertex `id` | `zones.LocationID` (part 1) |
| `borough`, `zone`, `service_zone` | `zones.Borough`, `Zone`, `service_zone` (part 1), fixed by rules R1 and R2 |
| `trips_out`, `trips_in`, `self_trips` | counted from `trips_clean` (part 1) through the edges |
| edge `src`, `dst` | `trips_clean.PULocationID`, `DOLocationID` |
| edge `trips`, `sum_distance`, `sum_duration_min`, `sum_fare` | count and sums of `trips_clean.trip_distance`, `duration_min`, `fare_amount` for each pair of zones |
| period (all, snow, normal) | `trips_clean.pickup_date` joined with `weather_clean` (`snow_mm`, `prcp_mm`, `tmax_c`), same definitions as part 1 |
| edge `scope` (internal or external) | made by rule R3 |
| pagerank, degrees, components | computed in notebook 2 |

## What each step does

**Build** (`src/build_graph.py`, helpers in `src/graph_common.py`). Joins every trip with its day type (snow, normal or other), groups by pick up zone, drop off zone and day type, and counts the trips. Nothing is cleaned here.

**Clean** (`notebooks/01_graph_clean.ipynb`). First the structural problems, then the data quality rules. After every step the notebook prints how many vertices and edges are left.

| Step | Vertices | Edges |
|---|---|---|
| raw graph (zones and pairs of zones) | 265 | 56,191 |
| dangling edges (none) and parallel edges (none) | 265 | 56,191 |
| R1: merge duplicate zones | 262 | 55,819 |
| R2: placeholder text to NULL | 262 | 55,819 |
| R3: drop external edges and the 2 non-zones (264, 265) | 260 | 55,567 |
| drop self-loops | 260 | 55,315 |
| isolated vertices (none) | 260 | 55,315 |
| drop weak edges (under 100 trips), zones without an edge leave | 255 | 17,724 |

**Data quality rules** (graph entity dependencies: a pattern, a condition and a consequence). We find the violations with `find()` motif queries and then repair them:

| Rule | Pattern | Condition | Repair | Violations found |
|---|---|---|---|---|
| R1 | `(x); (y)` | same borough and zone name, different id | merge the vertices (smallest id stays) and add up the edges | 4 pairs, 5 ids of 2 zones (Corona 56 and 57, Governor's/Ellis/Liberty Island 103, 104, 105). 3 vertices merged away |
| R2 | `(x)` | a property is `N/A` or `Unknown` | set it to NULL | 2 vertices (264, 265), 5 values |
| R3 | `(x)-[e]->(y)` | `x` or `y` has no borough | set `e.scope = 'external'`, then drop those edges | 252 edges with 416,392 trips |

**The weak edge threshold** is chosen in notebook 1 with a table for 1, 5, 10, 50, 100, 500 and 1000 trips (edges, density, share of trips kept, components). 100 trips removes two thirds of the edges and keeps 99.0% of the trips. At 500 or 1000 we start to lose real zones.

**Analysis** (`notebooks/02_graph_analysis.ipynb`):
- **Exploration:** in and out degrees, weakly and strongly connected components, and motifs (two-way pairs, one-way edges, triangles).
- **PageRank** (the main algorithm), reset probability 0.15, 20 iterations (the notebook shows the ranks stop changing). The PageRank of GraphFrames **ignores the number of trips on an edge**, so we wrote a weighted version with `aggregateMessages` (`weighted_pagerank` in `src/graph_common.py`): a zone gives its rank to its neighbours in proportion to the trips. We checked that with all weights = 1 it gives the same as GraphFrames (difference 4e-7), and that its ranking is the same as networkx.
- **Label propagation** on the strong graph. It gives one single community here (the graph is too dense), so we report it but don't use it.
- **Sensitivity:** the ranking is compared with a baseline (weighted, directed, 100 trips, all days, reset 0.15) when we change one thing at a time: threshold, weighted or not, directed or not, time period, reset probability.
- **Link to part 1 and 2**, and scale-up or scale-out.

## Output files

| File | What is inside |
|---|---|
| `data/parquet/graph/vertices_raw`, `edges_all`, `edges_snow`, `edges_normal`, `periods` | the raw graph tables (step 1) |
| `data/parquet/graph/vertices_clean`, `edges_clean`, `edges_snow_clean`, `edges_normal_clean`, `merge_map` | the clean graph (without the weak edge threshold, notebook 2 applies it). `merge_map` says which old id became which new id |
| `part3/outputs/cleaning_log.csv`, `threshold_table.csv` | vertices and edges after every cleaning step, and the effect of the threshold |
| `part3/outputs/pagerank.csv` | one row per zone: weighted and unweighted pagerank, ranks, degrees |
| `part3/outputs/sensitivity.csv` | one row per variant: spearman with the baseline, top 10 overlap, top zone |
| `part3/outputs/*.png` | degree distribution, top 15 hubs, sensitivity, network picture |

## Results in short

- **Hubs:** with PageRank weighted by trips, the top zones are Upper East Side North, Upper East Side South, Midtown Center, Murray Hill and Times Sq/Theatre District, then Midtown East, Upper West Side South, East Chelsea, Lincoln Square East and Lenox Hill East. The origin hubs (where trips start) are almost the same, with JFK and LaGuardia high up.
- **Structure:** one weakly connected component. In the biggest strongly connected component are 222 zones, the other 33 are dead ends (trips come in, none go out), mostly in Staten Island. 80% of the edges are part of a two-way pair, 3,484 edges are one-way (mostly Manhattan to Newark and JFK to outer zones).
- **Weights matter most:** without weights only 2 of the top 10 zones stay the same (spearman 0.90). The threshold matters little between 1 and 100 trips (0.98 to 0.99), at 1000 trips it is 0.89. Direction, time period and reset probability change the ranking only a little (0.97 to 0.999).
- **Link to part 1 (snow):** hubs lost 8.1% of their trips in snow, the other busy zones 0.7% (not significant, p = 0.10). The biggest losers (LaGuardia, East Elmhurst, Battery Park City, JFK) are airports and outer zones, not hubs. PageRank vs the snow loss has spearman -0.21, plain demand -0.30. In the snow graph the hubs and the airports lose importance (-7.6%) and Queens and the Bronx gain.
- **Link to part 2 (23 Feb 2026):** the 10 hubs lost 79.8% against 71.9% for the other zones (p = 0.01). But plain normal demand explains the loss better (spearman -0.53) than PageRank (-0.20).
- **Answer:** the zones that lose most are only partly the hubs. Hubs lose a bit more than other zones, but the biggest losses are at airports and outer zones, and being a hub mostly tells how busy a zone is, not how much it loses in bad weather.
- **Scale-up or scale-out:** the graph is smaller than 1 MB, so one machine is enough (networkx is faster than Spark here). The scale-out part is building the graph from 101 million trips, and Spark does that.

Things to remember: part 1 has only 66 busy zones and part 2 only 47 zones we can judge, so the correlations are weak evidence. There are only 22 snow days and one storm day. We compare averages, this does not prove the weather is the cause.

## Project folder

```
run.sh                              runs everything end to end, see "how to run everything" above
Dockerfile, compose.yaml            jupyter with spark and graphframes in docker (from the course graph TP)
warmup.py                           starts spark once while the image is built, to download the graphframes jar
src/build_graph.py                  step 1: part 1 tables to raw graph tables
src/graph_common.py                 shared code: spark session, constants, weighted pagerank, helpers
notebooks/01_graph_clean.ipynb      step 2: structural cleaning and data quality rules
notebooks/02_graph_analysis.ipynb   step 3: algorithms, sensitivity, links, charts
outputs/                            created by the notebooks (not in git)
```

The graph tables are written to `data/parquet/graph/` in the project root (not in git).

## If something goes wrong

- `data/parquet/trips_clean ... is missing` from `run.sh`: run part 1 first (see the [main README](../README.md)).
- `No module named 'graphframes'`: the Spark session has to exist before `import graphframes`. In your own code create the session first (`get_spark()` in `src/graph_common.py`).
- The first Spark start is slow or cannot download the jar: you are offline and the image was built without internet. Build the image again with internet (`docker compose build`).
- Killed or java memory errors: give docker more memory in the settings.
- "Answer from Java side is empty" in a notebook: two things were running at the same time (two notebooks, or a notebook and `build_graph.py`). Run `docker compose down` and run one step at a time.
- `vertices_clean` or `edges_clean` not found in notebook 2: run notebook 1 first. `vertices_raw` not found in notebook 1: run step 2 (`build_graph.py`) first.
- Port 8890 already in use: stop the other jupyter, or change the port in `compose.yaml`.
- The part 2 section of notebook 2 says `part2/outputs/windows not found`: run part 2 first. It is the only part that needs it, everything else works without.
