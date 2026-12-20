set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT/part3" || { echo "cant find the part3 folder, something is wrong with this checkout"; exit 1; }

fail() {
    echo ""
    echo "FAILED: $1"
    exit 1
}

echo "checking docker is up..."
docker info >/dev/null 2>&1 || fail "docker does not seem to be running. start docker desktop and try again"

echo "checking part 1 is done (we need data/parquet/trips_clean, zones and weather_clean)..."
for t in trips_clean zones weather_clean; do
    [ -d "$ROOT/data/parquet/$t" ] || fail "data/parquet/$t is missing. run part 1 first (see the main README), then come back here"
done

echo "building the image (first time this takes a few minutes, it downloads graphframes)..."
docker compose build || fail "docker compose build did not work, check the error above"

echo "building the graph tables from the trips (about 2 minutes)..."
docker compose run --rm graph python part3/src/build_graph.py || fail "build_graph.py failed, check the error above"

echo "starting jupyter..."
docker compose up -d || fail "docker compose up did not work, check the error above"

echo ""
echo "all set. open http://localhost:8890/lab/tree/part3/notebooks/ and run, in order:"
echo "  1. 01_graph_clean.ipynb"
echo "  2. 02_graph_analysis.ipynb"
echo "(Run > Run All Cells in each one. only run 1 notebook at a time.)"
echo "to stop jupyter: docker compose down"
