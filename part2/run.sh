set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT/part2" || { echo "cant find the part2 folder, something is wrong with this checkout"; exit 1; }

fail() {
    echo ""
    echo "FAILED: $1"
    exit 1
}

echo "checking docker is up..."
docker info >/dev/null 2>&1 || fail "docker does not seem to be running. start docker desktop and try again"

echo "checking part 1 is done (we need data/parquet/trips_clean and data/parquet/zones)..."
if [ ! -d "$ROOT/data/parquet/trips_clean" ] || [ ! -d "$ROOT/data/parquet/zones" ]; then
    fail "part 1 output is missing. run part 1 first (see the main README), then come back here"
fi

echo "building the images (first time this can take a few minutes)..."
docker compose build || fail "docker compose build did not work, check the error above"

echo "starting kafka and jupyter..."
docker compose up -d || fail "docker compose up did not work, check the error above"

echo "waiting for kafka to be healthy..."
tries=0
until [ "$(docker inspect -f '{{.State.Health.Status}}' kafka 2>/dev/null)" = "healthy" ]; do
    tries=$((tries + 1))
    if [ "$tries" -gt 40 ]; then
        docker compose logs kafka | tail -30
        fail "kafka never became healthy, see the logs above (docker compose logs kafka)"
    fi
    sleep 3
done
echo "kafka is healthy"

echo "building the baseline from part 1 (data/parquet/baseline_normal)..."
docker compose run --rm --no-deps jupyter python part2/src/make_baseline.py || fail "make_baseline.py failed, check the error above"

echo "replaying the sample into kafka (this takes about 6 minutes at the default speed)..."
docker compose --profile replay run --rm producer || fail "the producer failed, check the error above. you can retry just this step with: docker compose --profile replay run --rm producer"

echo ""
echo "all set. open http://localhost:8888/lab/tree/notebooks/ and run, in order:"
echo "  1. 01_stream.ipynb"
echo "  2. 02_experiments.ipynb"
echo "  3. 03_analysis.ipynb"
echo "(Run > Run All Cells in each one. only run 1 notebook at a time.)"
