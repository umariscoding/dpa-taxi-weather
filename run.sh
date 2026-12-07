#!/usr/bin/env bash
# sets up part 1 end to end: downloads the data, builds the image, ingests
# the raw files into parquet, and starts jupyter.
# after this script finishes, just open jupyter and run the 2 notebooks by hand.
set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT" || { echo "cant find the project folder, something is wrong with this checkout"; exit 1; }

fail() {
    echo ""
    echo "FAILED: $1"
    exit 1
}

echo "checking docker is up..."
docker info >/dev/null 2>&1 || fail "docker does not seem to be running. start docker desktop and try again"

echo "checking python3 is around (only used for the download step)..."
PYTHON=python3
command -v python3 >/dev/null 2>&1 || PYTHON=python
command -v "$PYTHON" >/dev/null 2>&1 || fail "no python3 (or python) found on your computer, install one and try again"

echo "downloading the data (data/raw/, can take a while on a slow connection)..."
"$PYTHON" src/download_data.py || fail "download_data.py failed, check the error above. its safe to just run ./run.sh again, finished files are skipped"

echo "building the docker image (first time this can take a while)..."
docker compose build || fail "docker compose build did not work, check the error above"

echo "ingesting the raw files into parquet (data/parquet/, about a minute)..."
docker compose run --rm notebook python src/ingest.py || fail "ingest.py failed, check the error above"

echo "starting jupyter..."
docker compose up -d || fail "docker compose up did not work, check the error above"

echo ""
echo "all set. open http://localhost:8889/lab/tree/notebooks/ and run, in order:"
echo "  1. 01_clean.ipynb"
echo "  2. 02_analysis.ipynb"
echo "(Run > Run All Cells in each one. only run 1 notebook at a time, each spark job needs 4 GB.)"
echo "when you are done: docker compose down"
