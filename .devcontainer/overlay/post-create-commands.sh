#!/bin/bash -xe

GIT_ROOT=$(git rev-parse --show-toplevel)

# Install node packages if this particular repo has a package.json
[ -f "$GIT_ROOT/package.json" ] && npm install

echo "Hatch (Python): $(hatch --version)"

# Python deps (optional): install into a local .venv so Python can import pyspark.
if [ -f "$GIT_ROOT/requirements.txt" ]; then
	echo "Installing Python deps from requirements.txt using uv..."
	cd "$GIT_ROOT"
	uv venv --python 3.12
    source .venv/bin/activate
	uv pip install -r requirements.txt
fi
