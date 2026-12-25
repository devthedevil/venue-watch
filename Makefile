# Common tasks. `make install` once, then the rest.

PYTHON ?= python3
VENV   ?= .venv
BIN    := $(VENV)/bin

.PHONY: install test test-fast lint demo preflight clean

install:            ## create a virtualenv and install the package with dev tools
	$(PYTHON) -m venv $(VENV)
	$(BIN)/pip install --quiet -e . -r requirements-dev.txt

test:               ## run every test, including the end-to-end fault scenarios
	$(BIN)/pytest

test-fast:          ## skip the nine end-to-end scenarios (about 20 seconds)
	$(BIN)/pytest -m "not scenario"

lint:               ## ruff for Python, shellcheck for Bash if it is installed
	$(BIN)/ruff check .
	$(BIN)/ruff format --check .
	@if command -v shellcheck >/dev/null; then shellcheck scripts/*.sh; \
	else echo "shellcheck not installed; skipping"; fi

demo:               ## run all nine fault scenarios and write reports to out/
	$(BIN)/venuewatch scenario all

preflight:          ## read-only host check
	./scripts/preflight.sh

clean:
	rm -rf $(VENV) out run build *.egg-info .pytest_cache .ruff_cache
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
