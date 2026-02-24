PYTHON ?= python

.PHONY: install test lint run dry-run

install:
	$(PYTHON) -m pip install -e .[dev]

test:
	pytest

lint:
	ruff check src tests

run:
	agricloud --fields-dir Sample_data/Sample_data --output-dir outputs --start-date 2025-01-01 --end-date 2026-02-19

dry-run:
	agricloud --dry-run

