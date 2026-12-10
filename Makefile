PYTHON ?= python3

.PHONY: install dev test unit adversary lint format typecheck lint-contracts check dist dist-check clean

install:
	$(PYTHON) -m pip install -e .

dev:
	$(PYTHON) -m pip install -e ".[dev]"

test:
	$(PYTHON) -m pytest

unit:
	$(PYTHON) -m pytest tests/unit

adversary:
	$(PYTHON) -m pytest tests/adversary -m adversary

lint:
	$(PYTHON) -m ruff check src tests

format:
	$(PYTHON) -m ruff format src tests
	$(PYTHON) -m ruff check --fix src tests

typecheck:
	$(PYTHON) -m mypy

lint-contracts:
	$(PYTHON) -m datakern lint-contracts configs --strict

check: lint typecheck lint-contracts test

dist:
	$(PYTHON) tools/reproducible_build.py --out dist

dist-check:
	$(PYTHON) tools/reproducible_build.py --out dist --check

clean:
	rm -rf build dist *.egg-info .pytest_cache .mypy_cache .ruff_cache .coverage htmlcov
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
