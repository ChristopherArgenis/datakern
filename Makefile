PYTHON ?= python3

.PHONY: install dev test unit integration adversary lint format typecheck lint-contracts lint-metrics check bench api-docs use-cases prototype worker-image dist dist-check clean

install:
	$(PYTHON) -m pip install -e .

dev:
	$(PYTHON) -m pip install -e ".[dev]"

test:
	$(PYTHON) -m pytest

unit:
	$(PYTHON) -m pytest tests/unit

integration:
	$(PYTHON) -m pytest tests/integration -m integration

adversary:
	$(PYTHON) -m pytest tests/adversary -m adversary

lint:
	$(PYTHON) -m ruff check src tests tools examples benchmarks

format:
	$(PYTHON) -m ruff format src tests tools examples benchmarks
	$(PYTHON) -m ruff check --fix src tests tools examples benchmarks

typecheck:
	$(PYTHON) -m mypy

lint-contracts:
	$(PYTHON) -m datakern lint-contracts configs --strict

lint-metrics:
	$(PYTHON) -m datakern lint-metrics configs

check: lint typecheck lint-contracts lint-metrics test

bench:
	PYTHONPATH=src $(PYTHON) benchmarks/run.py --quick --check

api-docs:
	$(PYTHON) tools/gen_api_reference.py

use-cases:
	PYTHONPATH=src $(PYTHON) examples/use_cases/certified_etl.py
	PYTHONPATH=src $(PYTHON) examples/use_cases/ml_experiment.py
	PYTHONPATH=src $(PYTHON) examples/use_cases/live_inference.py
	PYTHONPATH=src $(PYTHON) examples/use_cases/analytics_layer2.py
	PYTHONPATH=src $(PYTHON) examples/use_cases/ml_lifecycle.py

prototype:
	PYTHONPATH=src $(PYTHON) examples/prototype.py

worker-image:
	docker build -t datakern-worker .

dist:
	$(PYTHON) tools/reproducible_build.py --out dist

dist-check:
	$(PYTHON) tools/reproducible_build.py --out dist --check

clean:
	rm -rf build dist *.egg-info .pytest_cache .mypy_cache .ruff_cache .coverage htmlcov
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
