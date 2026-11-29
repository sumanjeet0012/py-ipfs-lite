.PHONY: help install-dev format fix lint typecheck test pr check docs clean

PYTHON_FILES := $(shell git ls-files '*.py')

help:
	@echo "install-dev - install package and dev/test dependencies"
	@echo "format      - run code formatting"
	@echo "lint        - run lint checks"
	@echo "typecheck   - run static type checks"
	@echo "test        - run unit tests"
	@echo "check       - run lint + typecheck + tests"
	@echo "docs        - build and serve documentation locally"
	@echo "clean       - remove generated/cache artifacts"

install-dev:
	uv sync --locked --python 3.12 --all-extras

format:
	uv run --no-sync ruff format $(PYTHON_FILES)

fix:
	uv run --no-sync ruff check --fix $(PYTHON_FILES)

lint:
	uv run --no-sync pre-commit run --all-files --show-diff-on-failure

typecheck:
	uv run --no-sync pre-commit run mypy-local --all-files

test:
	uv run --no-sync pytest -n auto tests

pr: clean fix lint typecheck test

check: lint typecheck test

docs:
	uv run --no-sync mkdocs serve

clean:
	rm -rf .pytest_cache .mypy_cache .ruff_cache .tox build dist *.egg-info site
