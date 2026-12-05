.PHONY: lint types unit fmt

lint:
	uv run ruff check src tests
	uv run ruff format --check src tests

types:
	uv run mypy src

unit:
	uv run pytest tests/unit -q -m "not integration"

fmt:
	uv run ruff format src tests
	uv run ruff check --fix src tests
