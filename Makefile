.PHONY: lint types unit fmt up down doctor integration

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

up:
	test -f .env || uv run launchpad env init --example .env.example --out .env
	docker compose --env-file .env --profile demo up -d --build --wait
	docker compose --env-file .env --profile demo run --rm app launchpad doctor

doctor:
	docker compose --env-file .env --profile demo run --rm app launchpad doctor

# Volumes are kept.
down:
	test ! -f .env || docker compose --env-file .env --profile demo down
	test ! -f .env.test || ENV_FILE=.env.test docker compose --env-file .env.test -p fdl-test --profile test down

integration:
	test -f .env.test || uv run launchpad env init --example .env.test.example --out .env.test
	ENV_FILE=.env.test docker compose --env-file .env.test -p fdl-test --profile test up -d --build --wait
	uv run pytest tests/integration -q -m integration
