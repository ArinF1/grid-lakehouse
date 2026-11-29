.PHONY: setup check lint test up smoke down replay
setup:
	uv sync --locked
lint:
	uv run --locked ruff check .
	uv run --locked ruff format --check .
	uv run --locked mypy
test:
	uv run --locked pytest
check: lint test
	docker compose config --quiet
up:
	docker compose up -d --build
smoke:
	uv run --locked python docker/smoke.py
down:
	docker compose down
replay:
	uv run --locked python -m nordic_grid.ingestion.replay_fixtures
