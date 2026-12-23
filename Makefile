.PHONY: install lint format test init-db run-all serve clean-cache

install:
	uv sync

lint:
	uv run ruff check src tests

format:
	uv run ruff format src tests

test:
	uv run pytest -v

init-db:
	uv run datx-aih-fila init

run-all:
	uv run datx-aih-fila run-all

serve:
	uv run datx-aih-fila serve

clean-cache:
	rm -rf .pytest_cache .ruff_cache
