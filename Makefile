.PHONY: install lint format test init-db fetch convert stage match report api run-all serve clean-cache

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

fetch:
	uv run datx-aih-fila fetch --uf SP --qtd-competencias 6 --competencia-referencia 2026-12

convert:
	uv run datx-aih-fila convert --uf SP --competencia-referencia 2026-12

stage:
	uv run datx-aih-fila stage --uf SP --competencia-referencia 2026-12

match:
	uv run datx-aih-fila match --uf SP --competencia-referencia 2026-12

report:
	uv run datx-aih-fila report --uf SP --competencia-referencia 2026-12

api:
	uv run datx-aih-fila api --host 127.0.0.1 --port 8000

run-all:
	uv run datx-aih-fila run-all --uf SP --qtd-competencias 6 --competencia-referencia 2026-12

serve:
	uv run datx-aih-fila serve --host 127.0.0.1 --port 8000

clean-cache:
	rm -rf .pytest_cache .ruff_cache
