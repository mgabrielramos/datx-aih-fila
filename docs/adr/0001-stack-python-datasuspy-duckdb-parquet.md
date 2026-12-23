# ADR 0001: Stack Python 3.12 + `datasuspy` + Parquet + DuckDB

- **Status**: Aceita
- **Data**: 2026-12-23
- **Contexto**: O pipeline precisa baixar arquivos `.dbc` do SIH/SUS no FTP público do DATASUS, convertê-los para formato aberto, cruzar ~1,5 milhão de registros `RD` com ~80 mil registros `RJ` (6 meses de SP), garantir idempotência, testes automatizados e integração futura com n8n e aplicação Web/PWA.

## Decisão

Adotar:
1. **Python 3.12 gerenciado com `uv`** (`pyproject.toml` + `uv.lock`) para instalação determinística sem dependências de sistema pesadas.
2. **`datasuspy`** (núcleo Rust com wheels pré-compilados para Linux, macOS e Windows) para leitura direta de `.dbc` em Apache Arrow, sem arquivo `.dbf` intermediário. Em benchmark real neste ambiente, `RDSP2610.dbc` (260.656 linhas, 114 colunas) foi lido em 2,43 s e `RJSP2610.dbc` (13.618 linhas, 91 colunas) em 0,17 s.
3. **Apache Parquet** como formato aberto de armazenamento entre camadas (`bronze`, `silver`, `gold`) e **DuckDB** como motor analítico SQL embarcado e catálogo de metadados (`data/metadata/catalog.duckdb`).
4. **`pytest` + `ruff`** para testes automatizados e verificação estática.

## Alternativas consideradas

- **R (`microdatasus` / `read.dbc`)**: maduro para pesquisa, mas exige runtime R, tem menor ergonomia para construir API HTTP interna + PWA e maior fricção operacional em pipelines integrados com n8n.
- **PostgreSQL + scripts Python/`dbfread`**: adiciona dependência de servidor de banco de dados e é significativamente mais lento na conversão `.dbc -> .dbf -> SQL`.

## Consequências

- Instalação e reprodução local ou em container Docker ficam reduzidas a `uv sync`.
- Transformações analíticas ficam em SQL explícito e auditável no DuckDB.
- Caso um arquivo `.dbc` legado apresente particularidade não suportada por `datasuspy`, a camada de conversão está isolada para permitir fallback sem impactar as camadas seguintes.
