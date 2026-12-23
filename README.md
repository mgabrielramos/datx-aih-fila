# `datx-aih-fila`

Pipeline reproduzível, API interna e aplicação Web/PWA para transformar microdados públicos do **SIH/SUS (DATASUS)** em uma **fila operacional priorizada e auditável** de AIHs rejeitadas.

> **Estado atual**: Etapas 1 a 5 concluídas (fundação, coleta idempotente SP `2026-05` a `2026-10`, conversão Bronze versionada, Silver sem PII enriquecida e Gold: ciclo `RJ -> RD`, prazos, fila priorizada e marts agregados).

---

## Objetivo

1. Coletar arquivos públicos do SIH/SUS (`RJ` e `RD` como núcleo obrigatório; `ER`, CNES e SIGTAP como fontes enriquecedoras resilientes) a partir do FTP oficial do DATASUS (`ftp://ftp.datasus.gov.br/dissemin/publicos/SIHSUS/200801_/Dados/`).
2. Registrar origem, competência, data UTC de coleta e hash SHA-256 de forma idempotente.
3. Converter `.dbc` para Parquet (`bronze`, camada bruta interna versionada por hash do DBC + versão do conversor — **não é saída pública**), padronizar e remover campos pessoais (`silver`) e consolidar o ciclo de vida das contas rejeitadas (`gold`).
4. Verificar se cada AIH rejeitada reaparece aprovada em competência `RD` posterior (mantendo `match_exato` na métrica principal e `match_aih_cnes_revisado` isolado e auditável).
5. Priorizar a fila por **prazo federal estimado** (Portaria SAES/MS nº 1.110/2021, referência padrão **`2026-12`**, configurável), valor associado (`VAL_TOT`), hospital (`CNES`) e procedimento (`PROC_REA`).
6. Servir os resultados via **API interna (FastAPI)** desacoplada e **aplicação Web/PWA** instalável (desktop e celular), além de tabelas abertas (`.parquet`/`.csv`) e relatório metodológico em Markdown.

---

## Arquitetura

```text
FTP DATASUS (RJ, RD, ER + TAB_SIH / SIGTAP / CNES)
   │
   ▼
Motor de Dados (src/datx_aih_fila/pipeline)
   ├── data/raw/       (.dbc originais + catálogo DuckDB com SHA-256)
   ├── data/aux/       (TAB_SIH.zip, TabelaUnificada SIGTAP, CNES estabelecimentos)
   ├── data/bronze/    (Parquet bruto interno versionado — NÃO público; PII preservada p/ auditoria)
   ├── data/silver/    (padronizado, remoção obrigatória de PII, deduplicado por conta_key)
   ├── data/gold/      (fato ciclo RJ->RD + fila priorizada + marts + auditoria)
   ├── outputs/public/ (saídas públicas 100% agregadas em Parquet e CSV)
   └── reports/        (relatório metodológico Markdown reproduzível)
   │
   ▼
API Interna (src/datx_aih_fila/api — FastAPI /api/v1/...)
   │
   ▼
Aplicação Web / PWA (src/datx_aih_fila/web — instalável em desktop e celular)
```

Decisões técnicas e modelo de dados:
- [ADR 0001 — Stack Python + datasuspy + Parquet + DuckDB](docs/adr/0001-stack-python-datasuspy-duckdb-parquet.md)
- [ADR 0002 — Chave Composta e Separação do `match_aih_cnes_revisado`](docs/adr/0002-chave-conta-e-separacao-match-revisado.md)
- [ADR 0003 — Arquitetura Desacoplada (Motor + API Interna + PWA)](docs/adr/0003-arquitetura-desacoplada-api-e-pwa.md)
- [Modelo de Dados](docs/modelo-dados.md)
- [Política de Remoção de PII — Camada Silver](docs/pii-governanca-silver.md)
- [Riscos, Hipóteses e Limitações](docs/riscos-hipoteses.md)

---

## Instalação e execução local

Pré-requisitos: **Python 3.12+** e **`uv`** ([instalação do uv](https://docs.astral.sh/uv/getting-started/installation/)).

```bash
# 1. Instalar dependências de forma determinística
uv sync

# 2. (Opcional) Copiar variáveis de ambiente padrão
cp .env.example .env

# 3. Inicializar diretórios e catálogo de metadados DuckDB
uv run datx-aih-fila init

# 4. Coletar RJ, RD (obrigatórios), ER e tabelas auxiliares (CNES/SIGTAP) de forma idempotente
uv run datx-aih-fila fetch --uf SP --qtd-competencias 6 --competencia-referencia 2026-12

# 5. Converter .dbc coletados para Parquet Bronze (versionado, com validações e inventário auxiliar)
uv run datx-aih-fila convert --uf SP --competencia-referencia 2026-12

# 6. Gerar camada Silver (padronização, remoção de PII, unicidade de chave e enriquecimento)
uv run datx-aih-fila stage --uf SP --competencia-referencia 2026-12

# 7. Gerar camada Gold (ciclo RJ->RD posterior, prazos, fila operacional e marts agregados)
uv run datx-aih-fila match --uf SP --competencia-referencia 2026-12

# 8. Conferir configuração efetiva e status do catálogo
uv run datx-aih-fila config
uv run datx-aih-fila status
```

### Rodar testes e lint

```bash
uv run pytest -v
uv run ruff check src tests
```

---

## Como exportar, publicar no GitHub e executar fora do ambiente remoto

O repositório vive em `/home/antigravity/datx-aih-fila` e foi projetado para ser 100% portável (sem caminhos absolutos hardcoded no código).

### 1. Publicar diretamente no GitHub a partir do ambiente remoto (ou local)

```bash
cd /home/antigravity/datx-aih-fila
git add .
git commit -m "feat: etapa 1 - fundacao do repositorio, metadados e ADRs"

# Criando um repositório novo com GitHub CLI (gh)
gh repo create datx-aih-fila --private --source=. --remote=origin --push

# Ou conectando a um repositório já criado manualmente no GitHub:
# git remote add origin https://github.com/<seu-usuario>/datx-aih-fila.git
# git push -u origin main
```

### 2. Exportar como pacote compacto (sem depender do GitHub)

```bash
# Gera arquivo .tar.gz limpo apenas com arquivos versionados pelo Git
git -C /home/antigravity/datx-aih-fila archive --format=tar.gz -o datx-aih-fila.tar.gz HEAD
```

### 3. Executar na sua máquina (Linux, macOS ou Windows)

```bash
git clone https://github.com/<seu-usuario>/datx-aih-fila.git
cd datx-aih-fila
uv sync
uv run datx-aih-fila init
uv run pytest -v
```

> **Nota sobre dados**: `.gitignore` exclui `data/raw/`, `data/bronze/`, `data/silver/`, `data/gold/`, `data/metadata/*.duckdb` e `outputs/operacional/` para manter o repositório leve e evitar versionar dados operacionais ou pesados; toda a base é reproduzida executando `uv run datx-aih-fila run-all` (disponível a partir das próximas etapas).

---

## Regras de interpretação financeira

- **Valor associado a uma AIH rejeitada não é automaticamente perda de caixa.**
- O sistema separa explicitamente: (1) valor associado às AIHs rejeitadas, (2) valor das não reaparecidas aprovadas, (3) valor ainda dentro do prazo federal estimado (Portaria SAES/MS nº 1.110/2021) e (4) impacto financeiro real (dependente do contrato, teto MAC e regras FAEC do hospital).
- A saída pública é sempre agregada e sem dados pessoais de pacientes.
