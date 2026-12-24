# `datx-aih-fila`

Pipeline reproduzível, API interna e aplicação Web/PWA para transformar microdados públicos do **SIH/SUS (DATASUS)** em uma **fila operacional priorizada e auditável** de AIHs rejeitadas.

> **Estado atual**: Etapas 1 a 7 concluídas (fundação, coleta idempotente SP `2026-05` a `2026-10`, conversão Bronze versionada, Silver sem PII enriquecida, Gold com ciclo `RJ -> RD`/prazos/fila/marts, relatório metodológico reproduzível em `reports/relatorio-metodologico.md`, API interna FastAPI com exportações CSV/PDF e job de atualização assíncrono, e aplicação Web/PWA responsiva e instalável).

---

## Objetivo

1. Coletar arquivos públicos do SIH/SUS (`RJ` e `RD` como núcleo obrigatório; `ER`, CNES e SIGTAP como fontes enriquecedoras resilientes) a partir do FTP oficial do DATASUS (`ftp://ftp.datasus.gov.br/dissemin/publicos/SIHSUS/200801_/Dados/`).
2. Registrar origem, competência, data UTC de coleta e hash SHA-256 de forma idempotente.
3. Converter `.dbc` para Parquet (`bronze`, camada bruta interna versionada por hash do DBC + versão do conversor — **não é saída pública**), padronizar e remover campos pessoais (`silver`) e consolidar o ciclo de vida das contas rejeitadas (`gold`).
4. Verificar se cada AIH rejeitada reaparece aprovada em competência `RD` posterior (mantendo `match_exato` na métrica principal e `match_aih_cnes_revisado` isolado e auditável).
5. Priorizar a fila por **prazo federal estimado** (Portaria SAES/MS nº 1.110/2021, referência padrão **`2026-12`**, configurável), valor associado (`VAL_TOT`), hospital (`CNES`) e procedimento (`PROC_REA`).
6. Servir os resultados via **API interna (FastAPI)** desacoplada e **aplicação Web/PWA** instalável (desktop, tablet e celular), além de exportações CSV/PDF, tabelas abertas (`.parquet`/`.csv`) e relatório metodológico em Markdown.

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
   └── reports/        (relatorio-metodologico.md reproduzível e sem n_aih/PII)
   │
   ▼
API Interna (src/datx_aih_fila/api — FastAPI /api/v1/..., export CSV/PDF, jobs/refresh, OpenAPI /docs)
   │
   ▼
Aplicação Web / PWA (src/datx_aih_fila/web — servida em /, responsiva e instalável)
```

Decisões técnicas e modelo de dados:
- [ADR 0001 — Stack Python + datasuspy + Parquet + DuckDB](docs/adr/0001-stack-python-datasuspy-duckdb-parquet.md)
- [ADR 0002 — Chave Composta e Separação do `match_aih_cnes_revisado`](docs/adr/0002-chave-conta-e-separacao-match-revisado.md)
- [ADR 0003 — Arquitetura Desacoplada (Motor + API Interna + PWA)](docs/adr/0003-arquitetura-desacoplada-api-e-pwa.md)
- [Modelo de Dados](docs/modelo-dados.md)
- [Política de Remoção de PII — Camada Silver](docs/pii-governanca-silver.md)
- [Riscos, Hipóteses e Limitações](docs/riscos-hipoteses.md)
- [Relatório Metodológico (gerado pelo pipeline)](reports/relatorio-metodologico.md)

---

## Instalação e execução local

Pré-requisitos: **Python 3.12+** e **`uv`** ([instalação do uv](https://docs.astral.sh/uv/getting-started/installation/)).

```bash
# 1. Instalar dependências de forma determinística
uv sync

# 2. (Opcional) Copiar variáveis de ambiente padrão
cp .env.example .env

# 3. Executar o pipeline completo ponta a ponta (init -> fetch -> convert -> stage -> match -> report)
uv run datx-aih-fila run-all --uf SP --qtd-competencias 6 --competencia-referencia 2026-12

# (Alternativa passo a passo para auditoria ou orquestração via n8n)
uv run datx-aih-fila init
uv run datx-aih-fila fetch --uf SP --qtd-competencias 6 --competencia-referencia 2026-12
uv run datx-aih-fila convert --uf SP --competencia-referencia 2026-12
uv run datx-aih-fila stage --uf SP --competencia-referencia 2026-12
uv run datx-aih-fila match --uf SP --competencia-referencia 2026-12
uv run datx-aih-fila report --uf SP --competencia-referencia 2026-12

# Conferir configuração efetiva e status do catálogo
uv run datx-aih-fila config
uv run datx-aih-fila status
```

### Rodar a aplicação Web/PWA + API interna localmente

```bash
# Opção 1 (recomendada): servidor integrado Web/PWA (/) + API (/api/v1/...) + OpenAPI (/docs)
uv run datx-aih-fila serve --host 127.0.0.1 --port 8000

# Opção 2: via Makefile
make serve

# Opção 3: via uvicorn diretamente com reload para desenvolvimento
uv run uvicorn datx_aih_fila.api.app:app --host 127.0.0.1 --port 8000 --reload
```

Com o servidor rodando localmente:
- **Aplicação Web/PWA**: `http://127.0.0.1:8000/` (instalável em desktop/celular; Service Worker cacheia apenas o shell estático, nunca dados operacionais de `/api/*`).
- **OpenAPI / Swagger UI**: `http://127.0.0.1:8000/docs` e esquema em `http://127.0.0.1:8000/openapi.json`.

#### Exemplos de chamadas (`curl`)

```bash
# Saúde e status do catálogo + job de atualização
curl -s http://127.0.0.1:8000/health | jq .
curl -s http://127.0.0.1:8000/api/v1/status | jq '{uf_padrao, competencia_referencia_configurada, total_gold_ativos, job_atualizacao}'

# Resumo executivo (valores financeiros separados) e coortes com censura à direita
curl -s http://127.0.0.1:8000/api/v1/resumo | jq '{meta, reconciliacao_silver_gold, valores_separados_eventos_rj}'
curl -s "http://127.0.0.1:8000/api/v1/resumo/competencias?competencia=2026-07" | jq .

# Agregados paginados (hospital, município, procedimento, erro e faixa de prazo)
curl -s "http://127.0.0.1:8000/api/v1/hospitais?municipio=SAO+PAULO&page=1&page_size=5" | jq '{pagination, items: [.items[] | {cnes, cnes_nome_fantasia, val_tot_sem_match_exato_no_prazo}]}'
curl -s "http://127.0.0.1:8000/api/v1/hospitais/9491112" | jq '{hospital: .hospital.cnes_nome_fantasia, fila_resumo, por_competencia}'
curl -s "http://127.0.0.1:8000/api/v1/municipios?q=SOROCABA&page=1&page_size=5" | jq .
curl -s "http://127.0.0.1:8000/api/v1/procedimentos?q=ARTROPLASTIA&page=1&page_size=5" | jq .
curl -s "http://127.0.0.1:8000/api/v1/erros?erro=060082" | jq .
curl -s "http://127.0.0.1:8000/api/v1/faixas-prazo?dentro_prazo=true" | jq .

# Fila operacional priorizada com filtros combinados, ordenação determinística e paginação
curl -s "http://127.0.0.1:8000/api/v1/fila?faixa_prazo=critico_0_comp&valor_min=10000&sort_by=val_tot&sort_dir=desc&page=1&page_size=10" | jq '{pagination, totais_filtrados, primeiro_item: .items[0]}'

# Exportação CSV da fila filtrada (operacional, zero PII de paciente)
curl -s -o fila-critica.csv "http://127.0.0.1:8000/api/v1/export/csv?faixa_prazo=critico_0_comp&valor_min=10000"

# Exportação PDF público/agregado (resumo, relatório ou ficha hospitalar; zero n_aih/PII)
curl -s -o resumo-executivo.pdf "http://127.0.0.1:8000/api/v1/export/pdf?escopo=resumo"
curl -s -o relatorio-metodologico.pdf "http://127.0.0.1:8000/api/v1/export/pdf?escopo=relatorio"
curl -s -o hospital-9491112.pdf "http://127.0.0.1:8000/api/v1/export/pdf?cnes=9491112"

# Disparo assíncrono de atualização (retorna 202 Accepted; retorna 409 se já houver job ativo)
curl -s -X POST http://127.0.0.1:8000/api/v1/jobs/refresh -H "Content-Type: application/json" -d '{"incluir_fetch": true}' | jq .
curl -s http://127.0.0.1:8000/api/v1/jobs/refresh | jq '{job_id, status, etapa_atual, percentual, arquivos_processados}'

# Auditoria de qualidade Gold, domínios de filtros e relatório metodológico Markdown
curl -s http://127.0.0.1:8000/api/v1/qualidade | jq '{qualidade_cruzamento: .qualidade_cruzamento.gold_fato_linhas, revisados: (.amostra_anonimizada_match_revisado | length)}'
curl -s http://127.0.0.1:8000/api/v1/filtros | jq '{competencias, faixas_prazo, subfaixas_fila}'
curl -s http://127.0.0.1:8000/api/v1/relatorio | jq '{caminho_relatorio, sha256_resumido, tamanho_bytes}'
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
uv run datx-aih-fila run-all --uf SP --qtd-competencias 6 --competencia-referencia 2026-12
uv run datx-aih-fila serve --host 127.0.0.1 --port 8000
```

> **Nota sobre dados**: `.gitignore` exclui `data/raw/`, `data/bronze/`, `data/silver/`, `data/gold/`, `data/metadata/*.duckdb` e `outputs/operacional/`. Apenas os marts públicos agregados (`outputs/public/`), o relatório (`reports/`) e o snapshot enxuto de deploy (`data/deploy_snapshot/`, ~6,3 MB, sem PII de paciente) acompanham o repositório privado para permitir deploy instantâneo em planos gratuitos de 512 MB.

---

## Deploy gratuito no Render (com login)

O repositório já inclui [`Dockerfile`](Dockerfile), [`render.yaml`](render.yaml) e o workflow [`.github/workflows/refresh-snapshot.yml`](.github/workflows/refresh-snapshot.yml) prontos para o **Render Free Web Service** (HTTPS automático, instalável como PWA no celular):

1. Acesse [dashboard.render.com/blueprints](https://dashboard.render.com/blueprints) e clique em **New Blueprint Instance**.
2. Conecte sua conta GitHub e selecione o repositório privado **`mgabrielramos/datx-aih-fila`** (branch `main`).
3. O Render lerá automaticamente o `render.yaml` (`plan: free`, `runtime: docker`, `DATX_AUTH_ENABLED=true`, `DATX_ALLOW_WEB_REFRESH=false`) e pedirá apenas que você defina a variável secreta **`DATX_AUTH_PASSWORD`** (e, se quiser, altere `DATX_AUTH_USERNAME`, padrão `admin`).
4. Clique em **Apply**. Em poucos minutos a URL `https://<seu-app>.onrender.com` estará no ar protegida pela tela `/login`.

### Como atualizar os dados no Render gratuitamente (sem estourar 512 MB)

No plano gratuito do Render (512 MB de RAM e disco efêmero), o botão *Atualizar dados* pelo navegador fica desabilitado (`DATX_ALLOW_WEB_REFRESH=false`) para evitar falta de memória. Para atualizar os dados do DATASUS gratuitamente:

- **Pelo GitHub Actions (1 clique ou mensal automático)**: abra a aba **Actions** do repositório → **Atualizar Snapshot Gold (DATASUS)** → **Run workflow**. O runner gratuito do GitHub (7 GB RAM) roda `run-all` + `export-snapshot`, valida todos os testes e envia o snapshot atualizado para `main`, disparando o redeploy automático no Render.
- **Ou localmente**: rode `uv run datx-aih-fila run-all && uv run datx-aih-fila export-snapshot`, faça commit de `data/deploy_snapshot/`, `outputs/public/` e `reports/relatorio-metodologico.md`, e dê `git push`.

---

## Regras de interpretação financeira

- **Valor associado a uma AIH rejeitada não é automaticamente perda de caixa.**
- O sistema separa explicitamente: (1) valor associado às AIHs rejeitadas, (2) valor das não reaparecidas aprovadas, (3) valor ainda dentro do prazo federal estimado (Portaria SAES/MS nº 1.110/2021) e (4) impacto financeiro real (dependente do contrato, teto MAC e regras FAEC do hospital).
- A saída pública é sempre agregada e sem dados pessoais de pacientes.
