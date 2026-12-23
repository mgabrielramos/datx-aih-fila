# Modelo de Dados — `datx-aih-fila`

Este documento descreve todas as camadas, tabelas, chaves, regras de privacidade e definições financeiras do pipeline.

## 1. Camada de Metadados e Auditoria (`data/metadata/catalog.duckdb`)

| Tabela | Grão | Propósito |
| :--- | :--- | :--- |
| `meta_ingestao_arquivos` | 1 linha por versão de arquivo coletado | Rastreia URL FTP, UF, competência, nome, bytes, `sha256`, `mtime_ftp`, timestamp UTC e flag `eh_versao_atual`. |
| `meta_conversao_bronze` | 1 linha por conversão `.dbc -> .parquet` | Rastreia `arquivo_dbc_sha256`, `conversor_versao`, `parquet_sha256`, linhas/colunas convertidas e duração. |
| `meta_transformacao_silver` | 1 linha por versão de partição/dimensão Silver | Rastreia `input_fingerprint_sha256`, `silver_regra_versao`, `parquet_sha256`, linhas/colunas, `duplicatas_chave` e status. |
| `meta_transformacao_gold` | 1 linha por versão de fato/mart Gold | Rastreia `competencia_referencia`, `input_fingerprint_sha256`, `gold_regra_versao`, `parquet_sha256`, `caminho_csv`, linhas/colunas e status. |
| `meta_fontes_auxiliares` | 1 linha por fonte opcional (`SIH_ER`, `SIH_TAB_AUX`, `SIGTAP_UNIFICADA`, `CNES_ESTABELECIMENTOS`) | Registra sucesso ou fallback resiliente sem quebrar o núcleo `RJ + RD`. |
| `meta_execucoes_pipeline` | 1 linha por execução (`run_id`) | Registra etapa, competências, `competencia_referencia`, status, progresso (`0–100%`), arquivos processados e erros. |

## 2. Camada Bronze (`data/bronze/`) — Camada Bruta Interna (NÃO pública)

> **Aviso de governança e privacidade**: A camada Bronze é um **espelho bruto interno** dos arquivos `.dbc` originais do DATASUS, preservando integralmente colunas e tipos originais (inclusive campos demográficos/pessoais presentes nos microdados de origem). **Bronze nunca é saída pública nem consumida pela interface/API**; o descarte de campos pessoais (PII) ocorre de forma obrigatória na camada **Silver (Etapa 4)**.

- **Armazenamento versionado sem sobrescrita silenciosa**:
  `data/bronze/{TIPO}/uf={UF}/competencia={YYYYMM}/data__{dbc_sha256[:12]}__{conversor_versao}.parquet`
  - Idempotente por `(arquivo_dbc_sha256, conversor_versao)`.
  - Se o `.dbc` mudar de hash (reprocessamento oficial) ou a versão do conversor mudar, um novo Parquet é gerado e o anterior permanece preservado em disco e marcado como histórico (`eh_versao_atual = FALSE`) em `meta_conversao_bronze`.
- **Estruturas monitoradas (com detecção explícita de *schema drift*)**:
  - `bronze/RJ`: 91 colunas originais esperadas (inclui `ST_SITUAC`, `ST_BLOQ`, `ST_MOT_BLO`, `VAL_TOT`).
  - `bronze/RD`: 114 colunas originais esperadas (AIH reduzida/aprovada).
  - `bronze/ER` *(enriquecedora)*: 13 colunas originais esperadas (inclui `AIH` e `CO_ERRO`).

## 3. Camada Silver (`data/silver/`) — Padronizada, Sem PII e Versionada

- **Versionamento não destrutivo e idempotência**: registrada em `meta_transformacao_silver` por `(entidade, uf, competencia, input_fingerprint_sha256, silver_regra_versao)` com arquivos `data__{input_fp[:12]}__{silver_regra_versao}.parquet`. Mudanças na Bronze, nas dimensões auxiliares ou na regra Silver geram nova versão preservando a anterior como histórica (`eh_versao_atual = FALSE`).
- **Remoção obrigatória e testada de PII**: ver lista completa campo a campo em [Política de Remoção de PII — Camada Silver](pii-governanca-silver.md). Qualquer coluna proibida interrompe a gravação via `assert_no_prohibited_pii()`.
- **Chave composta da conta (`conta_key`)**: `CONCAT(n_aih, '|', cnes, '|', ident, '|', dt_saida_str)`. Qualquer duplicata em `stg_sih_rj` ou `stg_sih_rd` gera erro explícito (`erro_duplicidade_chave`) com contagem, sem remoção silenciosa.
- **Entidades materializadas**:
  - `stg_sih_rj`: 1 linha por `(conta_key, competencia)`, enriquecida via `LEFT JOIN` com `ER` (preservando 100% do denominador `RJ`), `dim_cnes` (`LPAD(CO_CNES, 7, '0')`), `dim_sigtap`, `dim_municipios` e `dim_bloqueio`, com valores monetários em `DECIMAL(14,2)` e datas em `DATE`.
  - `stg_sih_rd`: 1 linha por `(conta_key, competencia)`, enriquecida com `dim_cnes`, `dim_sigtap` e `dim_municipios`.
  - `stg_sih_er`: erros `CO_ERRO` padronizados com descrição (`dim_moterro`) e flag `presente_no_rj` (registra casos órfãos sem forçar match).
  - Dimensões em `data/silver/dims/`: `dim_cnes`, `dim_sigtap`, `dim_moterro`, `dim_municipios`, `dim_bloqueio`.

## 4. Camada Gold (`data/gold/` e `outputs/`) — Ciclo `RJ -> RD`, Prazos, Fila e Agregações

- **Versionamento não destrutivo e idempotência**: registrada em `meta_transformacao_gold` por `(entidade, uf, competencia_referencia, input_fingerprint_sha256, gold_regra_versao)` com arquivos `data/gold/{entidade}/uf={UF}/ref={COMP_REF}/data__{input_fp[:12]}__{gold_regra_versao}.parquet`, mais espelhos abertos `.parquet` e `.csv` em `outputs/public/` (agregados) e `outputs/operacional/` (fila e auditoria).

### 4.1 Fato ciclo de vida (`fct_aih_rejeitada_ciclo`)
- **Grão**: 1 linha por evento de rejeição na Silver RJ — chave única `evento_rj_key = conta_key || '|' || competencia_rj` (`(n_aih, cnes, ident, dt_saida, competencia_rj)`).
- **Denominador imutável**: `COUNT(*)` e `SUM(val_tot)` fecham 100% com a Silver `stg_sih_rj` em cada competência e no total. Para evitar dupla contagem em operações por conta única, o fato traz também `qtd_comp_rj_conta`, `eh_ultima_comp_rj_conta` e `conta_teve_match_exato_na_janela`, além do alerta `flag_aprovada_em_rd_anterior` (casos como erro `040006` já aprovados antes da rejeição, **nunca** contados como recuperação posterior).
- **Cruzamento posterior com `RD` (`comp_rd > competencia_rj`) e precedência mutuamente exclusiva**:
  1. `match_exato` (`reapareceu_aprovada = TRUE`): mesma `conta_key` `(n_aih, cnes, ident, dt_saida)` em `RD` posterior; quando houver múltiplos `RD` posteriores, seleciona-se o primeiro cronologicamente (`MIN(competencia)`) e registra-se `qtd_matches_rd_exato`.
  2. `revisado_sem_exato` (`reapareceu_aprovada = FALSE` — **isolado da métrica principal**): mesmo `(n_aih, cnes)`, `ident = '1'` em RJ e RD, `dt_saida` diferente, `RD` posterior.
  3. `conflito_sem_exato_e_sem_revisado` (`reapareceu_aprovada = FALSE`): mesmo `n_aih` em `RD` posterior com `cnes` diferente.
  4. `sem_match` (`reapareceu_aprovada = FALSE`): não reapareceu aprovada na janela observada (não caracteriza perda definitiva).
  - **Fechamento validado em runtime**: `total_rj == match_exato + revisado_sem_exato + conflito_sem_exato_e_sem_revisado + sem_match` (tanto em contagem quanto em `SUM(val_tot)`).
- **Prazo federal estimado (Portaria SAES/MS nº 1.110/2021)** e **censura à direita**:
  - `competencia_limite = competencia_alta + 5 meses` (janela inclusiva de 6 competências a partir do mês de `dt_saida`), comparado à `competencia_referencia` configurável (padrão `2026-12`).
  - Faixas: `critico_0_comp` (`0`), `urgente_1_comp` (`1`), `atencao_2_3_comp` (`2..3`), `folga_4_5_comp` (`>= 4`) e `vencido` (`< 0`).
  - Censura à direita: `ultima_comp_rd_observada`, `competencias_futuras_observadas`, `nivel_censura_direita` e `aviso_censura_direita` explícitos em cada registro e coorte.

### 4.2 Regra da Fila Priorizada Operacional (`mart_fila_operacional`)
- **Elegibilidade**: 1 linha por `conta_key` única (`eh_ultima_comp_rj_conta = TRUE`), **sem `match_exato`** em nenhuma competência da janela (`status_match <> 'match_exato' AND conta_teve_match_exato_na_janela = FALSE`), com **`competencias_restantes >= -1`**:
  - Dentro do prazo federal estimado (`>= 0`: `critico_0_comp`, `urgente_1_comp`, `atencao_2_3_comp`, `folga_4_5_comp`) **OU**
  - Vencido recente (`= -1`, rotulado `vencido_recente_1_comp`): venceu há 1 competência e pode estar em processamento ainda não publicado no FTP ou elegível a conferência de protocolo/recurso local. Contas vencidas há 2+ competências (`<= -2`) ficam fora da fila operacional ativa (preservadas no fato e agregados).
- **Ordenação determinística**: `prioridade_ordem` (`critico_0_comp` → `urgente_1_comp` → `atencao_2_3_comp` → `folga_4_5_comp` → `vencido_recente_1_comp`) → `flag_aprovada_em_rd_anterior ASC` → `competencias_restantes ASC` → `val_tot DESC` → `cnes ASC` → `proc_rea ASC` → `n_aih ASC`.

### 4.3 Marts e separação entre saída pública e operacional

| Artefato | Diretório | Escopo / Privacidade |
| :--- | :--- | :--- |
| `mart_resumo_competencia` | `outputs/public/` | Agregado público por competência `RJ` com janela futura observada, censura à direita e valores separados. |
| `mart_agregado_hospital` | `outputs/public/` | Agregado público por hospital (`CNES`), município, esfera e fila única no prazo. |
| `mart_agregado_municipio` | `outputs/public/` | Agregado público por município de movimento (`MUNIC_MOV`). |
| `mart_agregado_procedimento` | `outputs/public/` | Agregado público por procedimento (`PROC_REA`), grupo SIGTAP e complexidade. |
| `mart_agregado_erro` | `outputs/public/` | Agregado público por código de erro principal (`ER`/`MOTERRO`). |
| `mart_agregado_faixa_prazo` | `outputs/public/` | Agregado público por faixa de prazo federal estimado (`competencia_referencia`). |
| `mart_qualidade_cruzamento` | `outputs/public/` | Reconciliação Silver × Gold, fechamento das 4 categorias de match, `IDENT=5`, multi-rejeição e `RD` anterior. |
| `mart_auditoria_match_revisado` | `outputs/operacional/` | Registro auditável anonimizado (`aih_cnes_hash_auditoria`, diferenças de `dt_saida` e `val_tot`) de `match_aih_cnes_revisado`. |
| `mart_fila_operacional` | `outputs/operacional/` | Fila priorizada acionável por conta única sem PII de paciente (`.parquet` e `.csv`). |

## 5. Regra obrigatória de interpretação financeira

Em todas as tabelas, API, interface e relatório, os valores são separados em conceitos distintos e nunca misturados:
1. **Valor associado rejeitado**: `SUM(val_tot)` do universo `RJ` (fechando com a Silver RJ; reportado também em visão de contas únicas deduplicadas).
2. **Valor associado sem `match_exato`**: subconjunto não recuperado pela métrica principal na janela observada.
3. **Valor associado sem `match_exato` dentro do prazo federal estimado**: subconjunto com `competencias_restantes >= 0` frente à `competencia_referencia`.
4. **Valor associado sem `match_exato` vencido no prazo estimado**: subconjunto com `competencias_restantes < 0`.
5. **Valor do `match_aih_cnes_revisado` e do `conflito_cnes`**: isolados separadamente para auditoria.
6. **Impacto financeiro real (não calculável apenas com dados públicos)**: depende do contrato de gestão, teto financeiro MAC, regras do FAEC e modelo de contratualização de cada hospital — **nenhum valor acima equivale automaticamente a perda de caixa**.
