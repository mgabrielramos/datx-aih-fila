# Modelo de Dados — `datx-aih-fila`

Este documento descreve todas as camadas, tabelas, chaves, regras de privacidade e definições financeiras do pipeline.

## 1. Camada de Metadados e Auditoria (`data/metadata/catalog.duckdb`)

| Tabela | Grão | Propósito |
| :--- | :--- | :--- |
| `meta_ingestao_arquivos` | 1 linha por versão de arquivo coletado | Rastreia URL FTP, UF, competência, nome, bytes, `sha256`, `mtime_ftp`, timestamp UTC e flag `eh_versao_atual`. |
| `meta_conversao_bronze` | 1 linha por conversão `.dbc -> .parquet` | Rastreia `arquivo_dbc_sha256`, `parquet_sha256`, linhas/colunas convertidas e duração. |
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

## 3. Camada Silver (`data/silver/`)

Tabelas tipadas, padronizadas, deduplicadas por competência e **sem dados pessoais desnecessários**:
- **Colunas descartadas por privacidade**: `NASC`, `CEP`, `SEXO`, `RACA_COR`, `ETNIA`, `INSC_PN`, `GESTOR_CPF`, `CPF_AUT`, `AUD_JUST`, `SIS_JUST`, `NUM_FILHOS`, `INSTRU`, `CBOR`, `CNAER`, `VINCPREV`, `CONTRACEP1`, `CONTRACEP2`.
- **Chave composta da conta (`conta_key`)**: `CONCAT(n_aih, '|', cnes, '|', ident, '|', dt_saida_str)`.
- Tabelas:
  - `stg_sih_rj.parquet`: 1 linha por `(conta_key, competencia)`.
  - `stg_sih_rd.parquet`: 1 linha por `(conta_key, competencia)`.
  - `stg_sih_er.parquet` *(opcional)*: erros `CO_ERRO` agregados por `(n_aih, cnes, dt_saida, competencia)`.
  - `dim_hospital_cnes.parquet` *(opcional)*: `cnes`, `nome_hospital`, `municipio_codigo`, `municipio_nome`, `esfera`, `fonte_status`.
  - `dim_procedimento_sigtap.parquet` *(opcional)*: `proc_codigo`, `proc_nome`, `grupo_codigo`, `fonte_status`.

## 4. Camada Gold (`data/gold/` e `outputs/`)

### 4.1 Fato consolidado (`fct_aih_rejeitada_ciclo.parquet`)
1 linha por `conta_key` única no conjunto de competências analisado (evita dupla contagem de `VAL_TOT` quando a mesma conta é rejeitada em mais de um mês).

Campos principais:
- **Identificação administrativa**: `conta_key`, `n_aih`, `cnes`, `nome_hospital`, `munic_mov`, `ident`, `dt_inter`, `dt_saida`, `competencia_alta`.
- **Procedimento e financiamento**: `proc_solic`, `proc_rea`, `proc_nome`, `complex`, `financ`, `faec_tp`, `regct`, `gestao`.
- **Histórico de rejeição**: `primeira_comp_rj`, `ultima_comp_rj`, `qtd_rejeicoes`, `ultimo_st_bloq`, `ultimo_st_mot_blo`, `codigos_erro_er`, `qtd_erros_er`, `val_tot_associado`.
- **Cruzamento posterior com `RD` (regras estritas — ADR 0002)**:
  - `reapareceu_aprovada` (bool — **apenas `match_exato`** em `comp_rd > primeira_comp_rj`).
  - `tipo_match`: `match_exato` | `nao_encontrada` | `conflito_cnes`.
  - `comp_primeira_aprovacao`, `meses_ate_aprovacao`, `val_tot_aprovado`.
  - `flag_match_revisado` (bool — **separado da métrica principal**; indica correspondência por `(n_aih, cnes)` com `dt_saida`/`ident` diferente em `comp_rd > primeira_comp_rj` para `ident = '1'`).
  - `comp_match_revisado`, `val_tot_match_revisado`, `dt_saida_match_revisado`.
  - `flag_conflito_cnes` (bool — mesmo `n_aih` em `RD` com outro `cnes`).
- **Prazo federal estimado (Portaria SAES/MS nº 1.110/2021)**:
  - `competencia_referencia` (ex.: `2026-12`).
  - `competencia_limite` (`competencia_alta + 5 meses`).
  - `competencias_restantes` (`competencia_limite - competencia_referencia`).
  - `dentro_prazo_estimado` (bool: `competencias_restantes >= 0`).
  - `faixa_prazo`: `vencido` | `critico_0_comp` | `urgente_1_comp` | `atencao_2_3_comp` | `folga_4_5_comp`.

### 4.2 Marts e separação entre saída pública e operacional

| Artefato | Diretório | Escopo / Privacidade |
| :--- | :--- | :--- |
| `mart_resumo_competencia` | `outputs/public/` | Agregado público por competência (`RJ`) com janela de observação futura e separação das 4 métricas financeiras. |
| `mart_agregado_hospital` | `outputs/public/` | Agregado público por hospital (`CNES`), município, financiamento e faixa de prazo. |
| `mart_agregado_procedimento` | `outputs/public/` | Agregado público por procedimento (`PROC_REA`) e complexidade. |
| `mart_qualidade_cruzamento` | `outputs/public/` | Indicadores de duplicidade, `IDENT=5`, `conflito_cnes` e contagem isolada de `match_aih_cnes_revisado`. |
| `mart_auditoria_match_revisado` | `outputs/operacional/` | Amostra/registro auditável dos casos de `match_aih_cnes_revisado` para validação de falso positivo. |
| `mart_fila_operacional` | `outputs/operacional/` | Fila priorizada (contas não reaparecidas em `match_exato`), sem PII de paciente, ordenada por urgência de prazo → valor associado → hospital → procedimento. |

## 5. Regra obrigatória de interpretação financeira

Em todas as tabelas, API, interface e relatório, os valores são separados em quatro conceitos distintos:
1. **Valor associado às AIHs rejeitadas**: soma de `VAL_TOT` das contas únicas rejeitadas no período.
2. **Valor das AIHs que não reapareceram aprovadas**: subconjunto sem `match_exato` em `RD` posterior até a última competência disponível (explicitando `match_aih_cnes_revisado` à parte).
3. **Valor ainda dentro do prazo federal estimado**: subconjunto das não reaparecidas com `competencias_restantes >= 0` frente à `competencia_referencia` (Portaria SAES/MS nº 1.110/2021).
4. **Impacto financeiro real (não calculável apenas com dados públicos)**: depende do contrato de gestão, teto financeiro MAC, regras do FAEC e modelo de pagamento de cada hospital.
