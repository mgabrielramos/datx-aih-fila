# Relatório Metodológico e de Evidências — `datx-aih-fila` (SP)

Relatório gerado automaticamente pelo motor analítico do projeto `datx-aih-fila` exclusivamente a partir das tabelas Gold versionadas e de `data/gold/gold_quality_summary.json`. **Nenhum número deste documento foi digitado manualmente**, e **nenhum dado pessoal (PII) ou número individual de AIH (`n_aih`) é exposto**.

## Identificação e Rastreabilidade da Execução

| Parâmetro | Valor | Fonte |
| :--- | :--- | :--- |
| UF analisada | `SP` | `data/gold/gold_quality_summary.json` |
| Competências `RJ` (denominador) | `2026-05` a `2026-10` (6 competências) | `outputs/public/mart_resumo_competencia.csv` |
| Competências `RD` observadas | `2026-05` a `2026-10` (último `RD`: `2026-10`) | `data/gold/gold_quality_summary.json` |
| Competência de referência (prazo federal) | **`2026-12`** *(configurável)* | `outputs/public/mart_qualidade_cruzamento.csv` |
| Versão das regras Gold / Fingerprint de entrada | `gold-v1` / `2de7a145668c` | `meta_transformacao_gold` (`catalog.duckdb`) |
| Validações automáticas Gold | **12/12 aprovadas (`true`)** | `data/gold/gold_quality_summary.json` |
| Comando de reprodução | `uv run datx-aih-fila match --uf SP --competencia-referencia 2026-12 && uv run datx-aih-fila report --uf SP --competencia-referencia 2026-12` | `src/datx_aih_fila/cli.py` |

---

## 1. Resumo Executivo e Separação Estrita de Valores

> **Aviso obrigatório de interpretação financeira**: Valores refletem produção associada na tabela SIH/SUS e NÃO representam automaticamente perda de caixa; o impacto financeiro real depende de contrato, teto MAC, regras do FAEC e modelo de contratualização de cada hospital.

> **Aviso sobre AIHs sem match**: AIHs sem match não reapareceram aprovadas na janela observada de RD; não caracterizam perda definitiva (sujeitas à censura à direita e a aprovações em competências futuras).

### 1.1 Quadro financeiro — Visão de eventos `RJ` (denominador imutável da Silver)

*Fonte: `outputs/public/mart_qualidade_cruzamento.parquet` e `data/gold/gold_quality_summary.json` (`valores_separados_eventos_rj`).*

| Conceito financeiro (eventos `RJ`) | Quantidade (`RJ`) | % do universo | Valor associado (`SUM val_tot`) | Observação metodológica |
| :--- | :---: | :---: | :---: | :--- |
| **Valor associado rejeitado (total Silver = Gold)** | **88.381** | 100,00% | **R$ 289.919.679,10** | Denominador imutável; fecha 100% com `stg_sih_rj`. |
| Valor com **`match_exato`** posterior (`comp_rd > comp_rj`) | 25.325 | 28,65% | R$ 89.587.781,36 | Métrica principal (`reapareceu_aprovada = TRUE`). |
| **Valor sem `match_exato`** *(não recuperado na métrica principal)* | **63.056** | 71,35% | **R$ 200.331.897,74** | Soma de `sem_match` + `revisado` + `conflito_cnes`. |
| ├─ Sem `match_exato` **dentro do prazo federal estimado** (`ref = 2026-12`) | 38.324 | 43,36% | **R$ 119.626.901,17** | `competencias_restantes >= 0` (Portaria 1.110/2021). |
| └─ Sem `match_exato` **vencido no prazo federal estimado** (`ref = 2026-12`) | 24.732 | 27,98% | **R$ 80.704.996,57** | `competencias_restantes < 0` frente a `2026-12`. |
| Valor do **`match_aih_cnes_revisado`** *(isolado)* | 6 | 0,01% | R$ 7.860,03 | Fora da métrica principal até validação amostral. |
| Valor do **`conflito_cnes`** *(isolado)* | 11 | 0,01% | R$ 47.745,28 | Mesmo `n_aih` em outro `cnes`; nunca conta como recuperação. |
| Valor estritamente **`sem_match`** | 63.039 | 71,33% | R$ 200.276.292,43 | Sem aprovação observada até `2026-10`; não é perda definitiva. |
| **Impacto financeiro real (caixa)** | — | — | **Não determinável apenas com dados públicos** | Depende de contrato, teto MAC, regras do FAEC e contratualização. |

### 1.2 Quadro financeiro — Visão de contas únicas deduplicadas (`conta_key`)

Como **21.191** linhas `RJ` pertencem a contas rejeitadas em mais de uma competência dentro da janela `2026-05`–`2026-10`, a tabela abaixo apresenta a visão deduplicada por `conta_key` única (competência `RJ` mais recente da conta), evitando dupla contagem de `val_tot` na operação hospitalar.

*Fonte: `data/gold/gold_quality_summary.json` (`visao_contas_unicas_deduplicadas`, derivada de `fct_aih_rejeitada_ciclo` com `eh_ultima_comp_rj_conta = TRUE`).*

| Conceito (contas únicas `conta_key`) | Contas únicas | Valor associado (`SUM val_tot`) |
| :--- | :---: | :---: |
| Total de contas únicas rejeitadas na janela | **76.006** | **R$ 245.684.409,49** |
| Contas únicas com `match_exato` posterior na janela | 23.778 | R$ 81.101.069,52 |
| Contas únicas sem `match_exato` na janela | 52.228 | R$ 164.583.339,97 |
| ├─ Sem `match_exato` dentro do prazo federal estimado (`>= 0`) | **32.815** | **R$ 105.835.143,71** |
| └─ Sem `match_exato` vencidas no prazo federal estimado (`< 0`) | 19.413 | R$ 58.748.196,26 |

---

## 2. Metodologia: Chave `conta_key`, Reconciliação e Precedência sem Dupla Contagem

### 2.1 Por que `N_AIH` isolado não é chave primária

A inspeção empírica dos microdados oficiais do SIH/SUS (`RJ` e `RD`) confirmou dois comportamentos que invalidam o cruzamento apenas por `N_AIH`:

1. **AIHs de longa permanência (`IDENT = '5'`)**: somam **752** linhas no universo `RJ` analisado e reutilizam o mesmo `N_AIH` em múltiplos fechamentos mensais com `DT_SAIDA` distintas (enquanto `SEQ_AIH5` vem preenchido como `'000'`).
2. **Colisões entre estabelecimentos (`CNES` distintos)**: um mesmo `N_AIH` pode ocorrer em `CNES` diferentes; cruzar apenas por `N_AIH` produziria falsos positivos de recuperação entre hospitais distintos.

Por isso, o pipeline adota a **chave composta da conta hospitalar**:

- **`conta_key = CONCAT(n_aih, '|', cnes, '|', ident, '|', dt_saida_str)`** — validada com **0 duplicatas** por competência em `stg_sih_rj` e `stg_sih_rd` (Etapa 4).
- **`evento_rj_key = CONCAT(conta_key, '|', competencia_rj)`** — chave única do fato `fct_aih_rejeitada_ciclo`, preservando 100% do denominador da Silver RJ.

### 2.2 Regras de cruzamento `RJ → RD` e precedência mutuamente exclusiva

Precedência mutuamente exclusiva para evitar dupla contagem: 1) match_exato > 2) revisado_sem_exato > 3) conflito_sem_exato_e_sem_revisado > 4) sem_match. Apenas match_exato entra em reapareceu_aprovada = TRUE.

1. **`match_exato`** (`reapareceu_aprovada = TRUE`): mesma `conta_key` em `stg_sih_rd` de competência **estritamente posterior** (`comp_rd > competencia_rj`). Havendo mais de um `RD` posterior, utiliza-se o primeiro cronologicamente (`MIN(competencia)`) e registra-se `qtd_matches_rd_exato` (na janela atual de SP, observou-se `0` casos com múltiplos `RD` posteriores).
2. **`revisado_sem_exato`** (`reapareceu_aprovada = FALSE`): sem `match_exato`, mas com registro em `RD` posterior de mesmo `(n_aih, cnes)`, `ident = '1'` em RJ e RD e `dt_saida` diferente. Restrito a `ident = '1'` para nunca confundir fechamentos de longa permanência (`ident = '5'`). Fica **isolado** em `mart_auditoria_match_revisado`.
3. **`conflito_sem_exato_e_sem_revisado`** (`reapareceu_aprovada = FALSE`): sem exato nem revisado, mas com o mesmo `n_aih` em `RD` posterior de outro `cnes`. Nunca conta como recuperado.
4. **`sem_match`** (`reapareceu_aprovada = FALSE`): não reapareceu aprovada na janela observada de `RD`.

**Reenvios de contas já aprovadas anteriormente (`040006`)**: foram identificadas **1.181** linhas `RJ` que já possuíam `RD` em competência **anterior** à competência `RJ` (erro `040006` — *AIH aprovada em outro processamento*). Esses casos são sinalizados em `flag_aprovada_em_rd_anterior = TRUE` e **nunca** entram em `match_exato` posterior.

### 2.3 Reconciliação Silver × Gold (fechamento obrigatório)

*Fonte: `outputs/public/mart_qualidade_cruzamento.csv`.*

| Verificação de reconciliação | Valor observado | Status |
| :--- | :---: | :---: |
| Linhas Silver `stg_sih_rj` vs Gold `fct_aih_rejeitada_ciclo` | `88.381` == `88.381` | Fechado (`100%`) |
| `SUM(val_tot)` Silver `stg_sih_rj` vs Gold `fct_aih_rejeitada_ciclo` | `R$ 289.919.679,10` == `R$ 289.919.679,10` | Fechado (`100%`) |
| Duplicatas em `evento_rj_key` no fato Gold | `0` | Zero duplicatas |
| Fechamento `match_exato + revisado + conflito + sem_match` | `25.325 + 6 + 11 + 63.039 = 88.381` | Igual ao total `RJ` |

---

## 3. Coortes por Competência e Censura à Direita

Como o último arquivo `RD` disponível na coleta é **`2026-10`**, cada competência `RJ` teve uma janela distinta de meses futuros para reaparecer aprovada. **Não se deve comparar a taxa de recuperação de competências recentes com a de competências mais antigas como se representasse desempenho hospitalar**: a taxa `0,00%` em `2026-10` decorre de censura total (0 competências `RD` posteriores disponíveis).

*Fonte: `outputs/public/mart_resumo_competencia.csv`.*

| Comp. `RJ` | Janela futura `RD` | Nível de censura | Total `RJ` | `match_exato` | Taxa exata *(na janela)* | Revisado | Conflito | Sem match | Valor rejeitado | Sem `match_exato` no prazo | Sem `match_exato` vencido |
| :---: | :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2026-05` | 5 comp. | `janela_parcial_3_ou_mais_comp` | 13.149 | 4.798 | 36,49% | 1 | 1 | 8.349 | R$ 46.734.421,38 | R$ 0,00 | R$ 29.108.651,68 |
| `2026-06` | 4 comp. | `janela_parcial_3_ou_mais_comp` | 13.651 | 5.328 | 39,03% | 4 | 1 | 8.318 | R$ 48.086.155,08 | R$ 0,00 | R$ 29.148.005,77 |
| `2026-07` | 3 comp. | `janela_parcial_3_ou_mais_comp` | 16.250 | 6.887 | 42,38% | 0 | 2 | 9.361 | R$ 48.372.416,80 | R$ 19.145.885,68 | R$ 10.088.993,79 |
| `2026-08` | 2 comp. | `censura_moderada_2_comp` | 15.374 | 4.364 | 28,39% | 1 | 1 | 11.008 | R$ 48.063.868,30 | R$ 24.719.888,56 | R$ 5.847.416,64 |
| `2026-09` | 1 comp. | `censura_alta_1_comp` | 16.339 | 3.948 | 24,16% | 0 | 6 | 12.385 | R$ 52.082.611,94 | R$ 30.900.710,72 | R$ 4.792.139,30 |
| `2026-10` | 0 comp. | `censura_total_0_comp` | 13.618 | 0 | 0,00% | 0 | 0 | 13.618 | R$ 46.580.205,60 | R$ 44.860.416,21 | R$ 1.719.789,39 |

---

## 4. Prazo Federal Estimado (Portaria SAES/MS nº 1.110/2021 — Ref. `2026-12`)

> **Aviso de prazo**: Prazo federal estimado (Portaria SAES/MS nº 1.110/2021: até 6 competências inclusivas a contar do mês da alta/DT_SAIDA); o gestor local pode adotar calendário mais restritivo.

- **Regra normativa aplicada**: a Portaria SAES/MS nº 1.110, de 11 de novembro de 2021 (Art. 1º, IV e Art. 2º, § 1º), fixa o prazo federal de reapresentação de AIH rejeitada ou bloqueada em **até 6 competências inclusivas a contar do mês da alta (`DT_SAIDA`)**, ou seja: `competencia_limite = mês(dt_saida) + 5 meses`.
- **Competência de referência**: **`2026-12`** (parâmetro configurável em CLI, `.env` e API). `competencias_restantes = diff_meses(competencia_limite, competencia_referencia)`.
- **Faixas**: `critico_0_comp` (`0`), `urgente_1_comp` (`1`), `atencao_2_3_comp` (`2` a `3`), `folga_4_5_comp` (`>= 4`) e `vencido` (`< 0`).
- **Calendário local**: secretarias estaduais (ex.: SES-SP) e municipais podem estabelecer prazos operacionais de fechamento de remessa mais restritivos que o teto federal; por isso, todo prazo exibido é classificado como **prazo federal estimado**.

*Fonte: `outputs/public/mart_agregado_faixa_prazo.csv`.*

| Faixa de prazo | Dentro do prazo federal? | Total `RJ` | `match_exato` | Sem `match_exato` | Valor rejeitado | Valor sem `match_exato` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `critico_0_comp` | Sim | 17.779 | 6.578 | 11.201 | R$ 50.454.993,74 | R$ 31.617.768,26 |
| `urgente_1_comp` | Sim | 13.484 | 3.599 | 9.885 | R$ 43.497.455,64 | R$ 29.875.719,16 |
| `atencao_2_3_comp` | Sim | 20.157 | 2.919 | 17.238 | R$ 69.043.919,03 | R$ 58.133.413,75 |
| `vencido` | Não | 36.961 | 12.229 | 24.732 | R$ 126.923.310,69 | R$ 80.704.996,57 |

---

## 5. Fila Operacional Priorizada (`mart_fila_operacional`)

Contas únicas (deduplicadas por conta_key na competência RJ mais recente) sem match_exato em nenhuma competência da janela, dentro do prazo federal estimado (competencias_restantes >= 0) ou vencido recente (competencias_restantes = -1, para conferência de protocolo pendente de publicação no FTP ou recurso local). Contas vencidas há 2 ou mais competências (competencias_restantes <= -2) permanecem no fato histórico e nos agregados, fora da fila operacional ativa.

**Regras detalhadas de construção e ordenação da fila**:

1. **Grão de conta única**: deduplicada por `conta_key` na competência `RJ` mais recente (`eh_ultima_comp_rj_conta = TRUE`), somando **40.461 contas únicas** (R$ 129.078.143,94 associados) — evita que a equipe de faturamento trabalhe em duplicidade contas rejeitadas em meses consecutivos.
2. **Exclusão de recuperadas**: nenhuma conta com `match_exato` em qualquer competência da janela entra na fila (`status_match <> 'match_exato' AND conta_teve_match_exato_na_janela = FALSE`).
3. **Separação prazo estimado vs vencido recente (`-1` competência)**:
   - **Dentro do prazo federal (`competencias_restantes >= 0`)**: **32.815 contas** (R$ 105.835.143,71), nas prioridades 1 a 4 (`critico_0_comp` → `urgente_1_comp` → `atencao_2_3_comp` → `folga_4_5_comp`).
   - **Vencido recente (`competencias_restantes = -1`, `vencido_recente_1_comp`)**: **7.646 contas** (R$ 23.243.000,23), na prioridade 5 (sempre abaixo de todas as faixas dentro do prazo), mantidas apenas para conferência de remessa pendente de publicação no FTP ou eventual recurso/justificativa local.
   - **Vencido antigo (`competencias_restantes <= -2`)**: **11.767 contas** (R$ 35.505.196,03) ficam fora da fila operacional ativa e permanecem registradas no fato histórico e nos agregados.
4. **Flag `040006` ao final da faixa**: contas com `flag_aprovada_em_rd_anterior = TRUE` (**360 contas**, R$ 308.967,16) são ordenadas **ao final da sua faixa de prazo** (`flag_aprovada_em_rd_anterior ASC`) para sinalizar possível duplicidade de reenvio de AIH já paga em competência anterior.

*Fonte: agregação DuckDB sobre `outputs/operacional/mart_fila_operacional.parquet` (sem exposição de `n_aih`).*

| Ordem | Subfaixa na fila | Dentro do prazo? | Contas únicas | Com alerta `040006` (`RD` anterior) | Valor associado na fila |
| :---: | :--- | :---: | :---: | :---: | :---: |
| 1 | `critico_0_comp` | Sim | 8.373 | 13 | R$ 25.354.433,07 |
| 2 | `urgente_1_comp` | Sim | 8.113 | 26 | R$ 24.919.609,75 |
| 3 | `atencao_2_3_comp` | Sim | 16.329 | 277 | R$ 55.561.100,89 |
| 5 | `vencido_recente_1_comp` | Não (vencido recente -1 comp.) | 7.646 | 44 | R$ 23.243.000,23 |

---

## 6. Principais Concentrações (Hospitais, Municípios, Procedimentos e Erros)

### 6.1 Top 15 hospitais por valor associado sem `match_exato` no prazo (universo: 342 hospitais com rejeição)

*Fonte: `outputs/public/mart_agregado_hospital.csv`.*

| CNES | Hospital | Município | `RJ` total | Taxa exata *(na janela)* | Valor rejeitado | Sem `match_exato` no prazo (eventos) | Contas únicas fila no prazo | Valor fila única no prazo |
| :---: | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `9491112` | HOSPITAL REGIONAL DE SOROCABA | SOROCABA | 1.562 | 1,86% | R$ 13.267.106,67 | R$ 8.725.054,81 | 1.025 | R$ 8.680.038,09 |
| `4943309` | HOSPITAL REGIONAL ROTA DOS BANDEIRANTES HRRB | BARUERI | 2.543 | 24,81% | R$ 13.111.121,08 | R$ 6.655.551,25 | 1.243 | R$ 6.400.335,26 |
| `9556095` | HOSPITAL REGIONAL DE REGISTRO REGISTRO | REGISTRO | 866 | 0,12% | R$ 8.322.370,88 | R$ 5.260.375,91 | 488 | R$ 4.586.921,55 |
| `7573162` | HOSPITAL REGIONAL DE JUNDIAI | JUNDIAI | 1.125 | 6,04% | R$ 8.176.064,47 | R$ 5.253.394,57 | 635 | R$ 5.095.378,13 |
| `0102105` | HOSPITAL MUNICIPAL BRASILANDIA | SAO PAULO | 6.910 | 6,35% | R$ 7.325.379,05 | R$ 4.004.586,31 | 2.153 | R$ 2.322.793,06 |
| `2076896` | HOSPITAL SAO LUIZ GONZAGA | SAO PAULO | 1.800 | 19,67% | R$ 6.186.037,51 | R$ 3.845.186,00 | 906 | R$ 3.843.606,36 |
| `5718368` | HOSP MUN M BOI MIRIM | SAO PAULO | 1.758 | 0,17% | R$ 4.942.634,91 | R$ 3.243.233,89 | 1.097 | R$ 3.155.237,77 |
| `2091585` | HOSPITAL ESTADUAL DE SAPOPEMBA SAO PAULO | SAO PAULO | 1.479 | 16,77% | R$ 4.288.086,26 | R$ 2.990.317,33 | 634 | R$ 1.962.458,41 |
| `2077639` | HOSP MUN PROF DR WALDOMIRO DE PAULA | SAO PAULO | 1.558 | 8,86% | R$ 13.150.259,78 | R$ 2.684.577,34 | 150 | R$ 1.203.042,85 |
| `0092894` | HOSPITAL REGIONAL DO LITORAL NORTE | CARAGUATATUBA | 625 | 32,32% | R$ 4.327.072,50 | R$ 2.518.805,94 | 295 | R$ 2.504.768,65 |
| `5420938` | HOSP MUN CARMEN PRUDENTE | SAO PAULO | 1.747 | 6,24% | R$ 4.045.544,25 | R$ 2.422.464,67 | 955 | R$ 2.329.723,40 |
| `9425802` | HOSPITAL REGIONAL DE PIRACICABA | PIRACICABA | 320 | 0,31% | R$ 3.544.184,77 | R$ 2.346.103,26 | 211 | R$ 2.346.103,26 |
| `2077523` | UNIDADE DE GESTAO ASSISTENCIAL II HOSPITAL IPIRANGA SP | SAO PAULO | 3.606 | 61,48% | R$ 6.311.038,17 | R$ 2.022.516,76 | 940 | R$ 1.384.684,51 |
| `2786680` | HOSP MUN FERNANDO MAURO PIRES DA ROCHA | SAO PAULO | 2.973 | 11,23% | R$ 5.323.918,59 | R$ 2.000.388,76 | 529 | R$ 1.964.786,84 |
| `6236596` | HOSPITAL ESTADUAL JOAO PAULO II SAO JOSE DO RIO PRETO | SAO JOSE DO RIO PRETO | 273 | 5,13% | R$ 2.844.849,94 | R$ 1.917.676,95 | 176 | R$ 1.917.676,95 |

### 6.2 Top 10 municípios por valor sem `match_exato` no prazo (universo: 152 municípios)

*Fonte: `outputs/public/mart_agregado_municipio.csv`.*

| Cód. IBGE (6) | Município | Hospitais | `RJ` total | `match_exato` | Valor rejeitado | Sem `match_exato` no prazo | Sem `match_exato` vencido |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `355030` | SAO PAULO | 95 | 48.251 | 12.174 | R$ 125.478.667,76 | R$ 47.663.426,72 | R$ 42.323.727,58 |
| `355220` | SOROCABA | 8 | 1.958 | 216 | R$ 14.251.139,50 | R$ 9.090.239,92 | R$ 4.528.084,10 |
| `350570` | BARUERI | 4 | 2.947 | 692 | R$ 14.825.141,67 | R$ 7.517.811,97 | R$ 4.057.413,38 |
| `352590` | JUNDIAI | 3 | 1.725 | 68 | R$ 10.903.862,46 | R$ 6.789.164,37 | R$ 4.066.492,22 |
| `354260` | REGISTRO | 2 | 986 | 10 | R$ 8.336.703,71 | R$ 5.263.289,01 | R$ 3.065.531,94 |
| `350950` | CAMPINAS | 11 | 3.062 | 1.486 | R$ 16.672.884,33 | R$ 4.528.560,49 | R$ 4.012.411,05 |
| `354980` | SAO JOSE DO RIO PRETO | 3 | 1.498 | 986 | R$ 9.887.946,43 | R$ 3.243.046,70 | R$ 1.112.214,18 |
| `351050` | CARAGUATATUBA | 2 | 638 | 204 | R$ 4.331.655,78 | R$ 2.518.805,94 | R$ 1.141.212,76 |
| `353870` | PIRACICABA | 4 | 410 | 50 | R$ 3.707.825,53 | R$ 2.368.427,34 | R$ 1.204.420,22 |
| `354990` | SAO JOSE DOS CAMPOS | 5 | 2.035 | 337 | R$ 5.509.650,87 | R$ 2.164.211,88 | R$ 1.099.378,76 |

### 6.3 Top 10 procedimentos por valor sem `match_exato` no prazo (universo: 1.207 procedimentos)

*Fonte: `outputs/public/mart_agregado_procedimento.csv`.*

| `PROC_REA` | Procedimento (SIGTAP) | Grupo | `RJ` total | Taxa exata *(na janela)* | Valor rejeitado | Sem `match_exato` no prazo |
| :---: | :--- | :--- | :---: | :---: | :---: | :---: |
| `0303010037` | TRATAMENTO DE OUTRAS DOENÇAS BACTERIANAS | Procedimentos clínicos | 3.755 | 31,85% | R$ 25.904.826,69 | R$ 9.836.981,28 |
| `0408040092` | ARTROPLASTIA TOTAL PRIMARIA DO QUADRIL NÃO CIMENTADA / HÍBRIDA | Procedimentos cirúrgicos | 871 | 12,17% | R$ 9.540.303,17 | R$ 5.904.004,66 |
| `0303140151` | TRATAMENTO DE PNEUMONIAS OU INFLUENZA (GRIPE) | Procedimentos clínicos | 3.872 | 27,66% | R$ 12.529.833,44 | R$ 4.943.112,87 |
| `0408050063` | ARTROPLASTIA TOTAL PRIMÁRIA DO JOELHO | Procedimentos cirúrgicos | 696 | 3,45% | R$ 7.367.013,90 | R$ 4.821.280,49 |
| `0415010012` | TRATAMENTO C/ CIRURGIAS MULTIPLAS | Procedimentos cirúrgicos | 2.441 | 50,06% | R$ 16.681.018,42 | R$ 4.802.621,41 |
| `0406030030` | ANGIOPLASTIA CORONARIANA COM IMPLANTE DE STENT | Procedimentos cirúrgicos | 1.399 | 7,22% | R$ 7.350.892,84 | R$ 4.199.956,67 |
| `0406010935` | REVASCULARIZAÇÃO MIOCÁRDICA C/ USO DE EXTRACÓRPOREA (C/ 2 OU MAIS ENXERTOS) | Procedimentos cirúrgicos | 356 | 17,42% | R$ 8.164.711,87 | R$ 4.037.474,04 |
| `0303160063` | TRATAMENTO DE TRANSTORNOS RESPIRATORIOS E CARDIOVASCULARES ESPECIFICOS DO PERIODO NEONATAL | Procedimentos clínicos | 1.015 | 33,10% | R$ 11.925.923,11 | R$ 3.925.291,85 |
| `0406030022` | ANGIOPLASTIA CORONARIANA C/ IMPLANTE DE DOIS STENTS | Procedimentos cirúrgicos | 695 | 12,95% | R$ 6.158.116,72 | R$ 3.568.465,69 |
| `0303040149` | TRATAMENTO DE ACIDENTE VASCULAR CEREBRAL - AVC (ISQUEMICO OU HEMORRAGICO AGUDO) | Procedimentos clínicos | 2.563 | 28,72% | R$ 8.487.049,47 | R$ 3.478.287,16 |

### 6.4 Top 10 códigos de erro principal (`ER`/`MOTERRO`) por volume (universo: 155 códigos distintos)

*Fonte: `outputs/public/mart_agregado_erro.csv`.*

| `CO_ERRO` | Descrição (`MOTERRO`) | `RJ` total | `match_exato` | Taxa exata *(na janela)* | Valor rejeitado | Sem `match_exato` no prazo |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: |
| `060082` | QUANTIDADE DE DIÁRIAS SUPERIOR A CAPACIDADE INSTALADA | 17.057 | 7 | 0,04% | R$ 52.183.428,94 | R$ 24.560.862,28 |
| `060065` | PROFISSIONAL AUTÔNOMO NÃO CADASTRADO NO HOSPITAL COM CBO INFORMADO | 11.663 | 3.050 | 26,15% | R$ 17.172.486,45 | R$ 6.968.563,26 |
| `060109` | PROFISSIONAL NÃO VINCULADO AO CNES COM O CBO INFORMADO | 9.829 | 5.021 | 51,08% | R$ 21.165.481,74 | R$ 7.246.078,32 |
| `060120` | PROCEDIMENTO REALIZADO EXIGE HABILITAÇÃO | 8.310 | 632 | 7,61% | R$ 36.144.083,93 | R$ 21.413.082,65 |
| `060072` | HOSPITAL NÃO POSSUI O SERVICO/CLASSIFICACAO EXIGIDOS | 4.503 | 1.115 | 24,76% | R$ 9.116.365,29 | R$ 4.551.594,67 |
| `060110` | PROFISSIONAL VINCULADO NÃO CADASTRADO | 4.375 | 1.837 | 41,99% | R$ 9.245.115,77 | R$ 2.838.381,97 |
| `020069` | AIH BLOQUEADA PARA AUDITORIA NO PRONTUÁRIO | 3.918 | 2.385 | 60,87% | R$ 17.120.119,20 | R$ 4.872.388,05 |
| `060225` | SEM DESCRICAO NO MOTERRO | 2.306 | 1.831 | 79,40% | R$ 3.042.400,86 | R$ 439.942,51 |
| `060221` | PROCEDIMENTO EXIGE AIH DO PNRF (PROGRAMA NACIONAL DE REDUÇÃO DE FILAS) | 2.264 | 33 | 1,46% | R$ 20.132.674,24 | R$ 13.137.757,17 |
| `060028` | HOSPITAL NÃO POSSUI LEITOS DE UTI II ADULTO | 2.027 | 523 | 25,80% | R$ 14.311.580,42 | R$ 7.610.564,44 |

---

## 7. Auditoria Isolada: `match_aih_cnes_revisado` e `conflito_cnes`

### 7.1 `match_aih_cnes_revisado` (fora da métrica principal)

Foram identificados **6 casos** (R$ 7.860,03 associados) em que o mesmo `(n_aih, cnes)` com `ident = '1'` reapareceu em `RD` posterior com `dt_saida` diferente. A tabela abaixo expõe a amostra completa anonimizada (via hash curto `aih_cnes_hash_auditoria`, sem `n_aih`) para validação futura com faturistas antes de qualquer decisão sobre promoção à métrica principal.

*Fonte: `outputs/operacional/mart_auditoria_match_revisado.csv`.*

| Hash auditoria | `RJ` → `RD` | CNES | Erro `ER` | `dt_saida` (`RJ` → `RD`) | Δ dias | `val_tot` (`RJ` → `RD`) | Δ valor | Mesmo proc.? |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `f14f2623f4e56bc6` | `2026-05` → `2026-06` | `2071568` | `040009` | `2026-02-25` → `2026-02-27` | +2 | R$ 1.028,51 → R$ 1.068,63 | R$ 40,12 | Sim |
| `9d365e565aad0bd5` | `2026-06` → `2026-08` | `0605484` | `040009` | `2026-03-17` → `2026-03-15` | -2 | R$ 1.057,01 → R$ 992,45 | -R$ 64,56 | Sim |
| `f6ebb513041925c0` | `2026-06` → `2026-08` | `0605484` | `040009` | `2026-06-24` → `2026-03-24` | -92 | R$ 1.049,01 → R$ 992,45 | -R$ 56,56 | Sim |
| `dc9dfdde3b0d1efa` | `2026-06` → `2026-07` | `2077434` | `040004` | `2026-04-04` → `2026-04-05` | +1 | R$ 248,35 → R$ 248,35 | R$ 0,00 | Sim |
| `aacf371a11a6be10` | `2026-06` → `2026-07` | `2078546` | `040004` | `2026-05-20` → `2026-05-25` | +5 | R$ 199,33 → R$ 199,33 | R$ 0,00 | Sim |
| `2f62b96f667757d9` | `2026-08` → `2026-09` | `2792168` | `040009` | `2026-07-17` → `2026-07-18` | +1 | R$ 4.277,82 → R$ 4.277,82 | R$ 0,00 | Sim |

### 7.2 `conflito_cnes` (nunca contado como recuperação)

Foram identificados **11 registros `RJ`** (R$ 47.745,28 associados) em que o mesmo `n_aih` apareceu em `RD` posterior vinculado a um `CNES` distinto. Mantidos estritamente fora da recuperação.

*Fonte: agregação DuckDB sobre `fct_aih_rejeitada_ciclo` (`status_match = 'conflito_sem_exato_e_sem_revisado'`, sem `n_aih`).*

| Comp. `RJ` | CNES `RJ` | CNES `RD` posterior | Ocorrências | Valor associado (`RJ`) |
| :---: | :---: | :---: | :---: | :---: |
| `2026-05` | `2751925` | `2705982` | 1 | R$ 637,97 |
| `2026-06` | `2704900` | `2079186` | 1 | R$ 2.001,50 |
| `2026-07` | `2081059` | `2083086` | 1 | R$ 12.479,15 |
| `2026-07` | `2704900` | `2079186` | 1 | R$ 2.001,50 |
| `2026-08` | `2089335` | `2089327` | 1 | R$ 1.874,79 |
| `2026-09` | `2089335` | `2089327` | 4 | R$ 26.234,45 |
| `2026-09` | `2076896` | `2688689` | 1 | R$ 588,12 |
| `2026-09` | `2077485` | `2070766` | 1 | R$ 1.927,80 |

---

## 8. Limitações, Hipóteses, Riscos e Próximos Passos de Validação

### 8.1 Limitações estruturais confirmadas

1. **Censura à direita nas competências recentes**: competências mais próximas de `2026-10` têm janela futura curta ou nula (`0` competências em `2026-10`). Toda leitura de recuperação deve considerar a janela observada.
2. **Prazo federal vs. calendário local**: a Portaria SAES/MS nº 1.110/2021 define o teto federal de 6 competências inclusivas a partir da alta, mas SES/SMS podem adotar cortes mais restritivos no cronograma local de remessas.
3. **Valor associado ≠ impacto em caixa**: `VAL_TOT` expressa produção na tabela SIH/SUS. O efeito financeiro real depende de contratualização (orçamento global vs produção), teto MAC, regras do FAEC e eventuais glosas/repasses do gestor.
4. **Rejeição ≠ bloqueio ≠ glosa**: os arquivos `RJ` refletem críticas de processamento/bloqueio no SIH, distintas de glosas pós-pagamento de auditoria.
5. **Lacunas pontuais nas tabelas auxiliares oficiais** *(registradas sem chute, com valor `NULL` e flag de qualidade)*:
   - **SIGTAP**: código(s) sem correspondência na tabela unificada/legada: `0410010219` (16 linhas `RJ`) (`data/silver/silver_quality_summary.json`).
   - **MOTERRO (`TAB_SIH.zip`)**: códigos de crítica recentes (em especial `060225` na competência `2026-07`) ausentes no `MOTERRO.dbf` mantidos sem descrição inventada (`flag_erro_desc_sem_match = TRUE`).
   - **ER órfão**: 1 registro(s) no `ER` sem correspondente no `RJ` (competência `2026-07` (CNES `2079313`, erro `010001`)), preservado(s) em `stg_sih_er` com `presente_no_rj = FALSE` sem alterar o denominador `RJ`.

### 8.2 Hipóteses em validação e riscos de falso positivo / falso negativo

- **Risco de falso positivo no `match_aih_cnes_revisado` (H1)**: embora 4 dos 6 casos observados tragam erro `040009` (data divergente), há caso com diferença de `-92` dias entre `dt_saida` do `RJ` e do `RD` — por isso a regra permanece isolada até auditoria em prontuário/faturamento.
- **Risco de falso negativo na recuperação**: se o hospital cancelar a numeração original e reapresentar a internação com um **novo número de AIH**, o vínculo não é observável nos microdados públicos sem chave clínica/prontuário interno.
- **Conflito de CNES entre unidades relacionadas**: parte dos `conflito_cnes` concentra-se em pares específicos (ex.: CNES `2089335` → `2089327`), o que pode refletir transferência de remessa entre unidades do mesmo complexo ou reutilização indevida de numeração; exige confirmação local.
- **Republicação retroativa pelo DATASUS**: arquivos `.dbc` já publicados podem ser substituídos no FTP oficial. O risco é mitigado por verificação SHA-256 em `meta_ingestao_arquivos` e versionamento não destrutivo nas camadas Bronze, Silver e Gold (sem sobrescrita silenciosa).

### 8.3 Próximos passos recomendados de validação com hospital e gestor

1. **Validação operacional da fila crítica (`critico_0_comp`)**: revisar junto ao faturamento hospitalar as contas no topo da fila priorizada, separando erros de cadastro corrigíveis rapidamente (ex.: `060109` e `060065`, vínculo/CBO no CNES) de gargalos estruturais de capacidade/habilitação (`060082`, `060120`).
2. **Conferência de teto MAC, FAEC e contrato local**: cruzar a fila com a contratualização vigente de cada estabelecimento para distinguir produção efetivamente conversível em receita de produção absorvida por teto/orçamento global.
3. **Confirmação de calendário SES-SP / SMS**: parametrizar `competencia_referencia` e janelas de alerta conforme a data real de corte de remessa do gestor local.
4. **Auditoria amostral de `match_aih_cnes_revisado` e `040006`**: confirmar no sistema hospitalar os 6 casos de `match_aih_cnes_revisado` e os 360 alertas de reenvio `040006` na fila ativa.

---

## 9. Inventário de Artefatos Gold Utilizados (Auditoria)

*Fonte: `data/gold/gold_quality_summary.json` (`entidades_gold`).*

| Entidade Gold | Escopo | Linhas | Colunas | SHA-256 Parquet (12) | Espelho aberto |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `fct_aih_rejeitada_ciclo` | `interno_gold` | 88.381 | 105 | `e4fc3b687ac3` | *(interno Gold)* |
| `mart_fila_operacional` | `operacional` | 40.461 | 48 | `387174a3db23` | `outputs/operacional/mart_fila_operacional.csv` |
| `mart_auditoria_match_revisado` | `operacional` | 6 | 26 | `59bdfe342e48` | `outputs/operacional/mart_auditoria_match_revisado.csv` |
| `mart_resumo_competencia` | `publico` | 6 | 27 | `69eda346b243` | `outputs/public/mart_resumo_competencia.csv` |
| `mart_agregado_hospital` | `publico` | 342 | 29 | `ae0dcd6f23c4` | `outputs/public/mart_agregado_hospital.csv` |
| `mart_agregado_municipio` | `publico` | 152 | 23 | `524ae68238aa` | `outputs/public/mart_agregado_municipio.csv` |
| `mart_agregado_procedimento` | `publico` | 1.207 | 25 | `a3c94a412406` | `outputs/public/mart_agregado_procedimento.csv` |
| `mart_agregado_erro` | `publico` | 155 | 22 | `ca6ed3f07bb2` | `outputs/public/mart_agregado_erro.csv` |
| `mart_agregado_faixa_prazo` | `publico` | 4 | 24 | `211a5da43a9c` | `outputs/public/mart_agregado_faixa_prazo.csv` |
| `mart_qualidade_cruzamento` | `publico` | 1 | 31 | `a00bbc31f613` | `outputs/public/mart_qualidade_cruzamento.csv` |
