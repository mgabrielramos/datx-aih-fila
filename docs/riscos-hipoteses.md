# Riscos, Hipóteses, Limitações e Próximos Passos

Registro vivo mantido ao longo de todas as etapas do projeto `datx-aih-fila`.

## 1. Limitações estruturais confirmadas

1. **Censura à direita (*right-censoring*) nas competências mais recentes**:
   - AIHs rejeitadas na última competência publicada no DATASUS (ex.: `2026-10`) ainda não possuem competências `RD` posteriores disponíveis para verificar reaparição aprovada.
   - Mitigação: o pipeline calcula e exibe `competencias_futuras_observadas` por coorte mensal e destaca claramente que "não reaparecida" significa "sem aprovação observada até a última competência `RD` publicada".
2. **Prazo federal vs. calendário local do gestor**:
   - A Portaria SAES/MS nº 1.110/2021 define o prazo federal de até 6 competências a contar do mês da alta (`DT_SAIDA`). Secretarias estaduais (SES-SP) e municipais podem adotar datas de fechamento mais restritivas.
   - Mitigação: o prazo é sempre rotulado como **prazo federal estimado**, e a `competencia_referencia` (padrão `2026-12`) é exibida explicitamente em todas as saídas.
3. **Valor associado (`VAL_TOT`) não equivale a perda de caixa**:
   - O valor registrado no SIH reflete a tabela SUS/AIH. O impacto efetivo em caixa depende de teto MAC, regras do FAEC, contratualização (ex.: orçamento global) e repasse do gestor local.
   - Mitigação: separação estrita dos quatro conceitos financeiros no modelo de dados, relatório e PWA; nenhuma afirmação de perda de caixa sem evidência contratual.
4. **Indisponibilidade eventual de tabelas auxiliares (CNES/SIGTAP) ou `ER`**:
   - O FTP do DATASUS pode sofrer lentidão ou indisponibilidade intermitente em arquivos auxiliares (`TAB_SIH.zip`, `CNES/ST`).
   - Mitigação: fallback resiliente registrado em `meta_fontes_auxiliares` (o núcleo `RJ + RD` nunca quebra por falha de enriquecimento).
5. **Rejeição ≠ Bloqueio ≠ Glosa**:
   - Os arquivos `RJ` reúnem AIHs rejeitadas/bloqueadas no processamento (`ST_BLOQ`, `ST_MOT_BLO`), que têm fluxos distintos da glosa pós-pagamento de auditoria.

## 2. Hipóteses em validação

- **H1 (`match_aih_cnes_revisado`)**: parte das AIHs rejeitadas por erro de data de saída (`DT_SAIDA`) pode ser reapresentada com o mesmo `(N_AIH, CNES)` e `DT_SAIDA` corrigida. Mantida **separada** da métrica principal na V1 para validação amostral na Etapa 5/6 antes de eventual promoção.
- **H2 (Priorização operacional)**: ordenar a fila por menor `competencias_restantes` dentro do prazo e depois por maior `VAL_TOT` maximiza o valor recuperável antes do vencimento legal.

## 3. Riscos técnicos e operacionais (e achados reais na Bronze e Silver)

- **Reprocessamento retroativo pelo DATASUS**: arquivos de competências já publicadas podem ser substituídos no FTP. Mitigado pelo controle de versão por SHA-256 em `meta_ingestao_arquivos`, Parquets versionados não destrutivos em `meta_conversao_bronze` e `meta_transformacao_silver`.
- **Mudança de layout DBF/DBC**: novas colunas podem surgir em competências futuras (como `FONTE_ORC`, ausente no `IT_SIHSUS_1603.pdf`). Mitigado por detecção explícita de *schema drift* na Bronze (0 desvios nas 6 competências de SP `2026-05` a `2026-10`).
- **Padronização de `CO_CNES` no CSV OpenDataSUS (resolvido na Etapa 4)**: 56.506 dos 647.502 registros de `cnes_estabelecimentos.csv` vêm com `CO_CNES` sem zeros à esquerda (< 7 dígitos). Com `LPAD(CO_CNES, 7, '0')` na `dim_cnes`, a cobertura de join `RJ/RD -> CNES` atingiu **100,00% das linhas e 100,00% dos CNES distintos** nas 6 competências de SP.
- **1 `AIH` órfã no `ERSP2607` (tratado na Etapa 4)**: em `2026-07`, o registro `n_aih='3526118372832'` (`cnes='2079313'`, `dt_saida='2026-06-25'`, `co_erro='010001'`, remessa `HM35084001N202607.DTS`) está em `ER` mas não existe no `RJ`. Mantido na `stg_sih_er` com `presente_no_rj = FALSE` e sem forçar match no `LEFT JOIN` a partir de `stg_sih_rj` (denominador RJ 100% preservado).
- **DBF legado no `TAB_SIH.zip` (achado da Etapa 3)**: `DBF/TB_GRUPO.DBF` possui descritor dBase legado rejeitado pelo `datasuspy`; o leitor auxiliar trata o fallback por membro sem impactar `TCNESSP.dbf`, `TCNESBR.dbf`, `MOTERRO.dbf` e `TB_SIGTAP.dbf` (além de `tb_grupo.txt` completo na `SIGTAP_UNIFICADA`).
- **1 procedimento sem match na SIGTAP em `RJ` (achado da Etapa 4)**: o código `PROC_REA = 0410010219` apareceu em **16 linhas de `RJ`** (4 em `2026-05`, 7 em `2026-06`, 1 em `2026-07`, 3 em `2026-08`, 1 em `2026-09`, 0 em `2026-10`) e não consta nem na `SIGTAP_UNIFICADA` (`202611`) nem no `TB_SIGTAP.dbf` legado. Mantido com `proc_rea_nome = NULL` e `flag_proc_sem_match = TRUE` (0 ocorrências sem match em `RD`).
- **Códigos `CO_ERRO` ausentes no `MOTERRO.dbf` do `TAB_SIH.zip` (achado da Etapa 4)**: 5 códigos recentes de crítica (`060225`, `050206`, `050212`, `050214`, `060223`) não constam na tabela `MOTERRO.dbf` publicada no `TAB_SIH.zip`. Destaque para **`060225`** com **2.577 ocorrências em `2026-07`** (13,70% das linhas de `ERSP2607`, além de 1 em `2026-09` e 1 em `2026-10`), derrubando a cobertura de descrição em `2026-07` para 86,30% das linhas (99,17% dos códigos distintos). Todos foram preservados com `co_erro_desc = NULL` e `flag_erro_desc_sem_match = TRUE`, sem invenção de texto.
- **Reenvios de AIH já aprovada em competência anterior (`040006`, achado da Etapa 5)**: 1.181 linhas `RJ` já possuíam `RD` em competência **anterior** à competência `RJ` (100% com erro `040006` — *"AIH APROVADA EM OUTRO PROCESSAMENTO"*). Nunca entram na métrica `match_exato` posterior; 360 dessas contas chegam à fila operacional sinalizadas com `flag_aprovada_em_rd_anterior = TRUE` e rebaixadas dentro da sua faixa para triagem rápida sem retrabalho.
- **Multi-rejeição da mesma conta em meses consecutivos (achado da Etapa 5)**: das 88.381 linhas `RJ` (R\$ 289,92M), 8.816 contas únicas foram rejeitadas em 2 a 6 competências (total de 76.006 contas únicas = R\$ 245,68M). O fato `fct_aih_rejeitada_ciclo` preserva 100% do denominador Silver (88.381 linhas) e a `mart_fila_operacional` deduplica para 1 conta única acionável (`eh_ultima_comp_rj_conta = TRUE`), evitando dupla contagem na operação.
- **`match_aih_cnes_revisado` e `conflito_cnes` (achados da Etapa 5)**: apenas **6 casos** (`R\$ 7.860,03`) de `match_aih_cnes_revisado` (4 com erro `040009` de data divergente; 1 com diferença de -92 dias) e **11 casos** (`R\$ 47.745,28`) de `conflito_cnes`, ambos mantidos estritamente fora da métrica principal `reapareceu_aprovada`.

## 4. Próximos passos planejados

- **Etapa 6**: relatório metodológico reproduzível em Markdown (`reports/relatorio_executivo.md`) com rastreabilidade de cada número às tabelas Gold, além da API interna FastAPI (`/api/v1/...`) desacoplada.
- **Etapa 7**: aplicação Web/PWA instalável (design sóbrio e operacional conforme ADR 0003, busca/filtros, fila clicável, detalhe por hospital, gráficos, exportação CSV/PDF, botão "Atualizar dados") e testes ponta a ponta.
- **Evoluções futuras (pós-V1)**: orquestração agendada via n8n, expansão multi-UF, comparação com contratos/teto MAC hospitalar e validação humana da amostra de `match_aih_cnes_revisado`.
