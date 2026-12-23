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

## 3. Riscos técnicos e operacionais (e achados reais na Bronze)

- **Reprocessamento retroativo pelo DATASUS**: arquivos de competências já publicadas podem ser substituídos no FTP. Mitigado pelo controle de versão por SHA-256 em `meta_ingestao_arquivos` e Parquets versionados não destrutivos em `meta_conversao_bronze`.
- **Mudança de layout DBF/DBC**: novas colunas podem surgir em competências futuras (como `FONTE_ORC`, ausente no `IT_SIHSUS_1603.pdf`). Mitigado por detecção explícita de *schema drift* na Bronze (0 desvios nas 6 competências de SP `2026-05` a `2026-10`).
- **Padronização de `CO_CNES` no CSV OpenDataSUS (achado da Etapa 3)**: 56.506 dos 647.502 registros de `cnes_estabelecimentos.csv` vêm com `CO_CNES` sem zeros à esquerda (< 7 dígitos). Será aplicado `LPAD(CO_CNES, 7, '0')` na etapa Silver para evitar perda no cruzamento por CNES.
- **1 `AIH` órfã no `ERSP2607` (achado da Etapa 3)**: em `2026-07`, 16.247 de 16.248 `N_AIH` distintos de `ER` existem no `RJ` (99,99%); nas demais 5 competências a aderência foi 100,00%. O enriquecimento na Silver usará `LEFT JOIN` a partir de `RJ` (nunca alterando o denominador de `RJ`).
- **DBF legado no `TAB_SIH.zip` (achado da Etapa 3)**: `DBF/TB_GRUPO.DBF` possui descritor dBase legado rejeitado pelo `datasuspy`; o leitor auxiliar trata o fallback por membro sem impactar `TCNESSP.dbf`, `TCNESBR.dbf`, `MOTERRO.dbf` e `TB_SIGTAP.dbf` (além de `tb_grupo.txt` completo na `SIGTAP_UNIFICADA`).

## 4. Próximos passos planejados

- **Etapa 4 (Silver)**: padronização, remoção obrigatória de PII, deduplicação e enriquecimento resiliente com `ER`, CNES (`LPAD` 7 dígitos) e SIGTAP.
- **Etapas 5 e 6 (Gold)**: cruzamento `RJ × RD` posterior (mantendo `match_aih_cnes_revisado` separado e auditável), cálculo de prazo federal (`2026-12`), fila priorizada e marts públicos agregados.
- **Etapas 7 e 8**: relatório reproduzível em Markdown, API interna FastAPI (`/api/v1/...`), aplicação Web/PWA instalável (design sóbrio e operacional, exportação CSV/PDF, botão "Atualizar dados") e testes ponta a ponta.
- **Evoluções futuras (pós-V1)**: orquestração agendada via n8n, expansão multi-UF, comparação com contratos/teto MAC hospitalar e validação humana da amostra de `match_aih_cnes_revisado`.
