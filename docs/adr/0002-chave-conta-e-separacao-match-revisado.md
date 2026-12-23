# ADR 0002: Chave Composta da Conta, Fontes Enriquecedoras e Separação do `match_aih_cnes_revisado`

- **Status**: Aceita
- **Data**: 2026-12-23
- **Contexto**: Inspeção empírica dos arquivos reais de SP (`RJSP2610.dbc`, `RDSP2610.dbc`, `ERSP2610.dbc`) revelou três comportamentos críticos que invalidam o uso ingênuo de `N_AIH` isolado:
  1. AIHs de longa permanência (`IDENT = '5'`) reutilizam o mesmo `N_AIH` em múltiplos fechamentos mensais com `DT_SAIDA` diferentes, enquanto `SEQ_AIH5` vem preenchido como `'000'` em 100% dos registros.
  2. Há colisões de `N_AIH` entre estabelecimentos (`CNES`) diferentes na mesma competência (7 casos observados em `2026-10`). Cruzar apenas por `N_AIH` gera falsos positivos de "recuperação".
  3. Uma mesma conta pode aparecer em `RJ` em mais de uma competência se for reapresentada e rejeitada novamente; somar `VAL_TOT` bruto por linha duplicaria o valor associado.

## Decisão

1. **Chave da conta hospitalar (`conta_key`)**: `(N_AIH, CNES, IDENT, DT_SAIDA)` — apresentou 100% de unicidade nos arquivos `RJSP2610.dbc` (13.618 linhas) e `RDSP2610.dbc` (260.656 linhas).
2. **Métrica principal de recuperação (estritamente `match_exato`)**:
   - Uma conta rejeitada só entra na métrica principal `reapareceu_aprovada` quando existe registro em `RD` em competência **posterior** (`comp_rd > comp_rj`) com o mesmo `(N_AIH, CNES, IDENT, DT_SAIDA)`.
3. **Separação auditável de `match_aih_cnes_revisado`**:
   - Pareamentos por `(N_AIH, CNES)` em competência posterior com `DT_SAIDA` ou `IDENT` divergentes (restrito a `IDENT = '1'`) **não entram na métrica principal de recuperação** na V1.
   - Ficam isolados em flag própria (`flag_match_revisado`) e tabela dedicada (`mart_auditoria_match_revisado`) para inspeção amostral e medição de risco de falso positivo antes de qualquer promoção.
4. **Colisões entre hospitais (`conflito_cnes`)**:
   - Casos em que o mesmo `N_AIH` aparece em `RD` com outro `CNES` são marcados em `flag_conflito_cnes` e nunca contabilizados como recuperação.
5. **Fontes enriquecedoras opcionais e resilientes**:
   - `RJ` + `RD` são o núcleo obrigatório.
   - `ER` (`ERSP*.dbc`, com código `CO_ERRO`), nomes de estabelecimentos via CNES e descrições de procedimentos via SIGTAP são integrados na V1 de forma resiliente: eventual indisponibilidade dessas fontes auxiliares gera aviso explícito em `meta_fontes_auxiliares` sem interromper o pipeline principal.
6. **Competência de referência padrão**:
   - `2026-12` (configurável via `--competencia-referencia` / `DATX_COMPETENCIA_REFERENCIA`), aplicada à regra da Portaria SAES/MS nº 1.110/2021 (`competencia_limite = competencia_alta + 5 meses`, janela inclusiva de 6 competências).

## Consequências

- A métrica principal de recuperação é conservadora e auditável (zero falso positivo por colisão de CNES ou por parcela diferente de longa permanência).
- A diferença entre `match_exato` e `match_aih_cnes_revisado` fica transparente no relatório e na interface.
