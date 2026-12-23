# Política de Remoção de PII e Governança de Campos — Camada Silver

Este documento lista **campo a campo** o tratamento aplicado aos layouts oficiais `RJ` (91 colunas), `RD` (114 colunas) e `ER` (13 colunas) na passagem de **Bronze** (espelho bruto interno) para **Silver** (camada padronizada, sem PII e auditável).

> **Garantia automatizada**: a constante `PROHIBITED_PII_COLUMNS` e a função `assert_no_prohibited_pii()` em `src/datx_aih_fila/pipeline/silver.py` bloqueiam a gravação de qualquer Parquet Silver caso uma coluna proibida reapareça, com validação contínua em `tests/test_silver.py`.

---

## 1. Campos REMOVIDOS na Silver (PII, demográficos pessoais, documentos PF, texto livre e sensíveis)

| Grupo | Campos removidos (`RJ` / `RD` / `ER`) | Motivo da remoção |
| :--- | :--- | :--- |
| **Identificadores/quasi-identificadores do paciente** | `NASC`, `CEP`, `MUNIC_RES`, `MUN_RES`, `UF_RES`, `SEXO`, `IDADE`, `COD_IDADE`, `HOMONIMO` | Atributos individuais e de residência do paciente que permitem reidentificação indireta; desnecessários para priorização administrativa da conta hospitalar. |
| **Dados pessoais sensíveis (LGPD art. 5º, II) e socioeconômicos** | `RACA_COR`, `ETNIA`, `NACIONAL`, `INSTRU`, `NUM_FILHOS`, `CONTRACEP1`, `CONTRACEP2`, `GESTRISCO`, `INSC_PN`, `CBOR`, `CNAER`, `VINCPREV` | Dados sensíveis de raça/etnia, saúde reprodutiva/pré-natal (inclusive `INSC_PN`) e perfil ocupacional/previdenciário sem uso na fila de faturamento. |
| **Documentos de pessoa física** | `CPF_AUT`, `GESTOR_CPF` | CPFs de autorizador/gestor (documentos pessoais de pessoa física). |
| **Texto livre** | `AUD_JUST`, `SIS_JUST` *(presentes em RD)* | Campos de justificativa em texto livre com risco de conter nomes, CNS ou dados pessoais digitados manualmente. |
| **Dados clínicos sensíveis acessórios** | `IND_VDRL`, `CID_NOTIF`, `CID_ASSO`, `CID_MORTE`, `DIAG_SECUN`, `DIAGSEC1..9`, `TPDISEC1..9`, `INFEHOSP` | Exame VDRL, notificações de agravos e diagnósticos secundários desnecessários para o cruzamento administrativo e priorização de reapresentação. |
| **Campos legados zerados/obsoletos (`IT_SIHSUS_1603.pdf`)** | `UTI_MES_IN`, `UTI_MES_AN`, `UTI_MES_AL`, `UTI_INT_IN`, `UTI_INT_AN`, `UTI_INT_AL`, `VAL_SADT`, `VAL_RN`, `VAL_ACOMP`, `VAL_ORTP`, `VAL_SANGUE`, `VAL_SADTSR`, `VAL_TRANSP`, `VAL_OBSANG`, `VAL_PED1AC`, `RUBRICA`, `NUM_PROC`, `TOT_PT_SP`, `NATUREZA`, `US_TOT` | Campos zerados desde 2008 ou substituídos (`NATUREZA` -> `NAT_JUR`; `US_TOT` moeda estrangeira), descartados para manter o schema Silver limpo e focado. |

---

## 2. Campos MANTIDOS na Silver (e por quê)

| Grupo | Campos mantidos (padronizados) | Tipo Silver | Justificativa operacional |
| :--- | :--- | :--- | :--- |
| **Chave e competência** | `conta_key`, `uf`, `competencia`, `competencia_iso`, `ano_cmpt`, `mes_cmpt`, `n_aih`, `ident`, `seq_aih5` | `VARCHAR` (códigos zero-padded) / `INTEGER` | Identificação administrativa única da conta `(n_aih, cnes, ident, dt_saida)` e controle temporal de processamento; `n_aih` não identifica pessoa fora do prontuário hospitalar. |
| **Hospital / Estabelecimento (PJ)** | `cnes` (`LPAD 7`), `cgc_hosp` (14), `cnpj_mant` (14), `munic_mov` (6), `uf_zi` (6), `gestao`, `nat_jur` (4), `regct` (4), `cnes_nome_fantasia`, `cnes_razao_social`, `cnes_esfera_desc`, `cnes_fonte`, `municipio_mov_nome`, `flag_cnes_sem_match`, `flag_municipio_sem_match` | `VARCHAR` / `BOOLEAN` | Identificação do estabelecimento executante (pessoa jurídica), município de ocorrência, regra contratual e qualidade do enriquecimento CNES/Município. |
| **Datas e permanência** | `dt_inter`, `dt_saida`, `dt_saida_str`, `competencia_alta`, `dias_perm`, `qt_diarias`, `uti_mes_to`, `uti_int_to`, `marca_uti`, `marca_uci` *(RD)*, `diar_acom`, `indicador_obito`, `cobranca`, `car_int`, `espec` | `DATE` / `VARCHAR` / `INTEGER` / `BOOLEAN` | `dt_saida` / `competencia_alta` fundamentam o cálculo legal de prazo de reapresentação (Portaria SAES/MS nº 1.110/2021); demais campos explicam perfil da conta. |
| **Procedimento e financiamento** | `proc_solic` (10), `proc_rea` (10), `proc_rea_nome`, `proc_rea_grupo_codigo`, `proc_rea_grupo_nome`, `proc_rea_fonte`, `flag_proc_sem_match`, `diag_princ`, `complex`, `financ`, `faec_tp`, `fonte_orc` | `VARCHAR` / `BOOLEAN` | Priorização por procedimento SIGTAP, grupo e modalidade de financiamento (MAC vs FAEC); `diag_princ` (CID-10 principal) é critério central de crítica SIH/SIGTAP. |
| **Valores monetários** | `val_tot`, `val_sh`, `val_sp`, `val_uti` *(e em RD: `val_uci`, `val_sh_fed`, `val_sp_fed`, `val_sh_ges`, `val_sp_ges`)* | `DECIMAL(14,2)` | Precisão monetária exata para quantificação do valor associado (sempre separado de impacto de caixa). |
| **Status de bloqueio e erros (`RJ` + `ER`)** | `st_situac`, `st_bloq`, `st_bloq_desc`, `st_mot_blo`, `st_mot_blo_desc`, `flag_bloqueio_sem_match`, `er_qtd_erros`, `er_codigos_erro`, `er_erro_principal_codigo`, `er_erro_principal_desc`, `flag_er_sem_match`, `flag_erro_desc_sem_match` | `VARCHAR` / `INTEGER` / `BOOLEAN` | Diagnóstico operacional das críticas de processamento (`ER`/`MOTERRO`) e bloqueios (`ST_BLOQ`/`ST_MOT_BLO`), preservando 100% do denominador de `RJ`. |
| **Auditoria e linhagem** | `gestor_tp`, `gestor_cod`, `gestor_dt`, `sequencia`, `remessa`, `bronze_parquet_sha256`, `silver_regra_versao` | `VARCHAR` / `DATE` / `INTEGER` | Rastreabilidade completa de cada registro Silver até o Parquet Bronze e a remessa oficial do SIH. |
