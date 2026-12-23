"""Etapa 5 — Camada Gold: ciclo de vida RJ -> RD, prazos, fila priorizada e agregações.

Regras obrigatórias de negócio e auditoria (ADR 0002 + Portaria SAES/MS nº 1.110/2021):
1. Universo imutável: todas as linhas de `stg_sih_rj` (Silver ativa) formam o denominador de
   `fct_aih_rejeitada_ciclo` (grão `(conta_key, competencia_rj)`), com reconciliação exata
   de contagem e `SUM(val_tot)` contra a Silver RJ.
2. Match principal de recuperação (`reapareceu_aprovada = TRUE`): estritamente `match_exato`
   = mesma chave `(n_aih, cnes, ident, dt_saida)` em `stg_sih_rd` de competência **posterior**
   (`comp_rd > comp_rj`). Quando houver múltiplos `RD` posteriores, escolhe-se o primeiro
   cronologicamente e registra-se `qtd_matches_rd_exato`.
3. `match_aih_cnes_revisado`: mesmo `(n_aih, cnes)`, `ident = '1'` em RJ e RD, `dt_saida`
   diferente, `comp_rd > comp_rj`. Fica **isolado** da métrica principal (`reapareceu_aprovada
   = FALSE`) e auditável em `mart_auditoria_match_revisado` (com amostra anonimizada).
4. `conflito_cnes`: mesmo `n_aih` em `RD` posterior com `cnes` diferente. Nunca conta como
   recuperado (`reapareceu_aprovada = FALSE`).
5. Precedência mutuamente exclusiva em `status_match` (zera dupla contagem):
   `match_exato` > `revisado_sem_exato` > `conflito_sem_exato_e_sem_revisado` > `sem_match`.
   Fechamento validado em runtime:
   `total_rj == match_exato + revisado_sem_exato + conflito_sem_exato_e_sem_revisado + sem_match`.
6. Prazo federal estimado: `competencia_limite = competencia_alta + 5 meses` (6 competências
   inclusivas a partir do mês de `dt_saida`, Portaria SAES/MS nº 1.110/2021), avaliado contra
   `competencia_referencia` configurável (padrão `2026-12`).
7. Censura à direita explícita: toda taxa de recuperação vem acompanhada de
   `competencias_futuras_observadas` e `aviso_censura_direita`.
8. Separação financeira estrita: nunca misturar valor associado rejeitado, sem match exato,
   dentro do prazo, vencido e match revisado; jamais afirmar perda de caixa sem contrato.
9. Regra da fila operacional (`mart_fila_operacional`):
   - 1 linha por conta única (`conta_key`, pela competência `RJ` mais recente);
   - apenas contas sem `match_exato` em qualquer competência da janela;
   - dentro do prazo federal estimado (`competencias_restantes >= 0`) OU vencido recente
     (`competencias_restantes = -1`, 1 competência após o limite federal para conferência de
     protocolo/recurso; vencidos antigos `<= -2` ficam fora da fila ativa e permanecem no fato).
10. Zero PII em todas as saídas Gold; zero `n_aih`/`conta_key` em `outputs/public/`.
"""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import time
from dataclasses import asdict, dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from datx_aih_fila.competence import diff_months, format_competence, parse_competence
from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256
from datx_aih_fila.pipeline.silver import assert_no_prohibited_pii

GOLD_RULE_VERSION = "gold-v1"
FILA_VENCIDO_RECENTE_MAX_MESES = 1

AVISO_PRAZO_FEDERAL = (
    "Prazo federal estimado (Portaria SAES/MS nº 1.110/2021: até 6 competências inclusivas "
    "a contar do mês da alta/DT_SAIDA); o gestor local pode adotar calendário mais restritivo."
)
AVISO_IMPACTO_FINANCEIRO = (
    "Valores refletem produção associada na tabela SIH/SUS e NÃO representam automaticamente "
    "perda de caixa; o impacto financeiro real depende de contrato, teto MAC, regras do FAEC "
    "e modelo de contratualização de cada hospital."
)
AVISO_SEM_MATCH = (
    "AIHs sem match não reapareceram aprovadas na janela observada de RD; não caracterizam "
    "perda definitiva (sujeitas à censura à direita e a aprovações em competências futuras)."
)
REGRA_FILA_OPERACIONAL = (
    "Contas únicas (deduplicadas por conta_key na competência RJ mais recente) sem match_exato "
    "em nenhuma competência da janela, dentro do prazo federal estimado (competencias_restantes "
    ">= 0) ou vencido recente (competencias_restantes = -1, para conferência de protocolo "
    "pendente de publicação no FTP ou recurso local). Contas vencidas há 2 ou mais competências "
    "(competencias_restantes <= -2) permanecem no fato histórico e nos agregados, fora da fila "
    "operacional ativa."
)
REGRA_PRECEDENCIA_MATCH = (
    "Precedência mutuamente exclusiva para evitar dupla contagem: "
    "1) match_exato > 2) revisado_sem_exato > "
    "3) conflito_sem_exato_e_sem_revisado > 4) sem_match. "
    "Apenas match_exato entra em reapareceu_aprovada = TRUE."
)

PUBLIC_FORBIDDEN_IDENTIFIER_COLUMNS: frozenset[str] = frozenset(
    {
        "n_aih",
        "conta_key",
        "evento_rj_key",
        "remessa",
        "sequencia",
    }
)


class GoldValidationError(RuntimeError):
    """Erro disparado quando alguma validação crítica de reconciliação/privacidade Gold falha."""


@dataclass
class GoldEntityResult:
    """Resultado de materialização de uma entidade Gold (fato ou mart)."""

    entidade: str
    escopo_saida: str  # "interno_gold" | "operacional" | "publico"
    uf: str
    competencia_referencia: str
    competencia_referencia_iso: str
    input_fingerprint_sha256: str
    gold_regra_versao: str
    caminho_parquet: str
    caminho_csv: str | None
    caminho_espelho_parquet: str | None
    tamanho_parquet_bytes: int
    parquet_sha256: str
    parquet_sha256_resumido: str
    linhas_saida: int
    colunas_saida: int
    duracao_segundos: float
    status: str
    acao: str  # "gerado" | "nova_versao" | "inalterado_sha256" | "erro"
    registro_alterado: bool
    mensagem_erro: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _slug(value: str) -> str:
    return re.sub(r"[^a-zA-Z0-9]+", "_", value).strip("_").lower()


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_file_list(paths: list[str]) -> str:
    return "[" + ", ".join(_sql_literal(p) for p in paths) + "]"


def _fingerprint_parts(parts: list[str]) -> str:
    digest = hashlib.sha256()
    for part in parts:
        digest.update(part.encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def _to_float_money(val: Any) -> float:
    if val is None:
        return 0.0
    if isinstance(val, Decimal):
        return float(round(val, 2))
    return round(float(val), 2)


def _to_decimal_money(val: Any) -> Decimal:
    if val is None:
        return Decimal("0.00")
    if isinstance(val, Decimal):
        return val.quantize(Decimal("0.01"))
    return Decimal(str(val)).quantize(Decimal("0.01"))


def assert_no_public_identifiers(columns: list[str], *, context: str = "") -> None:
    """Garante que marts em outputs/public/ são 100% agregados (sem n_aih ou chaves de conta)."""
    found = sorted(col for col in columns if col.lower() in PUBLIC_FORBIDDEN_IDENTIFIER_COLUMNS)
    if found:
        prefix = f"[{context}] " if context else ""
        raise GoldValidationError(
            f"{prefix}Identificador individual proibido em saída pública agregada: "
            f"{', '.join(found)}."
        )


def _gold_parquet_path(
    gold_dir: Path,
    entidade: str,
    uf: str,
    comp_ref: str,
    input_fp: str,
    regra_versao: str,
) -> Path:
    return (
        gold_dir
        / entidade
        / f"uf={uf.upper()}"
        / f"ref={comp_ref}"
        / f"data__{input_fp[:12]}__{_slug(regra_versao)}.parquet"
    )


def _export_paths(
    settings: Settings,
    entidade: str,
    escopo_saida: str,
) -> tuple[Path | None, Path | None]:
    if escopo_saida == "publico":
        base = settings.public_outputs_dir
        return base / f"{entidade}.parquet", base / f"{entidade}.csv"
    if escopo_saida == "operacional":
        base = settings.operacional_outputs_dir
        return base / f"{entidade}.parquet", base / f"{entidade}.csv"
    return None, None


def _sync_open_exports(
    con: duckdb.DuckDBPyConnection,
    *,
    source_parquet: Path,
    mirror_parquet: Path | None,
    mirror_csv: Path | None,
) -> None:
    if mirror_parquet is not None:
        mirror_parquet.parent.mkdir(parents=True, exist_ok=True)
        if not mirror_parquet.exists() or compute_sha256(mirror_parquet) != compute_sha256(
            source_parquet
        ):
            tmp_pq = mirror_parquet.with_suffix(".parquet.tmp")
            shutil.copy2(source_parquet, tmp_pq)
            tmp_pq.replace(mirror_parquet)

    if mirror_csv is not None:
        mirror_csv.parent.mkdir(parents=True, exist_ok=True)
        tmp_csv = mirror_csv.with_suffix(".csv.tmp")
        con.execute(
            f"""
            COPY (
                SELECT * FROM read_parquet(
                    {_sql_literal(str(source_parquet))}, hive_partitioning=false
                )
            )
            TO {_sql_literal(str(tmp_csv))}
            (FORMAT CSV, HEADER TRUE, DELIMITER ',')
            """
        )
        if mirror_csv.exists() and compute_sha256(mirror_csv) == compute_sha256(tmp_csv):
            tmp_csv.unlink(missing_ok=True)
        else:
            tmp_csv.replace(mirror_csv)


def _materialize_gold_entity(
    con: duckdb.DuckDBPyConnection,
    *,
    store: MetadataStore,
    settings: Settings,
    entidade: str,
    escopo_saida: str,
    uf: str,
    comp_ref: str,
    input_fp: str,
    regra_versao: str,
    select_sql: str,
) -> GoldEntityResult:
    """Materializa uma tabela/mart Gold de forma versionada, idempotente e auditada."""
    t0 = time.perf_counter()
    target_path = _gold_parquet_path(
        settings.gold_dir, entidade, uf, comp_ref, input_fp, regra_versao
    )
    mirror_parquet, mirror_csv = _export_paths(settings, entidade, escopo_saida)

    active = store.get_active_gold_transformation(entidade, uf, comp_ref)
    if (
        active is not None
        and active["status"] == "ok"
        and active["input_fingerprint_sha256"] == input_fp
        and active["gold_regra_versao"] == regra_versao
        and Path(str(active["caminho_parquet"])) == target_path
        and target_path.exists()
    ):
        local_sha = compute_sha256(target_path)
        if local_sha == active["parquet_sha256"]:
            schema = pq.read_schema(target_path)
            col_names = list(schema.names)
            assert_no_prohibited_pii(col_names, context=f"gold:{entidade}")
            if escopo_saida == "publico":
                assert_no_public_identifiers(col_names, context=f"gold:{entidade}")
            # Garante espelhos abertos presentes sem alterar hash nem catálogo
            if (mirror_parquet is not None and not mirror_parquet.exists()) or (
                mirror_csv is not None and not mirror_csv.exists()
            ):
                _sync_open_exports(
                    con,
                    source_parquet=target_path,
                    mirror_parquet=mirror_parquet,
                    mirror_csv=mirror_csv,
                )
            return GoldEntityResult(
                entidade=entidade,
                escopo_saida=escopo_saida,
                uf=uf.upper(),
                competencia_referencia=comp_ref,
                competencia_referencia_iso=format_competence(comp_ref),
                input_fingerprint_sha256=input_fp,
                gold_regra_versao=regra_versao,
                caminho_parquet=str(target_path),
                caminho_csv=str(mirror_csv) if mirror_csv else None,
                caminho_espelho_parquet=str(mirror_parquet) if mirror_parquet else None,
                tamanho_parquet_bytes=target_path.stat().st_size,
                parquet_sha256=local_sha,
                parquet_sha256_resumido=local_sha[:12],
                linhas_saida=int(active["linhas_saida"]),
                colunas_saida=int(active["colunas_saida"]),
                duracao_segundos=round(time.perf_counter() - t0, 4),
                status="ok",
                acao="inalterado_sha256",
                registro_alterado=False,
            )

    had_previous = active is not None
    con.execute(f"CREATE OR REPLACE TEMP TABLE _gold_out AS {select_sql}")
    col_names = [row[0] for row in con.execute("DESCRIBE _gold_out").fetchall()]
    assert_no_prohibited_pii(col_names, context=f"gold:{entidade}")
    if escopo_saida == "publico":
        assert_no_public_identifiers(col_names, context=f"gold:{entidade}")

    row_count = int(con.execute("SELECT COUNT(*) FROM _gold_out").fetchone()[0])
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(".parquet.tmp")
    con.execute(f"COPY _gold_out TO {_sql_literal(str(tmp_path))} (FORMAT PARQUET)")
    tmp_path.replace(target_path)

    _sync_open_exports(
        con,
        source_parquet=target_path,
        mirror_parquet=mirror_parquet,
        mirror_csv=mirror_csv,
    )

    parquet_sha = compute_sha256(target_path)
    size_bytes = target_path.stat().st_size
    elapsed = round(time.perf_counter() - t0, 4)

    _, changed = store.record_gold_transformation(
        entidade=entidade,
        uf=uf,
        competencia_referencia=comp_ref,
        input_fingerprint_sha256=input_fp,
        gold_regra_versao=regra_versao,
        caminho_parquet=target_path,
        caminho_csv=mirror_csv,
        tamanho_parquet_bytes=size_bytes,
        parquet_sha256=parquet_sha,
        linhas_saida=row_count,
        colunas_saida=len(col_names),
        duracao_segundos=elapsed,
        status="ok",
    )

    acao = "nova_versao" if had_previous else "gerado"
    return GoldEntityResult(
        entidade=entidade,
        escopo_saida=escopo_saida,
        uf=uf.upper(),
        competencia_referencia=comp_ref,
        competencia_referencia_iso=format_competence(comp_ref),
        input_fingerprint_sha256=input_fp,
        gold_regra_versao=regra_versao,
        caminho_parquet=str(target_path),
        caminho_csv=str(mirror_csv) if mirror_csv else None,
        caminho_espelho_parquet=str(mirror_parquet) if mirror_parquet else None,
        tamanho_parquet_bytes=size_bytes,
        parquet_sha256=parquet_sha,
        parquet_sha256_resumido=parquet_sha[:12],
        linhas_saida=row_count,
        colunas_saida=len(col_names),
        duracao_segundos=elapsed,
        status="ok",
        acao=acao,
        registro_alterado=changed,
    )


def _build_fact_sql(
    *,
    rj_paths: list[str],
    rd_paths: list[str],
    comp_ref: str,
    ultima_comp_rd: str,
    regra_versao: str,
) -> str:
    ref_year = int(comp_ref[:4])
    ref_month = int(comp_ref[4:])
    ref_idx = ref_year * 12 + (ref_month - 1)
    ref_iso = format_competence(comp_ref)

    ult_rd_year = int(ultima_comp_rd[:4])
    ult_rd_month = int(ultima_comp_rd[4:])
    ult_rd_idx = ult_rd_year * 12 + (ult_rd_month - 1)
    ult_rd_iso = format_competence(ultima_comp_rd)

    rj_list = _sql_file_list(rj_paths)
    rd_list = _sql_file_list(rd_paths)

    return f"""
    WITH rj_base AS (
        SELECT
            r.*,
            r.conta_key || '|' || r.competencia AS evento_rj_key,
            COUNT(*) OVER (PARTITION BY r.conta_key) AS qtd_comp_rj_conta,
            MIN(r.competencia) OVER (PARTITION BY r.conta_key) AS primeira_comp_rj_conta,
            MAX(r.competencia) OVER (PARTITION BY r.conta_key) AS ultima_comp_rj_conta,
            (r.competencia = MAX(r.competencia) OVER (PARTITION BY r.conta_key))
                AS eh_ultima_comp_rj_conta,
            (COUNT(*) OVER (PARTITION BY r.conta_key) > 1)
                AS flag_conta_rejeitada_multiplas_comp,
            (CAST(SUBSTR(r.competencia, 1, 4) AS INTEGER) * 12
                + CAST(SUBSTR(r.competencia, 5, 2) AS INTEGER) - 1) AS rj_idx,
            CASE
                WHEN r.competencia_alta IS NOT NULL AND LENGTH(r.competencia_alta) = 6 THEN
                    CAST(SUBSTR(r.competencia_alta, 1, 4) AS INTEGER) * 12
                    + CAST(SUBSTR(r.competencia_alta, 5, 2) AS INTEGER) - 1 + 5
                ELSE NULL
            END AS lim_idx
        FROM read_parquet({rj_list}, hive_partitioning=false, union_by_name=true) r
    ),
    rd_base AS (
        SELECT
            conta_key,
            n_aih,
            cnes,
            cnes_nome_fantasia,
            ident,
            dt_saida,
            proc_rea,
            competencia,
            competencia_iso,
            val_tot,
            sequencia,
            remessa
        FROM read_parquet({rd_list}, hive_partitioning=false, union_by_name=true)
    ),
    exato_cand AS (
        SELECT
            r.evento_rj_key,
            d.competencia AS comp_primeiro_rd_exato,
            d.competencia_iso AS comp_primeiro_rd_exato_iso,
            d.val_tot AS val_tot_rd_exato,
            COUNT(*) OVER (PARTITION BY r.evento_rj_key) AS qtd_matches_rd_exato,
            ROW_NUMBER() OVER (
                PARTITION BY r.evento_rj_key
                ORDER BY d.competencia ASC, COALESCE(d.sequencia, 0) ASC,
                         COALESCE(d.remessa, '') ASC
            ) AS rn
        FROM rj_base r
        INNER JOIN rd_base d
          ON d.conta_key = r.conta_key
         AND d.competencia > r.competencia
    ),
    exato_agg AS (
        SELECT
            evento_rj_key,
            CAST(qtd_matches_rd_exato AS INTEGER) AS qtd_matches_rd_exato,
            comp_primeiro_rd_exato,
            comp_primeiro_rd_exato_iso,
            val_tot_rd_exato
        FROM exato_cand
        WHERE rn = 1
    ),
    conta_teve_exato AS (
        SELECT DISTINCT r.conta_key
        FROM rj_base r
        INNER JOIN exato_agg ex ON ex.evento_rj_key = r.evento_rj_key
    ),
    rd_anterior_agg AS (
        SELECT
            r.evento_rj_key,
            MIN(d.competencia) AS comp_rd_anterior,
            COUNT(*)::INTEGER AS qtd_rd_anterior
        FROM rj_base r
        INNER JOIN rd_base d
          ON d.conta_key = r.conta_key
         AND d.competencia < r.competencia
        GROUP BY r.evento_rj_key
    ),
    revisado_cand AS (
        SELECT
            r.evento_rj_key,
            d.competencia AS comp_primeiro_rd_revisado,
            d.competencia_iso AS comp_primeiro_rd_revisado_iso,
            d.dt_saida AS dt_saida_rd_revisado,
            d.val_tot AS val_tot_rd_revisado,
            d.proc_rea AS proc_rea_rd_revisado,
            COUNT(*) OVER (PARTITION BY r.evento_rj_key) AS qtd_matches_rd_revisado,
            ROW_NUMBER() OVER (
                PARTITION BY r.evento_rj_key
                ORDER BY d.competencia ASC,
                         ABS(DATE_DIFF('day', r.dt_saida, d.dt_saida)) ASC,
                         COALESCE(d.sequencia, 0) ASC,
                         COALESCE(d.remessa, '') ASC
            ) AS rn
        FROM rj_base r
        INNER JOIN rd_base d
          ON d.n_aih = r.n_aih
         AND d.cnes = r.cnes
         AND r.ident = '1'
         AND d.ident = '1'
         AND r.dt_saida IS NOT NULL
         AND d.dt_saida IS NOT NULL
         AND d.dt_saida <> r.dt_saida
         AND d.competencia > r.competencia
    ),
    revisado_agg AS (
        SELECT
            evento_rj_key,
            CAST(qtd_matches_rd_revisado AS INTEGER) AS qtd_matches_rd_revisado,
            comp_primeiro_rd_revisado,
            comp_primeiro_rd_revisado_iso,
            dt_saida_rd_revisado,
            val_tot_rd_revisado,
            proc_rea_rd_revisado
        FROM revisado_cand
        WHERE rn = 1
    ),
    conflito_cand AS (
        SELECT
            r.evento_rj_key,
            d.competencia AS comp_primeiro_conflito_cnes,
            d.competencia_iso AS comp_primeiro_conflito_cnes_iso,
            d.cnes AS cnes_rd_conflito,
            d.cnes_nome_fantasia AS cnes_rd_conflito_nome,
            d.dt_saida AS dt_saida_rd_conflito,
            d.val_tot AS val_tot_rd_conflito,
            COUNT(*) OVER (PARTITION BY r.evento_rj_key) AS qtd_matches_conflito_cnes,
            ROW_NUMBER() OVER (
                PARTITION BY r.evento_rj_key
                ORDER BY d.competencia ASC, d.cnes ASC,
                         COALESCE(d.sequencia, 0) ASC, COALESCE(d.remessa, '') ASC
            ) AS rn
        FROM rj_base r
        INNER JOIN rd_base d
          ON d.n_aih = r.n_aih
         AND d.cnes <> r.cnes
         AND d.competencia > r.competencia
    ),
    conflito_agg AS (
        SELECT
            evento_rj_key,
            CAST(qtd_matches_conflito_cnes AS INTEGER) AS qtd_matches_conflito_cnes,
            comp_primeiro_conflito_cnes,
            comp_primeiro_conflito_cnes_iso,
            cnes_rd_conflito,
            cnes_rd_conflito_nome,
            dt_saida_rd_conflito,
            val_tot_rd_conflito
        FROM conflito_cand
        WHERE rn = 1
    )
    SELECT
        r.evento_rj_key,
        r.conta_key,
        r.uf,
        r.competencia AS competencia_rj,
        r.competencia_iso AS competencia_rj_iso,
        r.ano_cmpt,
        r.mes_cmpt,
        r.n_aih,
        r.cnes,
        r.cnes_nome_fantasia,
        r.cnes_razao_social,
        r.cnes_esfera_desc,
        r.flag_cnes_sem_match,
        r.munic_mov,
        r.municipio_mov_nome,
        r.flag_municipio_sem_match,
        r.ident,
        r.dt_inter,
        r.dt_saida,
        r.dt_saida_str,
        r.competencia_alta,
        r.proc_solic,
        r.proc_rea,
        r.proc_rea_nome,
        r.proc_rea_grupo_codigo,
        r.proc_rea_grupo_nome,
        r.flag_proc_sem_match,
        r.diag_princ,
        r.complex,
        r.financ,
        r.faec_tp,
        r.fonte_orc,
        r.regct,
        r.nat_jur,
        r.gestao,
        r.dias_perm,
        r.qt_diarias,
        r.uti_mes_to,
        r.indicador_obito,
        r.val_tot,
        r.val_sh,
        r.val_sp,
        r.val_uti,
        r.st_situac,
        r.st_bloq,
        r.st_bloq_desc,
        r.st_mot_blo,
        r.st_mot_blo_desc,
        r.er_qtd_erros,
        r.er_codigos_erro,
        r.er_erro_principal_codigo,
        r.er_erro_principal_desc,
        r.flag_er_sem_match,
        r.flag_erro_desc_sem_match,
        -- Controle multi-competência da mesma conta na janela RJ
        CAST(r.qtd_comp_rj_conta AS INTEGER) AS qtd_comp_rj_conta,
        r.primeira_comp_rj_conta,
        r.ultima_comp_rj_conta,
        r.eh_ultima_comp_rj_conta,
        r.flag_conta_rejeitada_multiplas_comp,
        (cte.conta_key IS NOT NULL) AS conta_teve_match_exato_na_janela,
        -- Alerta de RD anterior à RJ (ex.: erro 040006; NUNCA conta como recuperação posterior)
        (ant.evento_rj_key IS NOT NULL) AS flag_aprovada_em_rd_anterior,
        ant.comp_rd_anterior,
        COALESCE(ant.qtd_rd_anterior, 0) AS qtd_rd_anterior,
        -- Match principal (estritamente posterior, mesma conta_key)
        (ex.evento_rj_key IS NOT NULL) AS reapareceu_aprovada,
        (ex.evento_rj_key IS NOT NULL) AS flag_match_exato,
        COALESCE(ex.qtd_matches_rd_exato, 0) AS qtd_matches_rd_exato,
        ex.comp_primeiro_rd_exato,
        ex.comp_primeiro_rd_exato_iso,
        CASE
            WHEN ex.comp_primeiro_rd_exato IS NOT NULL THEN
                (CAST(SUBSTR(ex.comp_primeiro_rd_exato, 1, 4) AS INTEGER) * 12
                    + CAST(SUBSTR(ex.comp_primeiro_rd_exato, 5, 2) AS INTEGER) - 1) - r.rj_idx
            ELSE NULL
        END AS meses_ate_aprovacao,
        ex.val_tot_rd_exato,
        -- Match revisado (ISOLADO da métrica principal: mesmo n_aih+cnes, ident='1', dt_saida dif)
        (rev.evento_rj_key IS NOT NULL) AS flag_match_revisado,
        COALESCE(rev.qtd_matches_rd_revisado, 0) AS qtd_matches_rd_revisado,
        rev.comp_primeiro_rd_revisado,
        rev.comp_primeiro_rd_revisado_iso,
        rev.dt_saida_rd_revisado,
        CASE
            WHEN rev.dt_saida_rd_revisado IS NOT NULL AND r.dt_saida IS NOT NULL
                THEN DATE_DIFF('day', r.dt_saida, rev.dt_saida_rd_revisado)
            ELSE NULL
        END AS diff_dias_dt_saida_revisado,
        rev.val_tot_rd_revisado,
        CASE
            WHEN rev.val_tot_rd_revisado IS NOT NULL AND r.val_tot IS NOT NULL
                THEN CAST(rev.val_tot_rd_revisado - r.val_tot AS DECIMAL(14, 2))
            ELSE NULL
        END AS diff_val_tot_revisado,
        rev.proc_rea_rd_revisado,
        -- Conflito CNES (NUNCA conta como recuperação)
        (conf.evento_rj_key IS NOT NULL) AS flag_conflito_cnes,
        COALESCE(conf.qtd_matches_conflito_cnes, 0) AS qtd_matches_conflito_cnes,
        conf.comp_primeiro_conflito_cnes,
        conf.comp_primeiro_conflito_cnes_iso,
        conf.cnes_rd_conflito,
        conf.cnes_rd_conflito_nome,
        conf.dt_saida_rd_conflito,
        conf.val_tot_rd_conflito,
        -- Classificação mutuamente exclusiva (precedência estrita sem dupla contagem)
        CASE
            WHEN ex.evento_rj_key IS NOT NULL THEN 'match_exato'
            WHEN rev.evento_rj_key IS NOT NULL THEN 'revisado_sem_exato'
            WHEN conf.evento_rj_key IS NOT NULL THEN 'conflito_sem_exato_e_sem_revisado'
            ELSE 'sem_match'
        END AS status_match,
        -- Prazo federal estimado (Portaria SAES/MS nº 1.110/2021)
        {_sql_literal(comp_ref)} AS competencia_referencia,
        {_sql_literal(ref_iso)} AS competencia_referencia_iso,
        CASE
            WHEN r.lim_idx IS NOT NULL THEN
                LPAD(CAST(CAST(FLOOR(r.lim_idx / 12.0) AS INTEGER) AS VARCHAR), 4, '0')
                || LPAD(CAST((r.lim_idx % 12) + 1 AS VARCHAR), 2, '0')
            ELSE NULL
        END AS competencia_limite,
        CASE
            WHEN r.lim_idx IS NOT NULL THEN
                LPAD(CAST(CAST(FLOOR(r.lim_idx / 12.0) AS INTEGER) AS VARCHAR), 4, '0')
                || '-' || LPAD(CAST((r.lim_idx % 12) + 1 AS VARCHAR), 2, '0')
            ELSE NULL
        END AS competencia_limite_iso,
        CASE
            WHEN r.lim_idx IS NOT NULL THEN CAST(r.lim_idx - {ref_idx} AS INTEGER)
            ELSE NULL
        END AS competencias_restantes,
        CASE
            WHEN r.lim_idx IS NOT NULL THEN (r.lim_idx - {ref_idx}) >= 0
            ELSE FALSE
        END AS dentro_prazo_estimado,
        CASE
            WHEN r.lim_idx IS NULL THEN 'sem_dt_saida'
            WHEN (r.lim_idx - {ref_idx}) < 0 THEN 'vencido'
            WHEN (r.lim_idx - {ref_idx}) = 0 THEN 'critico_0_comp'
            WHEN (r.lim_idx - {ref_idx}) = 1 THEN 'urgente_1_comp'
            WHEN (r.lim_idx - {ref_idx}) <= 3 THEN 'atencao_2_3_comp'
            ELSE 'folga_4_5_comp'
        END AS faixa_prazo,
        -- Censura à direita explícita
        {_sql_literal(ultima_comp_rd)} AS ultima_comp_rd_observada,
        {_sql_literal(ult_rd_iso)} AS ultima_comp_rd_observada_iso,
        CAST(GREATEST(0, {ult_rd_idx} - r.rj_idx) AS INTEGER)
            AS competencias_futuras_observadas,
        CASE
            WHEN ({ult_rd_idx} - r.rj_idx) <= 0 THEN 'censura_total_0_comp'
            WHEN ({ult_rd_idx} - r.rj_idx) = 1 THEN 'censura_alta_1_comp'
            WHEN ({ult_rd_idx} - r.rj_idx) = 2 THEN 'censura_moderada_2_comp'
            ELSE 'janela_parcial_3_ou_mais_comp'
        END AS nivel_censura_direita,
        CASE
            WHEN ({ult_rd_idx} - r.rj_idx) <= 0 THEN
                'Censura total: 0 competências RD posteriores disponíveis após '
                || r.competencia_iso || ' (último RD: ' || {_sql_literal(ult_rd_iso)}
                || '). Taxa 0% reflete ausência de janela futura, não falha de recuperação.'
            WHEN ({ult_rd_idx} - r.rj_idx) = 1 THEN
                'Censura alta: apenas 1 competência RD posterior observada até '
                || {_sql_literal(ult_rd_iso)}
                || '. Não comparar diretamente com competências mais antigas.'
            WHEN ({ult_rd_idx} - r.rj_idx) = 2 THEN
                'Censura moderada: apenas 2 competências RD posteriores observadas até '
                || {_sql_literal(ult_rd_iso)}
                || '. Não comparar diretamente com competências mais antigas.'
            ELSE
                'Janela parcial de ' || CAST(({ult_rd_idx} - r.rj_idx) AS VARCHAR)
                || ' competências RD posteriores observadas até ' || {_sql_literal(ult_rd_iso)}
                || ' (prazo federal completo = até 6 competências da alta).'
        END AS aviso_censura_direita,
        {_sql_literal(AVISO_PRAZO_FEDERAL)} AS aviso_prazo_federal,
        r.sequencia,
        r.remessa,
        r.silver_regra_versao,
        {_sql_literal(regra_versao)} AS gold_regra_versao
    FROM rj_base r
    LEFT JOIN exato_agg ex ON ex.evento_rj_key = r.evento_rj_key
    LEFT JOIN conta_teve_exato cte ON cte.conta_key = r.conta_key
    LEFT JOIN rd_anterior_agg ant ON ant.evento_rj_key = r.evento_rj_key
    LEFT JOIN revisado_agg rev ON rev.evento_rj_key = r.evento_rj_key
    LEFT JOIN conflito_agg conf ON conf.evento_rj_key = r.evento_rj_key
    ORDER BY r.competencia ASC, r.cnes ASC, r.n_aih ASC, r.dt_saida_str ASC
    """


def _build_queue_sql(fact_parquet: Path) -> str:
    src = _sql_literal(str(fact_parquet))
    max_venc_rec = -FILA_VENCIDO_RECENTE_MAX_MESES
    return f"""
    WITH elegiveis AS (
        SELECT
            conta_key,
            n_aih,
            cnes,
            cnes_nome_fantasia,
            cnes_esfera_desc,
            munic_mov,
            municipio_mov_nome,
            ident,
            proc_rea,
            proc_rea_nome,
            proc_rea_grupo_codigo,
            proc_rea_grupo_nome,
            complex,
            financ,
            er_erro_principal_codigo,
            er_erro_principal_desc,
            er_qtd_erros,
            st_bloq,
            st_bloq_desc,
            st_mot_blo,
            st_mot_blo_desc,
            competencia_rj,
            competencia_rj_iso,
            primeira_comp_rj_conta,
            qtd_comp_rj_conta,
            dt_inter,
            dt_saida,
            competencia_alta,
            competencia_limite,
            competencia_limite_iso,
            competencia_referencia,
            competencia_referencia_iso,
            competencias_restantes,
            dentro_prazo_estimado,
            faixa_prazo,
            CASE
                WHEN dentro_prazo_estimado THEN faixa_prazo
                ELSE 'vencido_recente_1_comp'
            END AS subfaixa_fila,
            CASE
                WHEN faixa_prazo = 'critico_0_comp' THEN 1
                WHEN faixa_prazo = 'urgente_1_comp' THEN 2
                WHEN faixa_prazo = 'atencao_2_3_comp' THEN 3
                WHEN faixa_prazo = 'folga_4_5_comp' THEN 4
                ELSE 5
            END AS prioridade_ordem,
            val_tot,
            status_match,
            flag_match_revisado,
            flag_conflito_cnes,
            flag_aprovada_em_rd_anterior,
            comp_rd_anterior,
            competencias_futuras_observadas,
            nivel_censura_direita,
            aviso_censura_direita,
            aviso_prazo_federal
        FROM read_parquet({src}, hive_partitioning=false)
        WHERE eh_ultima_comp_rj_conta = TRUE
          AND status_match <> 'match_exato'
          AND conta_teve_match_exato_na_janela = FALSE
          AND competencias_restantes IS NOT NULL
          AND competencias_restantes >= {max_venc_rec}
    )
    SELECT
        ROW_NUMBER() OVER (
            ORDER BY
                prioridade_ordem ASC,
                flag_aprovada_em_rd_anterior ASC,
                competencias_restantes ASC,
                COALESCE(val_tot, 0) DESC,
                cnes ASC,
                proc_rea ASC,
                n_aih ASC
        )::BIGINT AS rank_prioridade,
        *
    FROM elegiveis
    ORDER BY rank_prioridade ASC
    """


def _build_revisado_audit_sql(fact_parquet: Path) -> str:
    """Tabela auditável anonimizada de `match_aih_cnes_revisado` p/ validação de falso positivo."""
    src = _sql_literal(str(fact_parquet))
    return f"""
    SELECT
        SUBSTR(SHA256(n_aih || '|' || cnes), 1, 16) AS aih_cnes_hash_auditoria,
        competencia_rj,
        competencia_rj_iso,
        cnes,
        cnes_nome_fantasia,
        municipio_mov_nome,
        ident,
        proc_rea,
        proc_rea_nome,
        proc_rea_rd_revisado,
        (proc_rea = proc_rea_rd_revisado) AS mesmo_procedimento,
        er_erro_principal_codigo,
        er_erro_principal_desc,
        dt_saida AS dt_saida_rj,
        dt_saida_rd_revisado AS dt_saida_rd,
        diff_dias_dt_saida_revisado,
        comp_primeiro_rd_revisado AS comp_rd,
        comp_primeiro_rd_revisado_iso AS comp_rd_iso,
        qtd_matches_rd_revisado,
        val_tot AS val_tot_rj,
        val_tot_rd_revisado AS val_tot_rd,
        diff_val_tot_revisado,
        status_match,
        reapareceu_aprovada,
        competencia_referencia_iso,
        faixa_prazo
    FROM read_parquet({src}, hive_partitioning=false)
    WHERE flag_match_revisado = TRUE
    ORDER BY competencia_rj ASC, cnes ASC, aih_cnes_hash_auditoria ASC
    """


def _financial_agg_expressions() -> str:
    """Expressões SQL padronizadas separando rigorosamente todos os conceitos financeiros."""
    return """
        COUNT(*)::BIGINT AS qtd_rj_total,
        COUNT(DISTINCT conta_key)::BIGINT AS qtd_contas_unicas,
        SUM(CASE WHEN status_match = 'match_exato' THEN 1 ELSE 0 END)::BIGINT AS qtd_match_exato,
        SUM(CASE WHEN status_match = 'revisado_sem_exato' THEN 1 ELSE 0 END)::BIGINT
            AS qtd_revisado_sem_exato,
        SUM(CASE WHEN status_match = 'conflito_sem_exato_e_sem_revisado' THEN 1 ELSE 0 END)::BIGINT
            AS qtd_conflito_cnes,
        SUM(CASE WHEN status_match = 'sem_match' THEN 1 ELSE 0 END)::BIGINT AS qtd_sem_match,
        SUM(CASE WHEN status_match <> 'match_exato' THEN 1 ELSE 0 END)::BIGINT
            AS qtd_sem_match_exato,
        SUM(
            CASE WHEN status_match <> 'match_exato' AND dentro_prazo_estimado THEN 1 ELSE 0 END
        )::BIGINT AS qtd_sem_match_exato_no_prazo,
        SUM(
            CASE WHEN status_match <> 'match_exato' AND NOT dentro_prazo_estimado THEN 1 ELSE 0 END
        )::BIGINT AS qtd_sem_match_exato_vencido,
        ROUND(
            100.0 * SUM(CASE WHEN status_match = 'match_exato' THEN 1 ELSE 0 END)
            / NULLIF(COUNT(*), 0),
            2
        ) AS taxa_recuperacao_exata_pct,
        CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)) AS val_tot_rejeitado,
        CAST(
            COALESCE(SUM(CASE WHEN status_match = 'match_exato' THEN val_tot ELSE 0 END), 0)
            AS DECIMAL(16, 2)
        ) AS val_tot_match_exato,
        CAST(
            COALESCE(SUM(CASE WHEN status_match <> 'match_exato' THEN val_tot ELSE 0 END), 0)
            AS DECIMAL(16, 2)
        ) AS val_tot_sem_match_exato,
        CAST(
            COALESCE(
                SUM(
                    CASE
                        WHEN status_match <> 'match_exato' AND dentro_prazo_estimado
                        THEN val_tot ELSE 0
                    END
                ),
                0
            )
            AS DECIMAL(16, 2)
        ) AS val_tot_sem_match_exato_no_prazo,
        CAST(
            COALESCE(
                SUM(
                    CASE
                        WHEN status_match <> 'match_exato' AND NOT dentro_prazo_estimado
                        THEN val_tot ELSE 0
                    END
                ),
                0
            )
            AS DECIMAL(16, 2)
        ) AS val_tot_sem_match_exato_vencido,
        CAST(
            COALESCE(SUM(CASE WHEN status_match = 'revisado_sem_exato' THEN val_tot ELSE 0 END), 0)
            AS DECIMAL(16, 2)
        ) AS val_tot_match_revisado,
        CAST(
            COALESCE(
                SUM(
                    CASE
                        WHEN status_match = 'conflito_sem_exato_e_sem_revisado'
                        THEN val_tot ELSE 0
                    END
                ),
                0
            )
            AS DECIMAL(16, 2)
        ) AS val_tot_conflito_cnes,
        CAST(
            COALESCE(SUM(CASE WHEN status_match = 'sem_match' THEN val_tot ELSE 0 END), 0)
            AS DECIMAL(16, 2)
        ) AS val_tot_sem_match
    """


def _build_resumo_competencia_sql(fact_parquet: Path) -> str:
    src = _sql_literal(str(fact_parquet))
    return f"""
    SELECT
        uf,
        competencia_rj,
        competencia_rj_iso,
        MAX(competencia_referencia_iso) AS competencia_referencia_iso,
        MAX(ultima_comp_rd_observada_iso) AS ultima_comp_rd_observada_iso,
        MAX(competencias_futuras_observadas) AS competencias_futuras_observadas,
        MAX(nivel_censura_direita) AS nivel_censura_direita,
        MAX(aviso_censura_direita) AS aviso_censura_direita,
        {_financial_agg_expressions()},
        MAX(aviso_prazo_federal) AS aviso_prazo_federal
    FROM read_parquet({src}, hive_partitioning=false)
    GROUP BY uf, competencia_rj, competencia_rj_iso
    ORDER BY competencia_rj ASC
    """


def _build_agregado_hospital_sql(fact_parquet: Path) -> str:
    src = _sql_literal(str(fact_parquet))
    return f"""
    SELECT
        uf,
        cnes,
        COALESCE(MAX(cnes_nome_fantasia), 'SEM NOME NO CNES') AS cnes_nome_fantasia,
        MAX(cnes_esfera_desc) AS cnes_esfera_desc,
        MAX(munic_mov) AS munic_mov,
        MAX(municipio_mov_nome) AS municipio_mov_nome,
        MAX(competencia_referencia_iso) AS competencia_referencia_iso,
        MIN(competencias_futuras_observadas) AS min_comp_futuras_obs,
        MAX(competencias_futuras_observadas) AS max_comp_futuras_obs,
        {_financial_agg_expressions()},
        SUM(
            CASE
                WHEN eh_ultima_comp_rj_conta AND status_match <> 'match_exato'
                     AND NOT conta_teve_match_exato_na_janela AND dentro_prazo_estimado
                THEN 1 ELSE 0
            END
        )::BIGINT AS qtd_contas_unicas_fila_no_prazo,
        CAST(
            COALESCE(
                SUM(
                    CASE
                        WHEN eh_ultima_comp_rj_conta AND status_match <> 'match_exato'
                             AND NOT conta_teve_match_exato_na_janela AND dentro_prazo_estimado
                        THEN val_tot ELSE 0
                    END
                ),
                0
            ) AS DECIMAL(16, 2)
        ) AS val_contas_unicas_fila_no_prazo
    FROM read_parquet({src}, hive_partitioning=false)
    GROUP BY uf, cnes
    ORDER BY val_tot_sem_match_exato_no_prazo DESC, qtd_rj_total DESC, cnes ASC
    """


def _build_agregado_municipio_sql(fact_parquet: Path) -> str:
    src = _sql_literal(str(fact_parquet))
    return f"""
    SELECT
        uf,
        munic_mov,
        COALESCE(MAX(municipio_mov_nome), 'SEM MAPEAMENTO') AS municipio_mov_nome,
        COUNT(DISTINCT cnes)::BIGINT AS qtd_hospitais_distintos,
        MAX(competencia_referencia_iso) AS competencia_referencia_iso,
        {_financial_agg_expressions()}
    FROM read_parquet({src}, hive_partitioning=false)
    GROUP BY uf, munic_mov
    ORDER BY val_tot_sem_match_exato_no_prazo DESC, qtd_rj_total DESC, munic_mov ASC
    """


def _build_agregado_procedimento_sql(fact_parquet: Path) -> str:
    src = _sql_literal(str(fact_parquet))
    return f"""
    SELECT
        uf,
        proc_rea,
        COALESCE(MAX(proc_rea_nome), 'SEM DESCRICAO NA SIGTAP') AS proc_rea_nome,
        MAX(proc_rea_grupo_codigo) AS proc_rea_grupo_codigo,
        MAX(proc_rea_grupo_nome) AS proc_rea_grupo_nome,
        MAX(complex) AS complex,
        MAX(competencia_referencia_iso) AS competencia_referencia_iso,
        {_financial_agg_expressions()}
    FROM read_parquet({src}, hive_partitioning=false)
    GROUP BY uf, proc_rea
    ORDER BY val_tot_sem_match_exato_no_prazo DESC, qtd_rj_total DESC, proc_rea ASC
    """


def _build_agregado_erro_sql(fact_parquet: Path) -> str:
    src = _sql_literal(str(fact_parquet))
    return f"""
    SELECT
        uf,
        COALESCE(er_erro_principal_codigo, 'SEM_ER') AS co_erro_principal,
        COALESCE(MAX(er_erro_principal_desc), 'SEM DESCRICAO NO MOTERRO') AS co_erro_principal_desc,
        MAX(competencia_referencia_iso) AS competencia_referencia_iso,
        {_financial_agg_expressions()}
    FROM read_parquet({src}, hive_partitioning=false)
    GROUP BY uf, COALESCE(er_erro_principal_codigo, 'SEM_ER')
    ORDER BY qtd_rj_total DESC, val_tot_rejeitado DESC, co_erro_principal ASC
    """


def _build_agregado_faixa_prazo_sql(fact_parquet: Path) -> str:
    src = _sql_literal(str(fact_parquet))
    return f"""
    SELECT
        uf,
        MAX(competencia_referencia_iso) AS competencia_referencia_iso,
        faixa_prazo,
        dentro_prazo_estimado,
        CASE
            WHEN faixa_prazo = 'critico_0_comp' THEN 1
            WHEN faixa_prazo = 'urgente_1_comp' THEN 2
            WHEN faixa_prazo = 'atencao_2_3_comp' THEN 3
            WHEN faixa_prazo = 'folga_4_5_comp' THEN 4
            WHEN faixa_prazo = 'vencido' THEN 5
            ELSE 6
        END AS ordem_faixa,
        {_financial_agg_expressions()},
        MAX(aviso_prazo_federal) AS aviso_prazo_federal
    FROM read_parquet({src}, hive_partitioning=false)
    GROUP BY uf, faixa_prazo, dentro_prazo_estimado
    ORDER BY ordem_faixa ASC
    """


def _build_qualidade_cruzamento_sql(
    fact_parquet: Path,
    queue_parquet: Path,
    silver_rj_count: int,
    silver_rj_val_tot: Decimal,
) -> str:
    src_f = _sql_literal(str(fact_parquet))
    src_q = _sql_literal(str(queue_parquet))
    return f"""
    WITH f AS (SELECT * FROM read_parquet({src_f}, hive_partitioning=false)),
         q AS (SELECT * FROM read_parquet({src_q}, hive_partitioning=false))
    SELECT
        MAX(f.uf) AS uf,
        MAX(f.competencia_referencia_iso) AS competencia_referencia_iso,
        MAX(f.ultima_comp_rd_observada_iso) AS ultima_comp_rd_observada_iso,
        CAST({silver_rj_count} AS BIGINT) AS silver_rj_linhas,
        CAST('{silver_rj_val_tot:.2f}' AS DECIMAL(16, 2)) AS silver_rj_val_tot,
        COUNT(*)::BIGINT AS gold_fato_linhas,
        COUNT(DISTINCT f.evento_rj_key)::BIGINT AS gold_fato_chaves_distintas,
        (COUNT(*) - COUNT(DISTINCT f.evento_rj_key))::BIGINT AS duplicatas_fato,
        COUNT(DISTINCT f.conta_key)::BIGINT AS contas_unicas_rj,
        SUM(CASE WHEN f.flag_conta_rejeitada_multiplas_comp THEN 1 ELSE 0 END)::BIGINT
            AS linhas_em_contas_multi_rejeicao,
        SUM(CASE WHEN f.ident = '5' THEN 1 ELSE 0 END)::BIGINT AS linhas_ident_5_longa_perm,
        SUM(CASE WHEN f.flag_aprovada_em_rd_anterior THEN 1 ELSE 0 END)::BIGINT
            AS linhas_com_rd_anterior_a_rj,
        SUM(CASE WHEN f.qtd_matches_rd_exato > 1 THEN 1 ELSE 0 END)::BIGINT
            AS linhas_match_exato_multiplos_rd,
        SUM(CASE WHEN f.status_match = 'match_exato' THEN 1 ELSE 0 END)::BIGINT
            AS qtd_match_exato,
        SUM(CASE WHEN f.status_match = 'revisado_sem_exato' THEN 1 ELSE 0 END)::BIGINT
            AS qtd_revisado_sem_exato,
        SUM(
            CASE WHEN f.status_match = 'conflito_sem_exato_e_sem_revisado' THEN 1 ELSE 0 END
        )::BIGINT AS qtd_conflito_sem_exato_e_sem_revisado,
        SUM(CASE WHEN f.status_match = 'sem_match' THEN 1 ELSE 0 END)::BIGINT
            AS qtd_sem_match,
        (
            SUM(CASE WHEN f.status_match = 'match_exato' THEN 1 ELSE 0 END)
            + SUM(CASE WHEN f.status_match = 'revisado_sem_exato' THEN 1 ELSE 0 END)
            + SUM(CASE WHEN f.status_match = 'conflito_sem_exato_e_sem_revisado' THEN 1 ELSE 0 END)
            + SUM(CASE WHEN f.status_match = 'sem_match' THEN 1 ELSE 0 END)
        )::BIGINT AS soma_categorias_match,
        CAST(COALESCE(SUM(f.val_tot), 0) AS DECIMAL(16, 2)) AS val_tot_rejeitado,
        CAST(
            COALESCE(SUM(CASE WHEN f.status_match = 'match_exato' THEN f.val_tot ELSE 0 END), 0)
            AS DECIMAL(16, 2)
        ) AS val_tot_match_exato,
        CAST(
            COALESCE(SUM(CASE WHEN f.status_match <> 'match_exato' THEN f.val_tot ELSE 0 END), 0)
            AS DECIMAL(16, 2)
        ) AS val_tot_sem_match_exato,
        CAST(
            COALESCE(
                SUM(
                    CASE
                        WHEN f.status_match <> 'match_exato' AND f.dentro_prazo_estimado
                        THEN f.val_tot ELSE 0
                    END
                ),
                0
            ) AS DECIMAL(16, 2)
        ) AS val_tot_sem_match_exato_no_prazo,
        CAST(
            COALESCE(
                SUM(
                    CASE
                        WHEN f.status_match <> 'match_exato' AND NOT f.dentro_prazo_estimado
                        THEN f.val_tot ELSE 0
                    END
                ),
                0
            ) AS DECIMAL(16, 2)
        ) AS val_tot_sem_match_exato_vencido,
        CAST(
            COALESCE(
                SUM(CASE WHEN f.status_match = 'revisado_sem_exato' THEN f.val_tot ELSE 0 END),
                0
            ) AS DECIMAL(16, 2)
        ) AS val_tot_match_revisado,
        CAST(
            COALESCE(
                SUM(
                    CASE
                        WHEN f.status_match = 'conflito_sem_exato_e_sem_revisado'
                        THEN f.val_tot ELSE 0
                    END
                ),
                0
            ) AS DECIMAL(16, 2)
        ) AS val_tot_conflito_cnes,
        CAST(
            COALESCE(SUM(CASE WHEN f.status_match = 'sem_match' THEN f.val_tot ELSE 0 END), 0)
            AS DECIMAL(16, 2)
        ) AS val_tot_sem_match,
        (SELECT COUNT(*)::BIGINT FROM q) AS qtd_fila_operacional,
        (
            SELECT CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)) FROM q
        ) AS val_tot_fila_operacional,
        {_sql_literal(REGRA_PRECEDENCIA_MATCH)} AS regra_precedencia,
        {_sql_literal(REGRA_FILA_OPERACIONAL)} AS regra_fila_operacional,
        {_sql_literal(AVISO_IMPACTO_FINANCEIRO)} AS aviso_impacto_financeiro
    FROM f
    """


def _validate_gold_integrity(
    con: duckdb.DuckDBPyConnection,
    *,
    fact_parquet: Path,
    queue_parquet: Path,
    silver_rj_count: int,
    silver_rj_val_tot: Decimal,
) -> dict[str, Any]:
    """Executa bateria de validações obrigatórias da Gold; dispara GoldValidationError se falhar."""
    src_f = _sql_literal(str(fact_parquet))
    src_q = _sql_literal(str(queue_parquet))
    min_rest = -FILA_VENCIDO_RECENTE_MAX_MESES

    row = con.execute(
        f"""
        SELECT
            COUNT(*)::BIGINT AS total_fato,
            COUNT(DISTINCT evento_rj_key)::BIGINT AS distinct_fato,
            COALESCE(SUM(val_tot), 0) AS sum_val_fato,
            SUM(CASE WHEN status_match = 'match_exato' THEN 1 ELSE 0 END)::BIGINT AS c_exato,
            SUM(CASE WHEN status_match = 'revisado_sem_exato' THEN 1 ELSE 0 END)::BIGINT AS c_rev,
            SUM(
                CASE WHEN status_match = 'conflito_sem_exato_e_sem_revisado' THEN 1 ELSE 0 END
            )::BIGINT AS c_conf,
            SUM(CASE WHEN status_match = 'sem_match' THEN 1 ELSE 0 END)::BIGINT AS c_sem,
            COALESCE(SUM(CASE WHEN status_match = 'match_exato' THEN val_tot ELSE 0 END), 0)
                AS v_exato,
            COALESCE(SUM(CASE WHEN status_match <> 'match_exato' THEN val_tot ELSE 0 END), 0)
                AS v_sem_exato,
            COALESCE(
                SUM(
                    CASE
                        WHEN status_match <> 'match_exato' AND dentro_prazo_estimado
                        THEN val_tot ELSE 0
                    END
                ),
                0
            ) AS v_sem_exato_prazo,
            COALESCE(
                SUM(
                    CASE
                        WHEN status_match <> 'match_exato' AND NOT dentro_prazo_estimado
                        THEN val_tot ELSE 0
                    END
                ),
                0
            ) AS v_sem_exato_venc,
            COALESCE(SUM(CASE WHEN status_match = 'revisado_sem_exato' THEN val_tot ELSE 0 END), 0)
                AS v_rev,
            COALESCE(
                SUM(
                    CASE
                        WHEN status_match = 'conflito_sem_exato_e_sem_revisado'
                        THEN val_tot ELSE 0
                    END
                ),
                0
            ) AS v_conf,
            COALESCE(SUM(CASE WHEN status_match = 'sem_match' THEN val_tot ELSE 0 END), 0)
                AS v_sem,
            SUM(
                CASE
                    WHEN status_match = 'match_exato' AND comp_primeiro_rd_exato <= competencia_rj
                    THEN 1 ELSE 0
                END
            )::BIGINT AS violacoes_exato_nao_posterior,
            SUM(
                CASE WHEN reapareceu_aprovada AND status_match <> 'match_exato' THEN 1 ELSE 0 END
            )::BIGINT AS violacoes_revisado_ou_conflito_em_recuperado,
            SUM(
                CASE WHEN status_match = 'match_exato' AND NOT reapareceu_aprovada THEN 1 ELSE 0 END
            )::BIGINT AS violacoes_exato_nao_marcado
        FROM read_parquet({src_f}, hive_partitioning=false)
        """
    ).fetchone()

    total_fato = int(row[0])
    distinct_fato = int(row[1])
    sum_val_fato = _to_decimal_money(row[2])
    c_exato, c_rev, c_conf, c_sem = int(row[3]), int(row[4]), int(row[5]), int(row[6])
    v_exato = _to_decimal_money(row[7])
    v_sem_exato = _to_decimal_money(row[8])
    v_sem_exato_prazo = _to_decimal_money(row[9])
    v_sem_exato_venc = _to_decimal_money(row[10])
    v_rev = _to_decimal_money(row[11])
    v_conf = _to_decimal_money(row[12])
    v_sem = _to_decimal_money(row[13])
    viol_posterior = int(row[14])
    viol_rev_metrica = int(row[15])
    viol_exato_flag = int(row[16])

    q_row = con.execute(
        f"""
        SELECT
            COUNT(*)::BIGINT AS total_fila,
            COUNT(DISTINCT conta_key)::BIGINT AS distinct_fila,
            SUM(CASE WHEN status_match = 'match_exato' THEN 1 ELSE 0 END)::BIGINT AS fila_com_exato,
            SUM(
                CASE
                    WHEN competencias_restantes IS NULL OR competencias_restantes < {min_rest}
                    THEN 1 ELSE 0
                END
            )::BIGINT AS fila_fora_corte_prazo
        FROM read_parquet({src_q}, hive_partitioning=false)
        """
    ).fetchone()
    total_fila = int(q_row[0])
    distinct_fila = int(q_row[1])
    fila_com_exato = int(q_row[2])
    fila_fora_corte = int(q_row[3])

    checks = {
        "fato_fecha_contagem_silver_rj": total_fato == silver_rj_count,
        "fato_fecha_val_tot_silver_rj": sum_val_fato == silver_rj_val_tot,
        "zero_duplicatas_fato": total_fato == distinct_fato,
        "fechamento_contagem_status_match": total_fato == (c_exato + c_rev + c_conf + c_sem),
        "fechamento_valor_exato_mais_sem_exato": sum_val_fato == (v_exato + v_sem_exato),
        "fechamento_valor_prazo_mais_vencido": v_sem_exato
        == (v_sem_exato_prazo + v_sem_exato_venc),
        "fechamento_valor_quatro_categorias": sum_val_fato == (v_exato + v_rev + v_conf + v_sem),
        "match_exato_estritamente_posterior": viol_posterior == 0,
        "revisado_e_conflito_fora_metrica_principal": (
            viol_rev_metrica == 0 and viol_exato_flag == 0
        ),
        "zero_duplicatas_conta_fila": total_fila == distinct_fila,
        "fila_sem_match_exato": fila_com_exato == 0,
        "fila_respeita_corte_prazo_ou_vencido_recente": fila_fora_corte == 0,
    }

    failed = [name for name, ok in checks.items() if not ok]
    if failed:
        raise GoldValidationError(
            f"Falha em validações críticas da camada Gold: {', '.join(failed)}."
        )
    return checks


def _collect_gold_summary_metrics(
    con: duckdb.DuckDBPyConnection,
    *,
    fact_parquet: Path,
    queue_parquet: Path,
    audit_rev_parquet: Path,
    resumo_comp_parquet: Path,
    faixa_prazo_parquet: Path,
    silver_rj_count: int,
    silver_rj_val_tot: Decimal,
) -> dict[str, Any]:
    src_f = _sql_literal(str(fact_parquet))
    src_q = _sql_literal(str(queue_parquet))
    src_rev = _sql_literal(str(audit_rev_parquet))
    src_comp = _sql_literal(str(resumo_comp_parquet))
    src_faixa = _sql_literal(str(faixa_prazo_parquet))

    tot = con.execute(
        f"""
        SELECT
            COUNT(*)::BIGINT,
            COUNT(DISTINCT conta_key)::BIGINT,
            SUM(CASE WHEN status_match = 'match_exato' THEN 1 ELSE 0 END)::BIGINT,
            SUM(CASE WHEN status_match = 'revisado_sem_exato' THEN 1 ELSE 0 END)::BIGINT,
            SUM(
                CASE WHEN status_match = 'conflito_sem_exato_e_sem_revisado' THEN 1 ELSE 0 END
            )::BIGINT,
            SUM(CASE WHEN status_match = 'sem_match' THEN 1 ELSE 0 END)::BIGINT,
            SUM(CASE WHEN status_match <> 'match_exato' THEN 1 ELSE 0 END)::BIGINT,
            SUM(
                CASE WHEN status_match <> 'match_exato' AND dentro_prazo_estimado THEN 1 ELSE 0 END
            )::BIGINT,
            SUM(
                CASE
                    WHEN status_match <> 'match_exato' AND NOT dentro_prazo_estimado
                    THEN 1 ELSE 0
                END
            )::BIGINT,
            SUM(CASE WHEN qtd_matches_rd_exato > 1 THEN 1 ELSE 0 END)::BIGINT,
            SUM(CASE WHEN flag_aprovada_em_rd_anterior THEN 1 ELSE 0 END)::BIGINT,
            COALESCE(SUM(val_tot), 0),
            COALESCE(SUM(CASE WHEN status_match = 'match_exato' THEN val_tot ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN status_match <> 'match_exato' THEN val_tot ELSE 0 END), 0),
            COALESCE(
                SUM(
                    CASE
                        WHEN status_match <> 'match_exato' AND dentro_prazo_estimado
                        THEN val_tot ELSE 0
                    END
                ),
                0
            ),
            COALESCE(
                SUM(
                    CASE
                        WHEN status_match <> 'match_exato' AND NOT dentro_prazo_estimado
                        THEN val_tot ELSE 0
                    END
                ),
                0
            ),
            COALESCE(SUM(CASE WHEN status_match = 'revisado_sem_exato' THEN val_tot ELSE 0 END), 0),
            COALESCE(
                SUM(
                    CASE
                        WHEN status_match = 'conflito_sem_exato_e_sem_revisado'
                        THEN val_tot ELSE 0
                    END
                ),
                0
            ),
            COALESCE(SUM(CASE WHEN status_match = 'sem_match' THEN val_tot ELSE 0 END), 0)
        FROM read_parquet({src_f}, hive_partitioning=false)
        """
    ).fetchone()

    contas_unicas = con.execute(
        f"""
        SELECT
            COUNT(*)::BIGINT,
            SUM(CASE WHEN conta_teve_match_exato_na_janela THEN 1 ELSE 0 END)::BIGINT,
            SUM(CASE WHEN NOT conta_teve_match_exato_na_janela THEN 1 ELSE 0 END)::BIGINT,
            SUM(
                CASE
                    WHEN NOT conta_teve_match_exato_na_janela AND dentro_prazo_estimado
                    THEN 1 ELSE 0
                END
            )::BIGINT,
            SUM(
                CASE
                    WHEN NOT conta_teve_match_exato_na_janela AND NOT dentro_prazo_estimado
                    THEN 1 ELSE 0
                END
            )::BIGINT,
            COALESCE(SUM(val_tot), 0),
            COALESCE(SUM(CASE WHEN conta_teve_match_exato_na_janela THEN val_tot ELSE 0 END), 0),
            COALESCE(
                SUM(CASE WHEN NOT conta_teve_match_exato_na_janela THEN val_tot ELSE 0 END),
                0
            ),
            COALESCE(
                SUM(
                    CASE
                        WHEN NOT conta_teve_match_exato_na_janela AND dentro_prazo_estimado
                        THEN val_tot ELSE 0
                    END
                ),
                0
            ),
            COALESCE(
                SUM(
                    CASE
                        WHEN NOT conta_teve_match_exato_na_janela AND NOT dentro_prazo_estimado
                        THEN val_tot ELSE 0
                    END
                ),
                0
            )
        FROM read_parquet({src_f}, hive_partitioning=false)
        WHERE eh_ultima_comp_rj_conta = TRUE
        """
    ).fetchone()

    fila_stats = con.execute(
        f"""
        SELECT
            COUNT(*)::BIGINT,
            COALESCE(SUM(val_tot), 0),
            SUM(CASE WHEN dentro_prazo_estimado THEN 1 ELSE 0 END)::BIGINT,
            COALESCE(SUM(CASE WHEN dentro_prazo_estimado THEN val_tot ELSE 0 END), 0),
            SUM(CASE WHEN NOT dentro_prazo_estimado THEN 1 ELSE 0 END)::BIGINT,
            COALESCE(SUM(CASE WHEN NOT dentro_prazo_estimado THEN val_tot ELSE 0 END), 0),
            SUM(CASE WHEN flag_aprovada_em_rd_anterior THEN 1 ELSE 0 END)::BIGINT,
            COALESCE(SUM(CASE WHEN flag_aprovada_em_rd_anterior THEN val_tot ELSE 0 END), 0)
        FROM read_parquet({src_q}, hive_partitioning=false)
        """
    ).fetchone()

    coortes_rows = con.execute(
        f"""
        SELECT
            competencia_rj_iso,
            competencias_futuras_observadas,
            nivel_censura_direita,
            qtd_rj_total,
            qtd_match_exato,
            qtd_revisado_sem_exato,
            qtd_conflito_cnes,
            qtd_sem_match,
            taxa_recuperacao_exata_pct,
            val_tot_rejeitado,
            val_tot_match_exato,
            val_tot_sem_match_exato,
            val_tot_sem_match_exato_no_prazo,
            val_tot_sem_match_exato_vencido,
            val_tot_match_revisado,
            aviso_censura_direita
        FROM read_parquet({src_comp}, hive_partitioning=false)
        ORDER BY competencia_rj ASC
        """
    ).fetchall()
    coortes = [
        {
            "competencia_rj_iso": r[0],
            "competencias_futuras_observadas": int(r[1]),
            "nivel_censura_direita": r[2],
            "qtd_rj_total": int(r[3]),
            "qtd_match_exato": int(r[4]),
            "qtd_revisado_sem_exato": int(r[5]),
            "qtd_conflito_cnes": int(r[6]),
            "qtd_sem_match": int(r[7]),
            "taxa_recuperacao_exata_pct": float(r[8]) if r[8] is not None else 0.0,
            "val_tot_rejeitado": _to_float_money(r[9]),
            "val_tot_match_exato": _to_float_money(r[10]),
            "val_tot_sem_match_exato": _to_float_money(r[11]),
            "val_tot_sem_match_exato_no_prazo": _to_float_money(r[12]),
            "val_tot_sem_match_exato_vencido": _to_float_money(r[13]),
            "val_tot_match_revisado": _to_float_money(r[14]),
            "aviso_censura_direita": r[15],
        }
        for r in coortes_rows
    ]

    faixas_rows = con.execute(
        f"""
        SELECT
            faixa_prazo,
            dentro_prazo_estimado,
            qtd_rj_total,
            qtd_match_exato,
            qtd_sem_match_exato,
            val_tot_rejeitado,
            val_tot_sem_match_exato
        FROM read_parquet({src_faixa}, hive_partitioning=false)
        ORDER BY ordem_faixa ASC
        """
    ).fetchall()
    faixas = [
        {
            "faixa_prazo": r[0],
            "dentro_prazo_estimado": bool(r[1]),
            "qtd_rj_total": int(r[2]),
            "qtd_match_exato": int(r[3]),
            "qtd_sem_match_exato": int(r[4]),
            "val_tot_rejeitado": _to_float_money(r[5]),
            "val_tot_sem_match_exato": _to_float_money(r[6]),
        }
        for r in faixas_rows
    ]

    rev_rows = con.execute(
        f"""
        SELECT
            aih_cnes_hash_auditoria,
            competencia_rj_iso,
            comp_rd_iso,
            cnes,
            cnes_nome_fantasia,
            er_erro_principal_codigo,
            er_erro_principal_desc,
            CAST(dt_saida_rj AS VARCHAR),
            CAST(dt_saida_rd AS VARCHAR),
            diff_dias_dt_saida_revisado,
            val_tot_rj,
            val_tot_rd,
            diff_val_tot_revisado,
            mesmo_procedimento
        FROM read_parquet({src_rev}, hive_partitioning=false)
        ORDER BY competencia_rj_iso ASC, aih_cnes_hash_auditoria ASC
        LIMIT 25
        """
    ).fetchall()
    amostra_revisado = [
        {
            "aih_cnes_hash_auditoria": r[0],
            "competencia_rj_iso": r[1],
            "comp_rd_iso": r[2],
            "cnes": r[3],
            "cnes_nome_fantasia": r[4],
            "er_erro_principal_codigo": r[5],
            "er_erro_principal_desc": r[6],
            "dt_saida_rj": r[7],
            "dt_saida_rd": r[8],
            "diff_dias_dt_saida": int(r[9]) if r[9] is not None else None,
            "val_tot_rj": _to_float_money(r[10]),
            "val_tot_rd": _to_float_money(r[11]),
            "diff_val_tot": _to_float_money(r[12]),
            "mesmo_procedimento": bool(r[13]) if r[13] is not None else None,
        }
        for r in rev_rows
    ]

    return {
        "reconciliacao_silver_gold": {
            "silver_rj_linhas": silver_rj_count,
            "gold_fato_linhas": int(tot[0]),
            "contas_unicas_rj": int(tot[1]),
            "silver_rj_val_tot": _to_float_money(silver_rj_val_tot),
            "gold_fato_val_tot": _to_float_money(tot[11]),
            "match_exato": int(tot[2]),
            "revisado_sem_exato": int(tot[3]),
            "conflito_sem_exato_e_sem_revisado": int(tot[4]),
            "sem_match": int(tot[5]),
            "soma_categorias": int(tot[2]) + int(tot[3]) + int(tot[4]) + int(tot[5]),
            "match_exato_multiplos_rd": int(tot[9]),
            "linhas_com_rd_anterior_a_rj_040006": int(tot[10]),
            "regra_precedencia": REGRA_PRECEDENCIA_MATCH,
        },
        "valores_separados_eventos_rj": {
            "val_tot_rejeitado": _to_float_money(tot[11]),
            "val_tot_match_exato": _to_float_money(tot[12]),
            "val_tot_sem_match_exato": _to_float_money(tot[13]),
            "val_tot_sem_match_exato_no_prazo": _to_float_money(tot[14]),
            "val_tot_sem_match_exato_vencido": _to_float_money(tot[15]),
            "val_tot_match_revisado_isolado": _to_float_money(tot[16]),
            "val_tot_conflito_cnes_isolado": _to_float_money(tot[17]),
            "val_tot_sem_match": _to_float_money(tot[18]),
            "aviso_impacto_financeiro": AVISO_IMPACTO_FINANCEIRO,
            "aviso_sem_match": AVISO_SEM_MATCH,
        },
        "visao_contas_unicas_deduplicadas": {
            "contas_unicas_rj": int(contas_unicas[0]),
            "contas_com_match_exato": int(contas_unicas[1]),
            "contas_sem_match_exato": int(contas_unicas[2]),
            "contas_sem_match_exato_no_prazo": int(contas_unicas[3]),
            "contas_sem_match_exato_vencido": int(contas_unicas[4]),
            "val_tot_rejeitado_contas_unicas": _to_float_money(contas_unicas[5]),
            "val_tot_match_exato_contas_unicas": _to_float_money(contas_unicas[6]),
            "val_tot_sem_match_exato_contas_unicas": _to_float_money(contas_unicas[7]),
            "val_tot_sem_match_exato_no_prazo_contas_unicas": _to_float_money(contas_unicas[8]),
            "val_tot_sem_match_exato_vencido_contas_unicas": _to_float_money(contas_unicas[9]),
        },
        "fila_operacional_resumo": {
            "qtd_contas_fila": int(fila_stats[0]),
            "val_tot_fila": _to_float_money(fila_stats[1]),
            "qtd_dentro_prazo": int(fila_stats[2]),
            "val_tot_dentro_prazo": _to_float_money(fila_stats[3]),
            "qtd_vencido_recente_1_comp": int(fila_stats[4]),
            "val_tot_vencido_recente_1_comp": _to_float_money(fila_stats[5]),
            "qtd_alerta_aprovada_rd_anterior": int(fila_stats[6]),
            "val_tot_alerta_aprovada_rd_anterior": _to_float_money(fila_stats[7]),
            "regra_fila_operacional": REGRA_FILA_OPERACIONAL,
            "aviso_prazo_federal": AVISO_PRAZO_FEDERAL,
        },
        "coortes_por_competencia": coortes,
        "distribuicao_faixa_prazo": faixas,
        "amostra_anonimizada_match_revisado": amostra_revisado,
    }


def run_gold_pipeline(
    settings: Settings,
    *,
    competencias: list[str] | None = None,
    gold_regra_versao: str = GOLD_RULE_VERSION,
) -> dict[str, Any]:
    """Executa camada Gold completa (fato ciclo RJ->RD, fila operacional e marts agregados)."""
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    uf = settings.uf
    comp_ref = parse_competence(settings.competencia_referencia)
    comp_ref_iso = format_competence(comp_ref)
    target_comps = [parse_competence(c) for c in competencias] if competencias else None

    rj_records = store.list_active_silver_transformations(
        uf, entidade="stg_sih_rj", competencias=target_comps
    )
    # Para RD carregamos todas as competências ativas da UF (para nunca truncar janela posterior)
    rd_records = store.list_active_silver_transformations(uf, entidade="stg_sih_rd")

    if not rj_records:
        raise RuntimeError(
            f"Nenhuma partição Silver ativa de stg_sih_rj encontrada para UF={uf}. "
            "Execute `datx-aih-fila stage` antes da camada Gold."
        )
    if not rd_records:
        raise RuntimeError(
            f"Nenhuma partição Silver ativa de stg_sih_rd encontrada para UF={uf}. "
            "Execute `datx-aih-fila stage` antes da camada Gold."
        )

    rj_paths = [str(r["caminho_parquet"]) for r in rj_records]
    rd_paths = [str(r["caminho_parquet"]) for r in rd_records]
    rj_comps = sorted({str(r["competencia"]) for r in rj_records})
    rd_comps = sorted({str(r["competencia"]) for r in rd_records})
    ultima_comp_rd = max(rd_comps)

    # Verifica existência física dos Parquets Silver
    for path_str in rj_paths + rd_paths:
        if not Path(path_str).exists():
            raise FileNotFoundError(f"Parquet Silver ativo ausente em disco: {path_str}")

    fp_parts = [
        f"uf={uf}",
        f"ref={comp_ref}",
        f"regra={gold_regra_versao}",
        f"fila_venc_rec={FILA_VENCIDO_RECENTE_MAX_MESES}",
    ]
    fp_parts.extend(
        f"RJ:{r['competencia']}:{r['parquet_sha256']}"
        for r in sorted(rj_records, key=lambda x: str(x["competencia"]))
    )
    fp_parts.extend(
        f"RD:{r['competencia']}:{r['parquet_sha256']}"
        for r in sorted(rd_records, key=lambda x: str(x["competencia"]))
    )
    input_fp = _fingerprint_parts(fp_parts)

    run_id = store.start_run(
        etapa="gold",
        uf=uf,
        competencia_referencia=comp_ref_iso,
        competencias=rj_comps,
    )

    entity_results: list[GoldEntityResult] = []
    errors: list[dict[str, Any]] = []
    con = duckdb.connect()
    try:
        # Totais de referência diretamente da Silver RJ (denominador imutável)
        silver_tot = con.execute(
            f"SELECT COUNT(*)::BIGINT, COALESCE(SUM(val_tot), 0) "
            f"FROM read_parquet({_sql_file_list(rj_paths)}, "
            f"hive_partitioning=false, union_by_name=true)"
        ).fetchone()
        silver_rj_count = int(silver_tot[0])
        silver_rj_val_tot = _to_decimal_money(silver_tot[1])

        # 1) Fato ciclo de vida RJ -> RD
        store.update_run_progress(
            run_id, progresso_pct=10, etapa_atual="gold:fct_aih_rejeitada_ciclo"
        )
        fact_res = _materialize_gold_entity(
            con,
            store=store,
            settings=settings,
            entidade="fct_aih_rejeitada_ciclo",
            escopo_saida="interno_gold",
            uf=uf,
            comp_ref=comp_ref,
            input_fp=input_fp,
            regra_versao=gold_regra_versao,
            select_sql=_build_fact_sql(
                rj_paths=rj_paths,
                rd_paths=rd_paths,
                comp_ref=comp_ref,
                ultima_comp_rd=ultima_comp_rd,
                regra_versao=gold_regra_versao,
            ),
        )
        entity_results.append(fact_res)
        fact_parquet = Path(fact_res.caminho_parquet)

        # 2) Fila operacional priorizada
        store.update_run_progress(
            run_id,
            progresso_pct=25,
            etapa_atual="gold:mart_fila_operacional",
            arquivos_processados=len(entity_results),
        )
        queue_res = _materialize_gold_entity(
            con,
            store=store,
            settings=settings,
            entidade="mart_fila_operacional",
            escopo_saida="operacional",
            uf=uf,
            comp_ref=comp_ref,
            input_fp=input_fp,
            regra_versao=gold_regra_versao,
            select_sql=_build_queue_sql(fact_parquet),
        )
        entity_results.append(queue_res)
        queue_parquet = Path(queue_res.caminho_parquet)

        # 3) Validações críticas de integridade e reconciliação antes dos demais marts
        store.update_run_progress(
            run_id,
            progresso_pct=35,
            etapa_atual="gold:validacoes_reconciliacao",
            arquivos_processados=len(entity_results),
        )
        validation_checks = _validate_gold_integrity(
            con,
            fact_parquet=fact_parquet,
            queue_parquet=queue_parquet,
            silver_rj_count=silver_rj_count,
            silver_rj_val_tot=silver_rj_val_tot,
        )

        # 4) Demais marts operacionais e públicos agregados
        marts_plan: list[tuple[str, str, str]] = [
            (
                "mart_auditoria_match_revisado",
                "operacional",
                _build_revisado_audit_sql(fact_parquet),
            ),
            (
                "mart_resumo_competencia",
                "publico",
                _build_resumo_competencia_sql(fact_parquet),
            ),
            (
                "mart_agregado_hospital",
                "publico",
                _build_agregado_hospital_sql(fact_parquet),
            ),
            (
                "mart_agregado_municipio",
                "publico",
                _build_agregado_municipio_sql(fact_parquet),
            ),
            (
                "mart_agregado_procedimento",
                "publico",
                _build_agregado_procedimento_sql(fact_parquet),
            ),
            (
                "mart_agregado_erro",
                "publico",
                _build_agregado_erro_sql(fact_parquet),
            ),
            (
                "mart_agregado_faixa_prazo",
                "publico",
                _build_agregado_faixa_prazo_sql(fact_parquet),
            ),
            (
                "mart_qualidade_cruzamento",
                "publico",
                _build_qualidade_cruzamento_sql(
                    fact_parquet, queue_parquet, silver_rj_count, silver_rj_val_tot
                ),
            ),
        ]

        mart_paths: dict[str, Path] = {}
        for idx, (entidade, escopo, sql) in enumerate(marts_plan, start=1):
            pct = 40 + int((idx / len(marts_plan)) * 50)
            store.update_run_progress(
                run_id,
                progresso_pct=pct,
                etapa_atual=f"gold:{entidade}",
                arquivos_processados=len(entity_results),
            )
            res = _materialize_gold_entity(
                con,
                store=store,
                settings=settings,
                entidade=entidade,
                escopo_saida=escopo,
                uf=uf,
                comp_ref=comp_ref,
                input_fp=input_fp,
                regra_versao=gold_regra_versao,
                select_sql=sql,
            )
            entity_results.append(res)
            mart_paths[entidade] = Path(res.caminho_parquet)

        # 5) Coleta resumo consolidado Gold
        store.update_run_progress(
            run_id,
            progresso_pct=95,
            etapa_atual="gold:resumo_qualidade",
            arquivos_processados=len(entity_results),
        )
        metrics = _collect_gold_summary_metrics(
            con,
            fact_parquet=fact_parquet,
            queue_parquet=queue_parquet,
            audit_rev_parquet=mart_paths["mart_auditoria_match_revisado"],
            resumo_comp_parquet=mart_paths["mart_resumo_competencia"],
            faixa_prazo_parquet=mart_paths["mart_agregado_faixa_prazo"],
            silver_rj_count=silver_rj_count,
            silver_rj_val_tot=silver_rj_val_tot,
        )

        total_gold_hist, total_gold_active = store.count_gold_rows()
        totais = {
            "entidades_avaliadas": len(entity_results),
            "entidades_geradas": sum(1 for r in entity_results if r.acao == "gerado"),
            "entidades_nova_versao": sum(1 for r in entity_results if r.acao == "nova_versao"),
            "entidades_inalteradas": sum(
                1 for r in entity_results if r.acao == "inalterado_sha256"
            ),
            "com_erro": len(errors),
            "catalogo_gold_total_registros": total_gold_hist,
            "catalogo_gold_ativos": total_gold_active,
        }

        summary: dict[str, Any] = {
            "run_id": run_id,
            "uf": uf,
            "competencia_referencia": comp_ref_iso,
            "ultima_comp_rd_observada": format_competence(ultima_comp_rd),
            "gold_regra_versao": gold_regra_versao,
            "competencias_rj": [format_competence(c) for c in rj_comps],
            "competencias_rd": [format_competence(c) for c in rd_comps],
            "janela_max_meses_observados": diff_months(ultima_comp_rd, min(rj_comps)),
            "status_execucao": "concluido",
            "totais": totais,
            "validacoes": validation_checks,
            "entidades_gold": [r.to_dict() for r in entity_results],
            "erros": errors,
            **metrics,
        }

        summary_path = settings.gold_dir / "gold_quality_summary.json"
        summary_path.parent.mkdir(parents=True, exist_ok=True)
        summary_path.write_text(
            json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
        )

        store.finish_run(
            run_id,
            status="concluido",
            arquivos_processados=len(entity_results),
            resumo={
                **totais,
                "silver_rj_linhas": silver_rj_count,
                "qtd_match_exato": metrics["reconciliacao_silver_gold"]["match_exato"],
                "qtd_revisado_sem_exato": metrics["reconciliacao_silver_gold"][
                    "revisado_sem_exato"
                ],
                "qtd_conflito_cnes": metrics["reconciliacao_silver_gold"][
                    "conflito_sem_exato_e_sem_revisado"
                ],
                "qtd_sem_match": metrics["reconciliacao_silver_gold"]["sem_match"],
                "qtd_fila_operacional": metrics["fila_operacional_resumo"]["qtd_contas_fila"],
            },
        )
        return summary
    except Exception as exc:
        store.finish_run(
            run_id,
            status="erro",
            arquivos_processados=len(entity_results),
            resumo={"entidades_processadas": len(entity_results)},
            erro=str(exc),
        )
        raise
    finally:
        con.close()
