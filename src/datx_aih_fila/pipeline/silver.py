"""Etapa 4 — Camada Silver: padronização, remoção explícita de PII, deduplicação e enriquecimento.

Diretrizes da camada Silver:
    - Construída a partir da Bronze ativa + dimensões auxiliares (CNES, SIGTAP, MOTERRO,
      Municípios e Bloqueios) com fallback gracioso caso auxiliares estejam indisponíveis.
    - Versionada e idempotente por (input_fingerprint_sha256, silver_regra_versao), sem
      sobrescrita silenciosa de versões anteriores.
    - Remoção obrigatória e verificada em tempo de execução de todas as colunas PII,
      demográficas do paciente, documentos de pessoa física e textos livres.
    - Chave `(n_aih, cnes, ident, dt_saida)` validada como única em RJ e RD por competência:
      qualquer duplicata é reportada como erro com contagem exata, nunca descartada silenciosamente.
    - Enriquecimento de RJ com ER via LEFT JOIN preservando 100% do denominador de RJ;
      registros órfãos do ER são marcados (`presente_no_rj = FALSE`) e reportados sem forçar match.
    - NÃO executa cruzamento de recuperação RJ -> RD (isso pertence à Etapa 5 / Gold).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from datx_aih_fila.competence import format_competence, parse_competence
from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256
from datx_aih_fila.pipeline.dimensions import (
    DimensionArtifact,
    build_dim_bloqueio,
    build_dim_cnes,
    build_dim_moterro,
    build_dim_municipios,
    build_dim_sigtap,
)

SILVER_RULE_VERSION = "silver-v1"

# Bloqueio explícito e testado: nenhuma coluna abaixo pode aparecer em qualquer saída Silver
PROHIBITED_PII_COLUMNS: frozenset[str] = frozenset(
    {
        # Dados pessoais e demográficos do paciente (RJ/RD/ER)
        "nasc",
        "cep",
        "munic_res",
        "mun_res",
        "uf_res",
        "sexo",
        "idade",
        "cod_idade",
        "raca_cor",
        "etnia",
        "nacional",
        "instru",
        "num_filhos",
        "contracep1",
        "contracep2",
        "gestrisco",
        "insc_pn",
        "cbor",
        "cnaer",
        "vincprev",
        "homonimo",
        # Documentos de pessoa física
        "cpf_aut",
        "gestor_cpf",
        # Texto livre com risco de conter nomes/CNS/dados pessoais
        "aud_just",
        "sis_just",
        # Dados clínicos acessórios sensíveis desnecessários à fila operacional
        "ind_vdrl",
        "cid_notif",
        "cid_asso",
        "cid_morte",
        "diag_secun",
        "diagsec1",
        "diagsec2",
        "diagsec3",
        "diagsec4",
        "diagsec5",
        "diagsec6",
        "diagsec7",
        "diagsec8",
        "diagsec9",
        "tpdisec1",
        "tpdisec2",
        "tpdisec3",
        "tpdisec4",
        "tpdisec5",
        "tpdisec6",
        "tpdisec7",
        "tpdisec8",
        "tpdisec9",
        "infehosp",
        # Guardas genéricas contra reintrodução de PII
        "nome",
        "nome_paciente",
        "cpf",
        "cns",
        "rg",
        "endereco",
        "logradouro",
        "telefone",
        "email",
    }
)


class PiiPolicyViolationError(RuntimeError):
    """Erro levantado caso alguma coluna proibida (PII/texto livre) tente entrar na Silver."""


class DuplicateKeyError(RuntimeError):
    """Erro levantado quando a chave `(n_aih, cnes, ident, dt_saida)` apresenta duplicatas."""

    def __init__(self, entidade: str, competencia: str, dup_rows: int, dup_groups: int) -> None:
        self.entidade = entidade
        self.competencia = competencia
        self.dup_rows = dup_rows
        self.dup_groups = dup_groups
        super().__init__(
            f"Duplicidade detectada em {entidade} ({competencia}): "
            f"{dup_rows} linha(s) duplicada(s) em {dup_groups} grupo(s) da chave "
            "(n_aih, cnes, ident, dt_saida). Remoção silenciosa proibida."
        )


@dataclass(frozen=True)
class SilverEntityResult:
    """Resultado auditável da materialização de uma partição Silver."""

    entidade: str
    competencia: str
    competencia_iso: str
    input_fingerprint_sha256: str
    silver_regra_versao: str
    caminho_parquet: str | None
    tamanho_parquet_bytes: int
    parquet_sha256: str
    parquet_sha256_resumido: str
    linhas_saida: int
    colunas_saida: int
    duplicatas_chave: int
    duracao_segundos: float
    status: str
    acao: str
    registro_alterado: bool
    mensagem_erro: str | None = None


def assert_no_prohibited_pii(column_names: list[str], context: str = "silver") -> None:
    """Falha explicitamente se qualquer coluna proibida estiver presente no schema Silver."""
    violations = sorted(
        col for col in column_names if col.strip().lower() in PROHIBITED_PII_COLUMNS
    )
    if violations:
        raise PiiPolicyViolationError(
            f"Violação da política anti-PII em '{context}': colunas proibidas detectadas: "
            f"{', '.join(violations)}"
        )


def _slug_rule(regra_versao: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "_", regra_versao).strip("_").lower()


def _fingerprint(parts: list[str]) -> str:
    digest = hashlib.sha256()
    for part in parts:
        digest.update(part.encode("utf-8"))
        digest.update(b"|")
    return digest.hexdigest()


def build_silver_parquet_path(
    silver_dir: Path,
    entidade: str,
    uf: str,
    competencia: str,
    input_fingerprint_sha256: str,
    regra_versao: str,
) -> Path:
    """Gera caminho Parquet versionado imutável para partição Silver."""
    comp = parse_competence(competencia)
    slug = _slug_rule(regra_versao)
    filename = f"data__{input_fingerprint_sha256[:12]}__{slug}.parquet"
    return silver_dir / entidade / f"uf={uf.upper()}" / f"competencia={comp}" / filename


def _sql_clean_code(expr: str, width: int | None = None) -> str:
    base = f"NULLIF(TRIM(CAST({expr} AS VARCHAR)), '')"
    if width is None:
        return base
    return (
        f"CASE WHEN {base} IS NULL THEN NULL "
        f"WHEN regexp_matches({base}, '^[0-9]+$') THEN LPAD({base}, {width}, '0') "
        f"ELSE {base} END"
    )


def _sql_clean_date(expr: str) -> str:
    return f"TRY_STRPTIME(NULLIF(TRIM(CAST({expr} AS VARCHAR)), ''), '%Y%m%d')::DATE"


def _sql_money(expr: str) -> str:
    return f"CAST(TRY_CAST({expr} AS DOUBLE) AS DECIMAL(14, 2))"


def _check_idempotent_reuse(
    *,
    store: MetadataStore,
    entidade: str,
    uf: str,
    comp: str,
    input_fp: str,
    regra_versao: str,
    target_path: Path,
    t0: float,
) -> SilverEntityResult | None:
    active = store.get_active_silver_transformation(entidade, uf, comp)
    if (
        active is not None
        and active["status"] == "ok"
        and active["input_fingerprint_sha256"] == input_fp
        and active["silver_regra_versao"] == regra_versao
        and Path(str(active["caminho_parquet"])) == target_path
        and target_path.exists()
    ):
        local_sha = compute_sha256(target_path)
        if local_sha == active["parquet_sha256"]:
            schema = pq.read_schema(target_path)
            assert_no_prohibited_pii(list(schema.names), context=f"{entidade}:{comp}")
            return SilverEntityResult(
                entidade=entidade,
                competencia=comp,
                competencia_iso=format_competence(comp),
                input_fingerprint_sha256=input_fp,
                silver_regra_versao=regra_versao,
                caminho_parquet=str(target_path),
                tamanho_parquet_bytes=target_path.stat().st_size,
                parquet_sha256=local_sha,
                parquet_sha256_resumido=local_sha[:12],
                linhas_saida=int(active["linhas_saida"]),
                colunas_saida=int(active["colunas_saida"]),
                duplicatas_chave=int(active["duplicatas_chave"]),
                duracao_segundos=round(time.perf_counter() - t0, 4),
                status="ok",
                acao="inalterado_sha256",
                registro_alterado=False,
            )
    return None


def _write_duckdb_query_to_versioned_parquet(
    *,
    con: duckdb.DuckDBPyConnection,
    sql: str,
    params: list[Any],
    target_path: Path,
    entidade: str,
    comp: str,
    check_unique_key: bool,
    expected_row_count: int | None = None,
) -> tuple[int, int, int, str, int]:
    """Materializa consulta DuckDB em Parquet validando PII, unicidade de chave e contagem."""
    con.execute(f"CREATE OR REPLACE TEMP TABLE _silver_stage AS {sql}", params)

    cols_info = con.execute("DESCRIBE _silver_stage").fetchall()
    col_names = [row[0] for row in cols_info]
    assert_no_prohibited_pii(col_names, context=f"{entidade}:{comp}")

    row_count = int(con.execute("SELECT COUNT(*) FROM _silver_stage").fetchone()[0])
    if expected_row_count is not None and row_count != expected_row_count:
        raise RuntimeError(
            f"Denominador alterado em {entidade} ({comp}): "
            f"esperado={expected_row_count}, obtido={row_count}."
        )

    dup_rows = 0
    if check_unique_key:
        distinct_keys, dup_groups = con.execute(
            """
            SELECT
                COUNT(DISTINCT conta_key) AS distinct_keys,
                (
                    SELECT COUNT(*) FROM (
                        SELECT conta_key FROM _silver_stage
                        GROUP BY conta_key HAVING COUNT(*) > 1
                    )
                ) AS dup_groups
            FROM _silver_stage
            """
        ).fetchone()
        dup_rows = row_count - int(distinct_keys)
        if dup_rows > 0:
            raise DuplicateKeyError(entidade, comp, dup_rows, int(dup_groups))

    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(".parquet.tmp")
    try:
        con.execute(
            f"COPY _silver_stage TO '{tmp_path.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        pq_sha = compute_sha256(tmp_path)
        pq_size = tmp_path.stat().st_size
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)

    return row_count, len(col_names), dup_rows, pq_sha, pq_size


def _transform_er_competence(
    *,
    settings: Settings,
    store: MetadataStore,
    comp: str,
    bronze_er: dict[str, Any],
    bronze_rj: dict[str, Any] | None,
    dim_moterro: DimensionArtifact,
    regra_versao: str,
) -> SilverEntityResult:
    t0 = time.perf_counter()
    uf = settings.uf.upper()
    er_path = str(bronze_er["caminho_parquet"])
    rj_path = str(bronze_rj["caminho_parquet"]) if bronze_rj else None
    input_fp = _fingerprint(
        [
            "stg_sih_er",
            regra_versao,
            str(bronze_er["parquet_sha256"]),
            str(bronze_er["conversor_versao"]),
            str(bronze_rj["parquet_sha256"]) if bronze_rj else "SEM_RJ",
            dim_moterro.parquet_sha256,
        ]
    )
    target_path = build_silver_parquet_path(
        settings.silver_dir, "stg_sih_er", uf, comp, input_fp, regra_versao
    )

    try:
        reused = _check_idempotent_reuse(
            store=store,
            entidade="stg_sih_er",
            uf=uf,
            comp=comp,
            input_fp=input_fp,
            regra_versao=regra_versao,
            target_path=target_path,
            t0=t0,
        )
        if reused is not None:
            return reused

        con = duckdb.connect()
        try:
            rj_cte = (
                f"""
                rj_keys AS (
                    SELECT DISTINCT
                        {_sql_clean_code("N_AIH", 13)} AS n_aih,
                        {_sql_clean_code("CNES", 7)} AS cnes,
                        NULLIF(TRIM(CAST(DT_SAIDA AS VARCHAR)), '') AS dt_saida_str
                    FROM read_parquet(?)
                ),
                """
                if rj_path
                else """
                rj_keys AS (
                    SELECT CAST(NULL AS VARCHAR) AS n_aih,
                           CAST(NULL AS VARCHAR) AS cnes,
                           CAST(NULL AS VARCHAR) AS dt_saida_str
                    WHERE FALSE
                ),
                """
            )
            sql = f"""
            WITH {rj_cte}
            er_norm AS (
                SELECT
                    ?::VARCHAR AS uf,
                    ?::VARCHAR AS competencia,
                    ?::VARCHAR AS competencia_iso,
                    TRY_CAST(ANO AS INTEGER) AS ano_cmpt,
                    TRY_CAST(MES AS INTEGER) AS mes_cmpt,
                    {_sql_clean_code("AIH", 13)} AS n_aih,
                    {_sql_clean_code("CNES", 7)} AS cnes,
                    {_sql_clean_date("DT_INTER")} AS dt_inter,
                    {_sql_clean_date("DT_SAIDA")} AS dt_saida,
                    NULLIF(TRIM(CAST(DT_SAIDA AS VARCHAR)), '') AS dt_saida_str,
                    {_sql_clean_code("MUN_MOV", 6)} AS munic_mov,
                    {_sql_clean_code("UF_ZI", 6)} AS uf_zi,
                    {_sql_clean_code("CO_ERRO", 6)} AS co_erro,
                    TRY_CAST(SEQUENCIA AS INTEGER) AS sequencia,
                    NULLIF(TRIM(CAST(REMESSA AS VARCHAR)), '') AS remessa
                FROM read_parquet(?)
            ),
            moterro AS (
                SELECT co_erro, co_erro_desc FROM read_parquet(?)
            )
            SELECT
                e.uf,
                e.competencia,
                e.competencia_iso,
                e.ano_cmpt,
                e.mes_cmpt,
                e.n_aih,
                e.cnes,
                e.dt_inter,
                e.dt_saida,
                e.dt_saida_str,
                e.munic_mov,
                e.uf_zi,
                e.co_erro,
                m.co_erro_desc,
                (e.co_erro IS NOT NULL AND m.co_erro_desc IS NULL) AS flag_erro_desc_sem_match,
                (r.n_aih IS NOT NULL) AS presente_no_rj,
                e.sequencia,
                e.remessa,
                ?::VARCHAR AS bronze_parquet_sha256,
                ?::VARCHAR AS silver_regra_versao
            FROM er_norm e
            LEFT JOIN moterro m ON e.co_erro = m.co_erro
            LEFT JOIN rj_keys r
              ON e.n_aih = r.n_aih
             AND e.cnes = r.cnes
             AND e.dt_saida_str = r.dt_saida_str
            """
            params: list[Any] = []
            if rj_path:
                params.append(rj_path)
            params.extend(
                [
                    uf,
                    comp,
                    format_competence(comp),
                    er_path,
                    str(dim_moterro.caminho_parquet),
                    str(bronze_er["parquet_sha256"]),
                    regra_versao,
                ]
            )
            rows, cols, dups, pq_sha, pq_size = _write_duckdb_query_to_versioned_parquet(
                con=con,
                sql=sql,
                params=params,
                target_path=target_path,
                entidade="stg_sih_er",
                comp=comp,
                check_unique_key=False,
                expected_row_count=int(bronze_er["linhas_convertidas"]),
            )
        finally:
            con.close()

        active = store.get_active_silver_transformation("stg_sih_er", uf, comp)
        had_prev = active is not None and active["status"] == "ok"
        elapsed = round(time.perf_counter() - t0, 4)
        _, changed = store.record_silver_transformation(
            entidade="stg_sih_er",
            uf=uf,
            competencia=comp,
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=target_path,
            tamanho_parquet_bytes=pq_size,
            parquet_sha256=pq_sha,
            linhas_saida=rows,
            colunas_saida=cols,
            duplicatas_chave=dups,
            duracao_segundos=elapsed,
            status="ok",
        )
        return SilverEntityResult(
            entidade="stg_sih_er",
            competencia=comp,
            competencia_iso=format_competence(comp),
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=str(target_path),
            tamanho_parquet_bytes=pq_size,
            parquet_sha256=pq_sha,
            parquet_sha256_resumido=pq_sha[:12],
            linhas_saida=rows,
            colunas_saida=cols,
            duplicatas_chave=dups,
            duracao_segundos=elapsed,
            status="ok",
            acao="gerado_nova_versao" if had_prev else "gerado",
            registro_alterado=changed,
        )
    except Exception as exc:
        elapsed = round(time.perf_counter() - t0, 4)
        err_msg = f"{type(exc).__name__}: {exc}"
        _, changed = store.record_silver_transformation(
            entidade="stg_sih_er",
            uf=uf,
            competencia=comp,
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=target_path,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=0,
            duracao_segundos=elapsed,
            status="erro",
            mensagem_erro=err_msg,
        )
        return SilverEntityResult(
            entidade="stg_sih_er",
            competencia=comp,
            competencia_iso=format_competence(comp),
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=None,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            parquet_sha256_resumido="-",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=0,
            duracao_segundos=elapsed,
            status="erro",
            acao="erro_transformacao",
            registro_alterado=changed,
            mensagem_erro=err_msg,
        )


def _transform_rj_competence(
    *,
    settings: Settings,
    store: MetadataStore,
    comp: str,
    bronze_rj: dict[str, Any],
    silver_er: SilverEntityResult | None,
    dims: dict[str, DimensionArtifact],
    regra_versao: str,
) -> SilverEntityResult:
    t0 = time.perf_counter()
    uf = settings.uf.upper()
    rj_path = str(bronze_rj["caminho_parquet"])
    er_silver_path = silver_er.caminho_parquet if (silver_er and silver_er.status == "ok") else None
    er_silver_sha = (
        silver_er.parquet_sha256 if (silver_er and silver_er.status == "ok") else "NO_ER"
    )

    input_fp = _fingerprint(
        [
            "stg_sih_rj",
            regra_versao,
            str(bronze_rj["parquet_sha256"]),
            str(bronze_rj["conversor_versao"]),
            er_silver_sha,
            dims["dim_cnes"].parquet_sha256,
            dims["dim_sigtap"].parquet_sha256,
            dims["dim_municipios"].parquet_sha256,
            dims["dim_bloqueio"].parquet_sha256,
        ]
    )
    target_path = build_silver_parquet_path(
        settings.silver_dir, "stg_sih_rj", uf, comp, input_fp, regra_versao
    )

    try:
        reused = _check_idempotent_reuse(
            store=store,
            entidade="stg_sih_rj",
            uf=uf,
            comp=comp,
            input_fp=input_fp,
            regra_versao=regra_versao,
            target_path=target_path,
            t0=t0,
        )
        if reused is not None:
            return reused

        con = duckdb.connect()
        try:
            er_agg_cte = (
                """
                er_agg AS (
                    SELECT
                        n_aih,
                        cnes,
                        dt_saida_str,
                        CAST(COUNT(*) AS INTEGER) AS er_qtd_erros,
                        STRING_AGG(DISTINCT co_erro, '|' ORDER BY co_erro) AS er_codigos_erro,
                        MIN(co_erro) AS er_erro_principal_codigo,
                        ARG_MIN(co_erro_desc, co_erro) AS er_erro_principal_desc,
                        BOOL_OR(flag_erro_desc_sem_match) AS er_algum_erro_sem_desc
                    FROM read_parquet(?)
                    GROUP BY n_aih, cnes, dt_saida_str
                ),
                """
                if er_silver_path
                else """
                er_agg AS (
                    SELECT
                        CAST(NULL AS VARCHAR) AS n_aih,
                        CAST(NULL AS VARCHAR) AS cnes,
                        CAST(NULL AS VARCHAR) AS dt_saida_str,
                        CAST(0 AS INTEGER) AS er_qtd_erros,
                        CAST(NULL AS VARCHAR) AS er_codigos_erro,
                        CAST(NULL AS VARCHAR) AS er_erro_principal_codigo,
                        CAST(NULL AS VARCHAR) AS er_erro_principal_desc,
                        FALSE AS er_algum_erro_sem_desc
                    WHERE FALSE
                ),
                """
            )
            sql = f"""
            WITH rj_norm AS (
                SELECT
                    ?::VARCHAR AS uf,
                    ?::VARCHAR AS competencia,
                    ?::VARCHAR AS competencia_iso,
                    TRY_CAST(ANO_CMPT AS INTEGER) AS ano_cmpt,
                    TRY_CAST(MES_CMPT AS INTEGER) AS mes_cmpt,
                    {_sql_clean_code("N_AIH", 13)} AS n_aih,
                    {_sql_clean_code("CNES", 7)} AS cnes,
                    {_sql_clean_code("CGC_HOSP", 14)} AS cgc_hosp,
                    {_sql_clean_code("CNPJ_MANT", 14)} AS cnpj_mant,
                    {_sql_clean_code("IDENT", 1)} AS ident,
                    {_sql_clean_code("SEQ_AIH5", 3)} AS seq_aih5,
                    {_sql_clean_date("DT_INTER")} AS dt_inter,
                    {_sql_clean_date("DT_SAIDA")} AS dt_saida,
                    NULLIF(TRIM(CAST(DT_SAIDA AS VARCHAR)), '') AS dt_saida_str,
                    STRFTIME({_sql_clean_date("DT_SAIDA")}, '%Y%m') AS competencia_alta,
                    {_sql_clean_code("PROC_SOLIC", 10)} AS proc_solic,
                    {_sql_clean_code("PROC_REA", 10)} AS proc_rea,
                    NULLIF(TRIM(CAST(DIAG_PRINC AS VARCHAR)), '') AS diag_princ,
                    {_sql_clean_code("ESPEC", 2)} AS espec,
                    {_sql_clean_code("CAR_INT", 2)} AS car_int,
                    {_sql_clean_code("COBRANCA", 2)} AS cobranca,
                    {_sql_clean_code("COMPLEX", 2)} AS complex,
                    {_sql_clean_code("FINANC", 2)} AS financ,
                    {_sql_clean_code("FAEC_TP", 6)} AS faec_tp,
                    {_sql_clean_code("FONTE_ORC", 2)} AS fonte_orc,
                    {_sql_clean_code("REGCT", 4)} AS regct,
                    {_sql_clean_code("NAT_JUR", 4)} AS nat_jur,
                    {_sql_clean_code("GESTAO", 1)} AS gestao,
                    {_sql_clean_code("MUNIC_MOV", 6)} AS munic_mov,
                    {_sql_clean_code("UF_ZI", 6)} AS uf_zi,
                    TRY_CAST(DIAS_PERM AS INTEGER) AS dias_perm,
                    TRY_CAST(QT_DIARIAS AS INTEGER) AS qt_diarias,
                    TRY_CAST(UTI_MES_TO AS INTEGER) AS uti_mes_to,
                    TRY_CAST(UTI_INT_TO AS INTEGER) AS uti_int_to,
                    {_sql_clean_code("MARCA_UTI", 2)} AS marca_uti,
                    TRY_CAST(DIAR_ACOM AS INTEGER) AS diar_acom,
                    (TRY_CAST(MORTE AS INTEGER) = 1) AS indicador_obito,
                    {_sql_money("VAL_TOT")} AS val_tot,
                    {_sql_money("VAL_SH")} AS val_sh,
                    {_sql_money("VAL_SP")} AS val_sp,
                    {_sql_money("VAL_UTI")} AS val_uti,
                    {_sql_clean_code("ST_SITUAC", 1)} AS st_situac,
                    {_sql_clean_code("ST_BLOQ", 1)} AS st_bloq,
                    {_sql_clean_code("ST_MOT_BLO", 2)} AS st_mot_blo,
                    {_sql_clean_code("GESTOR_TP", 1)} AS gestor_tp,
                    NULLIF(TRIM(CAST(GESTOR_COD AS VARCHAR)), '') AS gestor_cod,
                    {_sql_clean_date("GESTOR_DT")} AS gestor_dt,
                    TRY_CAST(SEQUENCIA AS INTEGER) AS sequencia,
                    NULLIF(TRIM(CAST(REMESSA AS VARCHAR)), '') AS remessa
                FROM read_parquet(?)
            ),
            {er_agg_cte}
            d_cnes AS (SELECT * FROM read_parquet(?)),
            d_sigtap AS (SELECT * FROM read_parquet(?)),
            d_munic AS (SELECT * FROM read_parquet(?)),
            d_sitbloq AS (
                SELECT codigo, descricao FROM read_parquet(?) WHERE dominio = 'ST_BLOQ'
            ),
            d_motbloq AS (
                SELECT codigo, descricao FROM read_parquet(?) WHERE dominio = 'ST_MOT_BLO'
            )
            SELECT
                CONCAT(
                    COALESCE(r.n_aih, ''), '|',
                    COALESCE(r.cnes, ''), '|',
                    COALESCE(r.ident, ''), '|',
                    COALESCE(r.dt_saida_str, '')
                ) AS conta_key,
                r.uf,
                r.competencia,
                r.competencia_iso,
                r.ano_cmpt,
                r.mes_cmpt,
                r.n_aih,
                r.cnes,
                c.cnes_nome_fantasia,
                c.cnes_razao_social,
                c.cnes_esfera_desc,
                c.cnes_fonte,
                (r.cnes IS NULL OR c.cnes_nome_fantasia IS NULL) AS flag_cnes_sem_match,
                r.cgc_hosp,
                r.cnpj_mant,
                r.ident,
                r.seq_aih5,
                r.dt_inter,
                r.dt_saida,
                r.dt_saida_str,
                r.competencia_alta,
                r.proc_solic,
                r.proc_rea,
                s.proc_nome AS proc_rea_nome,
                s.proc_grupo_codigo AS proc_rea_grupo_codigo,
                s.proc_grupo_nome AS proc_rea_grupo_nome,
                s.proc_fonte AS proc_rea_fonte,
                (r.proc_rea IS NULL OR s.proc_nome IS NULL) AS flag_proc_sem_match,
                r.diag_princ,
                r.espec,
                r.car_int,
                r.cobranca,
                r.complex,
                r.financ,
                r.faec_tp,
                r.fonte_orc,
                r.regct,
                r.nat_jur,
                r.gestao,
                r.munic_mov,
                m.municipio_nome AS municipio_mov_nome,
                (r.munic_mov IS NULL OR m.municipio_nome IS NULL) AS flag_municipio_sem_match,
                r.uf_zi,
                r.dias_perm,
                r.qt_diarias,
                r.uti_mes_to,
                r.uti_int_to,
                r.marca_uti,
                r.diar_acom,
                r.indicador_obito,
                r.val_tot,
                r.val_sh,
                r.val_sp,
                r.val_uti,
                r.st_situac,
                r.st_bloq,
                sb.descricao AS st_bloq_desc,
                r.st_mot_blo,
                CASE WHEN r.st_mot_blo = '00' THEN NULL ELSE mb.descricao END AS st_mot_blo_desc,
                (
                    (r.st_bloq IS NOT NULL AND sb.descricao IS NULL)
                    OR (r.st_mot_blo IS NOT NULL AND r.st_mot_blo <> '00' AND mb.descricao IS NULL)
                ) AS flag_bloqueio_sem_match,
                COALESCE(e.er_qtd_erros, 0) AS er_qtd_erros,
                e.er_codigos_erro,
                e.er_erro_principal_codigo,
                e.er_erro_principal_desc,
                (e.n_aih IS NULL) AS flag_er_sem_match,
                COALESCE(e.er_algum_erro_sem_desc, FALSE) AS flag_erro_desc_sem_match,
                r.gestor_tp,
                r.gestor_cod,
                r.gestor_dt,
                r.sequencia,
                r.remessa,
                ?::VARCHAR AS bronze_parquet_sha256,
                ?::VARCHAR AS silver_regra_versao
            FROM rj_norm r
            LEFT JOIN er_agg e
              ON r.n_aih = e.n_aih
             AND r.cnes = e.cnes
             AND r.dt_saida_str = e.dt_saida_str
            LEFT JOIN d_cnes c ON r.cnes = c.cnes
            LEFT JOIN d_sigtap s ON r.proc_rea = s.proc_codigo
            LEFT JOIN d_munic m ON r.munic_mov = m.munic_codigo
            LEFT JOIN d_sitbloq sb ON r.st_bloq = sb.codigo
            LEFT JOIN d_motbloq mb ON r.st_mot_blo = mb.codigo
            """
            params: list[Any] = [uf, comp, format_competence(comp), rj_path]
            if er_silver_path:
                params.append(er_silver_path)
            params.extend(
                [
                    str(dims["dim_cnes"].caminho_parquet),
                    str(dims["dim_sigtap"].caminho_parquet),
                    str(dims["dim_municipios"].caminho_parquet),
                    str(dims["dim_bloqueio"].caminho_parquet),
                    str(dims["dim_bloqueio"].caminho_parquet),
                    str(bronze_rj["parquet_sha256"]),
                    regra_versao,
                ]
            )
            rows, cols, dups, pq_sha, pq_size = _write_duckdb_query_to_versioned_parquet(
                con=con,
                sql=sql,
                params=params,
                target_path=target_path,
                entidade="stg_sih_rj",
                comp=comp,
                check_unique_key=True,
                expected_row_count=int(bronze_rj["linhas_convertidas"]),
            )
        finally:
            con.close()

        active = store.get_active_silver_transformation("stg_sih_rj", uf, comp)
        had_prev = active is not None and active["status"] == "ok"
        elapsed = round(time.perf_counter() - t0, 4)
        _, changed = store.record_silver_transformation(
            entidade="stg_sih_rj",
            uf=uf,
            competencia=comp,
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=target_path,
            tamanho_parquet_bytes=pq_size,
            parquet_sha256=pq_sha,
            linhas_saida=rows,
            colunas_saida=cols,
            duplicatas_chave=dups,
            duracao_segundos=elapsed,
            status="ok",
        )
        return SilverEntityResult(
            entidade="stg_sih_rj",
            competencia=comp,
            competencia_iso=format_competence(comp),
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=str(target_path),
            tamanho_parquet_bytes=pq_size,
            parquet_sha256=pq_sha,
            parquet_sha256_resumido=pq_sha[:12],
            linhas_saida=rows,
            colunas_saida=cols,
            duplicatas_chave=dups,
            duracao_segundos=elapsed,
            status="ok",
            acao="gerado_nova_versao" if had_prev else "gerado",
            registro_alterado=changed,
        )
    except DuplicateKeyError as exc:
        elapsed = round(time.perf_counter() - t0, 4)
        err_msg = str(exc)
        _, changed = store.record_silver_transformation(
            entidade="stg_sih_rj",
            uf=uf,
            competencia=comp,
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=target_path,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=exc.dup_rows,
            duracao_segundos=elapsed,
            status="erro_duplicidade_chave",
            mensagem_erro=err_msg,
        )
        return SilverEntityResult(
            entidade="stg_sih_rj",
            competencia=comp,
            competencia_iso=format_competence(comp),
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=None,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            parquet_sha256_resumido="-",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=exc.dup_rows,
            duracao_segundos=elapsed,
            status="erro_duplicidade_chave",
            acao="erro_duplicidade_chave",
            registro_alterado=changed,
            mensagem_erro=err_msg,
        )
    except Exception as exc:
        elapsed = round(time.perf_counter() - t0, 4)
        err_msg = f"{type(exc).__name__}: {exc}"
        _, changed = store.record_silver_transformation(
            entidade="stg_sih_rj",
            uf=uf,
            competencia=comp,
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=target_path,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=0,
            duracao_segundos=elapsed,
            status="erro",
            mensagem_erro=err_msg,
        )
        return SilverEntityResult(
            entidade="stg_sih_rj",
            competencia=comp,
            competencia_iso=format_competence(comp),
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=None,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            parquet_sha256_resumido="-",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=0,
            duracao_segundos=elapsed,
            status="erro",
            acao="erro_transformacao",
            registro_alterado=changed,
            mensagem_erro=err_msg,
        )


def _transform_rd_competence(
    *,
    settings: Settings,
    store: MetadataStore,
    comp: str,
    bronze_rd: dict[str, Any],
    dims: dict[str, DimensionArtifact],
    regra_versao: str,
) -> SilverEntityResult:
    t0 = time.perf_counter()
    uf = settings.uf.upper()
    rd_path = str(bronze_rd["caminho_parquet"])

    input_fp = _fingerprint(
        [
            "stg_sih_rd",
            regra_versao,
            str(bronze_rd["parquet_sha256"]),
            str(bronze_rd["conversor_versao"]),
            dims["dim_cnes"].parquet_sha256,
            dims["dim_sigtap"].parquet_sha256,
            dims["dim_municipios"].parquet_sha256,
        ]
    )
    target_path = build_silver_parquet_path(
        settings.silver_dir, "stg_sih_rd", uf, comp, input_fp, regra_versao
    )

    try:
        reused = _check_idempotent_reuse(
            store=store,
            entidade="stg_sih_rd",
            uf=uf,
            comp=comp,
            input_fp=input_fp,
            regra_versao=regra_versao,
            target_path=target_path,
            t0=t0,
        )
        if reused is not None:
            return reused

        con = duckdb.connect()
        try:
            sql = f"""
            WITH rd_norm AS (
                SELECT
                    ?::VARCHAR AS uf,
                    ?::VARCHAR AS competencia,
                    ?::VARCHAR AS competencia_iso,
                    TRY_CAST(ANO_CMPT AS INTEGER) AS ano_cmpt,
                    TRY_CAST(MES_CMPT AS INTEGER) AS mes_cmpt,
                    {_sql_clean_code("N_AIH", 13)} AS n_aih,
                    {_sql_clean_code("CNES", 7)} AS cnes,
                    {_sql_clean_code("CGC_HOSP", 14)} AS cgc_hosp,
                    {_sql_clean_code("CNPJ_MANT", 14)} AS cnpj_mant,
                    {_sql_clean_code("IDENT", 1)} AS ident,
                    {_sql_clean_code("SEQ_AIH5", 3)} AS seq_aih5,
                    {_sql_clean_date("DT_INTER")} AS dt_inter,
                    {_sql_clean_date("DT_SAIDA")} AS dt_saida,
                    NULLIF(TRIM(CAST(DT_SAIDA AS VARCHAR)), '') AS dt_saida_str,
                    STRFTIME({_sql_clean_date("DT_SAIDA")}, '%Y%m') AS competencia_alta,
                    {_sql_clean_code("PROC_SOLIC", 10)} AS proc_solic,
                    {_sql_clean_code("PROC_REA", 10)} AS proc_rea,
                    NULLIF(TRIM(CAST(DIAG_PRINC AS VARCHAR)), '') AS diag_princ,
                    {_sql_clean_code("ESPEC", 2)} AS espec,
                    {_sql_clean_code("CAR_INT", 2)} AS car_int,
                    {_sql_clean_code("COBRANCA", 2)} AS cobranca,
                    {_sql_clean_code("COMPLEX", 2)} AS complex,
                    {_sql_clean_code("FINANC", 2)} AS financ,
                    {_sql_clean_code("FAEC_TP", 6)} AS faec_tp,
                    {_sql_clean_code("FONTE_ORC", 2)} AS fonte_orc,
                    {_sql_clean_code("REGCT", 4)} AS regct,
                    {_sql_clean_code("NAT_JUR", 4)} AS nat_jur,
                    {_sql_clean_code("GESTAO", 1)} AS gestao,
                    {_sql_clean_code("MUNIC_MOV", 6)} AS munic_mov,
                    {_sql_clean_code("UF_ZI", 6)} AS uf_zi,
                    TRY_CAST(DIAS_PERM AS INTEGER) AS dias_perm,
                    TRY_CAST(QT_DIARIAS AS INTEGER) AS qt_diarias,
                    TRY_CAST(UTI_MES_TO AS INTEGER) AS uti_mes_to,
                    TRY_CAST(UTI_INT_TO AS INTEGER) AS uti_int_to,
                    {_sql_clean_code("MARCA_UTI", 2)} AS marca_uti,
                    {_sql_clean_code("MARCA_UCI", 2)} AS marca_uci,
                    TRY_CAST(DIAR_ACOM AS INTEGER) AS diar_acom,
                    (TRY_CAST(MORTE AS INTEGER) = 1) AS indicador_obito,
                    {_sql_money("VAL_TOT")} AS val_tot,
                    {_sql_money("VAL_SH")} AS val_sh,
                    {_sql_money("VAL_SP")} AS val_sp,
                    {_sql_money("VAL_UTI")} AS val_uti,
                    {_sql_money("VAL_UCI")} AS val_uci,
                    {_sql_money("VAL_SH_FED")} AS val_sh_fed,
                    {_sql_money("VAL_SP_FED")} AS val_sp_fed,
                    {_sql_money("VAL_SH_GES")} AS val_sh_ges,
                    {_sql_money("VAL_SP_GES")} AS val_sp_ges,
                    {_sql_clean_code("GESTOR_TP", 1)} AS gestor_tp,
                    NULLIF(TRIM(CAST(GESTOR_COD AS VARCHAR)), '') AS gestor_cod,
                    {_sql_clean_date("GESTOR_DT")} AS gestor_dt,
                    TRY_CAST(SEQUENCIA AS INTEGER) AS sequencia,
                    NULLIF(TRIM(CAST(REMESSA AS VARCHAR)), '') AS remessa
                FROM read_parquet(?)
            ),
            d_cnes AS (SELECT * FROM read_parquet(?)),
            d_sigtap AS (SELECT * FROM read_parquet(?)),
            d_munic AS (SELECT * FROM read_parquet(?))
            SELECT
                CONCAT(
                    COALESCE(r.n_aih, ''), '|',
                    COALESCE(r.cnes, ''), '|',
                    COALESCE(r.ident, ''), '|',
                    COALESCE(r.dt_saida_str, '')
                ) AS conta_key,
                r.uf,
                r.competencia,
                r.competencia_iso,
                r.ano_cmpt,
                r.mes_cmpt,
                r.n_aih,
                r.cnes,
                c.cnes_nome_fantasia,
                c.cnes_razao_social,
                c.cnes_esfera_desc,
                c.cnes_fonte,
                (r.cnes IS NULL OR c.cnes_nome_fantasia IS NULL) AS flag_cnes_sem_match,
                r.cgc_hosp,
                r.cnpj_mant,
                r.ident,
                r.seq_aih5,
                r.dt_inter,
                r.dt_saida,
                r.dt_saida_str,
                r.competencia_alta,
                r.proc_solic,
                r.proc_rea,
                s.proc_nome AS proc_rea_nome,
                s.proc_grupo_codigo AS proc_rea_grupo_codigo,
                s.proc_grupo_nome AS proc_rea_grupo_nome,
                s.proc_fonte AS proc_rea_fonte,
                (r.proc_rea IS NULL OR s.proc_nome IS NULL) AS flag_proc_sem_match,
                r.diag_princ,
                r.espec,
                r.car_int,
                r.cobranca,
                r.complex,
                r.financ,
                r.faec_tp,
                r.fonte_orc,
                r.regct,
                r.nat_jur,
                r.gestao,
                r.munic_mov,
                m.municipio_nome AS municipio_mov_nome,
                (r.munic_mov IS NULL OR m.municipio_nome IS NULL) AS flag_municipio_sem_match,
                r.uf_zi,
                r.dias_perm,
                r.qt_diarias,
                r.uti_mes_to,
                r.uti_int_to,
                r.marca_uti,
                r.marca_uci,
                r.diar_acom,
                r.indicador_obito,
                r.val_tot,
                r.val_sh,
                r.val_sp,
                r.val_uti,
                r.val_uci,
                r.val_sh_fed,
                r.val_sp_fed,
                r.val_sh_ges,
                r.val_sp_ges,
                r.gestor_tp,
                r.gestor_cod,
                r.gestor_dt,
                r.sequencia,
                r.remessa,
                ?::VARCHAR AS bronze_parquet_sha256,
                ?::VARCHAR AS silver_regra_versao
            FROM rd_norm r
            LEFT JOIN d_cnes c ON r.cnes = c.cnes
            LEFT JOIN d_sigtap s ON r.proc_rea = s.proc_codigo
            LEFT JOIN d_munic m ON r.munic_mov = m.munic_codigo
            """
            params: list[Any] = [
                uf,
                comp,
                format_competence(comp),
                rd_path,
                str(dims["dim_cnes"].caminho_parquet),
                str(dims["dim_sigtap"].caminho_parquet),
                str(dims["dim_municipios"].caminho_parquet),
                str(bronze_rd["parquet_sha256"]),
                regra_versao,
            ]
            rows, cols, dups, pq_sha, pq_size = _write_duckdb_query_to_versioned_parquet(
                con=con,
                sql=sql,
                params=params,
                target_path=target_path,
                entidade="stg_sih_rd",
                comp=comp,
                check_unique_key=True,
                expected_row_count=int(bronze_rd["linhas_convertidas"]),
            )
        finally:
            con.close()

        active = store.get_active_silver_transformation("stg_sih_rd", uf, comp)
        had_prev = active is not None and active["status"] == "ok"
        elapsed = round(time.perf_counter() - t0, 4)
        _, changed = store.record_silver_transformation(
            entidade="stg_sih_rd",
            uf=uf,
            competencia=comp,
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=target_path,
            tamanho_parquet_bytes=pq_size,
            parquet_sha256=pq_sha,
            linhas_saida=rows,
            colunas_saida=cols,
            duplicatas_chave=dups,
            duracao_segundos=elapsed,
            status="ok",
        )
        return SilverEntityResult(
            entidade="stg_sih_rd",
            competencia=comp,
            competencia_iso=format_competence(comp),
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=str(target_path),
            tamanho_parquet_bytes=pq_size,
            parquet_sha256=pq_sha,
            parquet_sha256_resumido=pq_sha[:12],
            linhas_saida=rows,
            colunas_saida=cols,
            duplicatas_chave=dups,
            duracao_segundos=elapsed,
            status="ok",
            acao="gerado_nova_versao" if had_prev else "gerado",
            registro_alterado=changed,
        )
    except DuplicateKeyError as exc:
        elapsed = round(time.perf_counter() - t0, 4)
        err_msg = str(exc)
        _, changed = store.record_silver_transformation(
            entidade="stg_sih_rd",
            uf=uf,
            competencia=comp,
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=target_path,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=exc.dup_rows,
            duracao_segundos=elapsed,
            status="erro_duplicidade_chave",
            mensagem_erro=err_msg,
        )
        return SilverEntityResult(
            entidade="stg_sih_rd",
            competencia=comp,
            competencia_iso=format_competence(comp),
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=None,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            parquet_sha256_resumido="-",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=exc.dup_rows,
            duracao_segundos=elapsed,
            status="erro_duplicidade_chave",
            acao="erro_duplicidade_chave",
            registro_alterado=changed,
            mensagem_erro=err_msg,
        )
    except Exception as exc:
        elapsed = round(time.perf_counter() - t0, 4)
        err_msg = f"{type(exc).__name__}: {exc}"
        _, changed = store.record_silver_transformation(
            entidade="stg_sih_rd",
            uf=uf,
            competencia=comp,
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=target_path,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=0,
            duracao_segundos=elapsed,
            status="erro",
            mensagem_erro=err_msg,
        )
        return SilverEntityResult(
            entidade="stg_sih_rd",
            competencia=comp,
            competencia_iso=format_competence(comp),
            input_fingerprint_sha256=input_fp,
            silver_regra_versao=regra_versao,
            caminho_parquet=None,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            parquet_sha256_resumido="-",
            linhas_saida=0,
            colunas_saida=0,
            duplicatas_chave=0,
            duracao_segundos=elapsed,
            status="erro",
            acao="erro_transformacao",
            registro_alterado=changed,
            mensagem_erro=err_msg,
        )


def _pct(num: int, den: int) -> float:
    return round((num / den) * 100, 2) if den > 0 else 0.0


def compute_silver_quality_by_competence(
    results: list[SilverEntityResult],
) -> tuple[list[dict[str, Any]], dict[str, list[dict[str, str]]]]:
    """Calcula métricas de qualidade, cobertura e schemas finais por competência na Silver."""
    by_comp: dict[str, dict[str, SilverEntityResult]] = {}
    schemas: dict[str, list[dict[str, str]]] = {}
    for res in results:
        by_comp.setdefault(res.competencia, {})[res.entidade] = res
        if res.status == "ok" and res.caminho_parquet and res.entidade not in schemas:
            pq_schema = pq.read_schema(res.caminho_parquet)
            schemas[res.entidade] = [{"coluna": f.name, "tipo": str(f.type)} for f in pq_schema]

    quality: list[dict[str, Any]] = []
    con = duckdb.connect()
    try:
        for comp in sorted(by_comp.keys()):
            ents = by_comp[comp]
            rj = ents.get("stg_sih_rj")
            rd = ents.get("stg_sih_rd")
            er = ents.get("stg_sih_er")

            report: dict[str, Any] = {
                "competencia": comp,
                "competencia_iso": format_competence(comp),
                "rj_linhas": rj.linhas_saida if (rj and rj.status == "ok") else None,
                "rd_linhas": rd.linhas_saida if (rd and rd.status == "ok") else None,
                "er_linhas": er.linhas_saida if (er and er.status == "ok") else None,
            }

            if rj and rj.status == "ok" and rj.caminho_parquet:
                rj_path = rj.caminho_parquet
                r = con.execute(
                    """
                    SELECT
                        COUNT(*) AS n,
                        SUM(CASE WHEN n_aih IS NULL THEN 1 ELSE 0 END) AS n_aih_null,
                        SUM(CASE WHEN cnes IS NULL THEN 1 ELSE 0 END) AS cnes_null,
                        SUM(CASE WHEN ident IS NULL THEN 1 ELSE 0 END) AS ident_null,
                        SUM(CASE WHEN dt_saida IS NULL THEN 1 ELSE 0 END) AS dt_saida_null,
                        SUM(CASE WHEN proc_rea IS NULL THEN 1 ELSE 0 END) AS proc_rea_null,
                        SUM(CASE WHEN val_tot IS NULL THEN 1 ELSE 0 END) AS val_tot_null,
                        SUM(CASE WHEN val_tot = 0 THEN 1 ELSE 0 END) AS val_tot_zero,
                        SUM(CASE WHEN NOT flag_cnes_sem_match THEN 1 ELSE 0 END) AS cnes_ok_rows,
                        COUNT(DISTINCT cnes) AS cnes_dist,
                        COUNT(DISTINCT CASE WHEN NOT flag_cnes_sem_match THEN cnes END)
                            AS cnes_ok_dist,
                        SUM(CASE WHEN NOT flag_proc_sem_match THEN 1 ELSE 0 END) AS proc_ok_rows,
                        COUNT(DISTINCT proc_rea) AS proc_dist,
                        COUNT(DISTINCT CASE WHEN NOT flag_proc_sem_match THEN proc_rea END)
                            AS proc_ok_dist,
                        SUM(CASE WHEN NOT flag_municipio_sem_match THEN 1 ELSE 0 END) AS mun_ok,
                        SUM(CASE WHEN NOT flag_bloqueio_sem_match THEN 1 ELSE 0 END) AS bloq_ok,
                        SUM(CASE WHEN NOT flag_er_sem_match THEN 1 ELSE 0 END) AS er_ok_rows,
                        SUM(CASE WHEN flag_erro_desc_sem_match THEN 1 ELSE 0 END)
                            AS er_sem_desc_rows
                    FROM read_parquet(?)
                    """,
                    [rj_path],
                ).fetchone()
                n = int(r[0])
                cnes_missing = [
                    {"cnes": row[0], "linhas": int(row[1])}
                    for row in con.execute(
                        """
                        SELECT cnes, COUNT(*) AS cnt
                        FROM read_parquet(?)
                        WHERE flag_cnes_sem_match
                        GROUP BY 1 ORDER BY 2 DESC, 1 ASC LIMIT 10
                        """,
                        [rj_path],
                    ).fetchall()
                ]
                proc_missing = [
                    {"proc_rea": row[0], "linhas": int(row[1])}
                    for row in con.execute(
                        """
                        SELECT proc_rea, COUNT(*) AS cnt
                        FROM read_parquet(?)
                        WHERE flag_proc_sem_match
                        GROUP BY 1 ORDER BY 2 DESC, 1 ASC LIMIT 10
                        """,
                        [rj_path],
                    ).fetchall()
                ]
                report["rj_qualidade"] = {
                    "campos_chave_nulos_pct": {
                        "n_aih": _pct(int(r[1]), n),
                        "cnes": _pct(int(r[2]), n),
                        "ident": _pct(int(r[3]), n),
                        "dt_saida": _pct(int(r[4]), n),
                        "proc_rea": _pct(int(r[5]), n),
                    },
                    "val_tot_nulo_pct": _pct(int(r[6]), n),
                    "val_tot_zero_pct": _pct(int(r[7]), n),
                    "cnes_cobertura_linhas_pct": _pct(int(r[8]), n),
                    "cnes_distintos_total": int(r[9]),
                    "cnes_distintos_com_nome": int(r[10]),
                    "cnes_cobertura_distintos_pct": _pct(int(r[10]), int(r[9])),
                    "cnes_sem_match_exemplos": cnes_missing,
                    "sigtap_cobertura_linhas_pct": _pct(int(r[11]), n),
                    "sigtap_distintos_total": int(r[12]),
                    "sigtap_distintos_com_desc": int(r[13]),
                    "sigtap_cobertura_distintos_pct": _pct(int(r[13]), int(r[12])),
                    "sigtap_sem_match_exemplos": proc_missing,
                    "municipio_cobertura_linhas_pct": _pct(int(r[14]), n),
                    "bloqueio_cobertura_linhas_pct": _pct(int(r[15]), n),
                    "er_cobertura_linhas_pct": _pct(int(r[16]), n),
                    "er_linhas_com_algum_erro_sem_desc": int(r[17]),
                    "duplicatas_chave": rj.duplicatas_chave,
                }

            if rd and rd.status == "ok" and rd.caminho_parquet:
                rd_path = rd.caminho_parquet
                r = con.execute(
                    """
                    SELECT
                        COUNT(*) AS n,
                        SUM(CASE WHEN n_aih IS NULL THEN 1 ELSE 0 END) AS n_aih_null,
                        SUM(CASE WHEN cnes IS NULL THEN 1 ELSE 0 END) AS cnes_null,
                        SUM(CASE WHEN ident IS NULL THEN 1 ELSE 0 END) AS ident_null,
                        SUM(CASE WHEN dt_saida IS NULL THEN 1 ELSE 0 END) AS dt_saida_null,
                        SUM(CASE WHEN proc_rea IS NULL THEN 1 ELSE 0 END) AS proc_rea_null,
                        SUM(CASE WHEN NOT flag_cnes_sem_match THEN 1 ELSE 0 END) AS cnes_ok_rows,
                        COUNT(DISTINCT cnes) AS cnes_dist,
                        COUNT(DISTINCT CASE WHEN NOT flag_cnes_sem_match THEN cnes END)
                            AS cnes_ok_dist,
                        SUM(CASE WHEN NOT flag_proc_sem_match THEN 1 ELSE 0 END) AS proc_ok_rows,
                        COUNT(DISTINCT proc_rea) AS proc_dist,
                        COUNT(DISTINCT CASE WHEN NOT flag_proc_sem_match THEN proc_rea END)
                            AS proc_ok_dist,
                        SUM(CASE WHEN NOT flag_municipio_sem_match THEN 1 ELSE 0 END) AS mun_ok
                    FROM read_parquet(?)
                    """,
                    [rd_path],
                ).fetchone()
                n = int(r[0])
                cnes_missing_rd = [
                    {"cnes": row[0], "linhas": int(row[1])}
                    for row in con.execute(
                        """
                        SELECT cnes, COUNT(*) AS cnt
                        FROM read_parquet(?)
                        WHERE flag_cnes_sem_match
                        GROUP BY 1 ORDER BY 2 DESC, 1 ASC LIMIT 10
                        """,
                        [rd_path],
                    ).fetchall()
                ]
                proc_missing_rd = [
                    {"proc_rea": row[0], "linhas": int(row[1])}
                    for row in con.execute(
                        """
                        SELECT proc_rea, COUNT(*) AS cnt
                        FROM read_parquet(?)
                        WHERE flag_proc_sem_match
                        GROUP BY 1 ORDER BY 2 DESC, 1 ASC LIMIT 10
                        """,
                        [rd_path],
                    ).fetchall()
                ]
                report["rd_qualidade"] = {
                    "campos_chave_nulos_pct": {
                        "n_aih": _pct(int(r[1]), n),
                        "cnes": _pct(int(r[2]), n),
                        "ident": _pct(int(r[3]), n),
                        "dt_saida": _pct(int(r[4]), n),
                        "proc_rea": _pct(int(r[5]), n),
                    },
                    "cnes_cobertura_linhas_pct": _pct(int(r[6]), n),
                    "cnes_distintos_total": int(r[7]),
                    "cnes_distintos_com_nome": int(r[8]),
                    "cnes_cobertura_distintos_pct": _pct(int(r[8]), int(r[7])),
                    "cnes_sem_match_exemplos": cnes_missing_rd,
                    "sigtap_cobertura_linhas_pct": _pct(int(r[9]), n),
                    "sigtap_distintos_total": int(r[10]),
                    "sigtap_distintos_com_desc": int(r[11]),
                    "sigtap_cobertura_distintos_pct": _pct(int(r[11]), int(r[10])),
                    "sigtap_sem_match_exemplos": proc_missing_rd,
                    "municipio_cobertura_linhas_pct": _pct(int(r[12]), n),
                    "duplicatas_chave": rd.duplicatas_chave,
                }

            if er and er.status == "ok" and er.caminho_parquet:
                er_path = er.caminho_parquet
                e_stats = con.execute(
                    """
                    SELECT
                        COUNT(*) AS n,
                        SUM(CASE WHEN NOT flag_erro_desc_sem_match THEN 1 ELSE 0 END) AS desc_ok,
                        COUNT(DISTINCT co_erro) AS cods_dist,
                        COUNT(DISTINCT CASE WHEN NOT flag_erro_desc_sem_match THEN co_erro END)
                            AS cods_ok_dist,
                        SUM(CASE WHEN NOT presente_no_rj THEN 1 ELSE 0 END) AS orfaos_sem_rj
                    FROM read_parquet(?)
                    """,
                    [er_path],
                ).fetchone()
                en = int(e_stats[0])
                top_erros = [
                    {
                        "co_erro": row[0],
                        "descricao": row[1],
                        "ocorrencias": int(row[2]),
                        "pct_er": _pct(int(row[2]), en),
                    }
                    for row in con.execute(
                        """
                        SELECT co_erro, co_erro_desc, COUNT(*) AS cnt
                        FROM read_parquet(?)
                        GROUP BY 1, 2 ORDER BY 3 DESC, 1 ASC LIMIT 5
                        """,
                        [er_path],
                    ).fetchall()
                ]
                orfaos = [
                    {
                        "n_aih": row[0],
                        "cnes": row[1],
                        "dt_saida": str(row[2]) if row[2] else None,
                        "co_erro": row[3],
                        "co_erro_desc": row[4],
                        "remessa": row[5],
                    }
                    for row in con.execute(
                        """
                        SELECT n_aih, cnes, dt_saida, co_erro, co_erro_desc, remessa
                        FROM read_parquet(?)
                        WHERE NOT presente_no_rj
                        LIMIT 10
                        """,
                        [er_path],
                    ).fetchall()
                ]
                report["er_qualidade"] = {
                    "moterro_cobertura_linhas_pct": _pct(int(e_stats[1]), en),
                    "moterro_codigos_distintos": int(e_stats[2]),
                    "moterro_codigos_com_desc": int(e_stats[3]),
                    "moterro_cobertura_codigos_pct": _pct(int(e_stats[3]), int(e_stats[2])),
                    "orfaos_sem_rj_qtd": int(e_stats[4]),
                    "orfaos_sem_rj_exemplos": orfaos,
                    "top_erros": top_erros,
                }

            quality.append(report)
    finally:
        con.close()

    return quality, schemas


def run_stage_silver(
    settings: Settings,
    *,
    competencias: list[str] | None = None,
    regra_versao: str = SILVER_RULE_VERSION,
) -> dict[str, Any]:
    """Executa a Etapa 4: padronização, remoção de PII, validação de chave e enriquecimento."""
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    comp_filter = sorted({parse_competence(c) for c in competencias}) if competencias else None
    bronze_items = store.list_active_bronze_conversions(
        uf=settings.uf, competencias=comp_filter, status="ok"
    )
    resolved_comps = sorted({str(item["competencia"]) for item in bronze_items})

    run_id = store.start_run(
        etapa="stage",
        uf=settings.uf,
        competencia_referencia=settings.competencia_referencia_iso,
        competencias=resolved_comps,
    )

    if not bronze_items:
        err_msg = (
            f"Nenhuma conversão Bronze ativa encontrada para UF={settings.uf}. "
            "Execute 'datx-aih-fila convert' primeiro."
        )
        store.finish_run(run_id, status="erro", arquivos_processados=0, erro=err_msg)
        raise RuntimeError(err_msg)

    # 1. Materializa dimensões auxiliares versionadas (com fallback resiliente)
    store.update_run_progress(
        run_id, progresso_pct=10, etapa_atual="stage:dimensoes_auxiliares", arquivos_processados=0
    )
    dims: dict[str, DimensionArtifact] = {
        "dim_cnes": build_dim_cnes(settings, store, regra_versao),
        "dim_sigtap": build_dim_sigtap(settings, store, regra_versao),
        "dim_moterro": build_dim_moterro(settings, store, regra_versao),
        "dim_municipios": build_dim_municipios(settings, store, regra_versao),
        "dim_bloqueio": build_dim_bloqueio(settings, store, regra_versao),
    }

    by_comp: dict[str, dict[str, dict[str, Any]]] = {}
    for item in bronze_items:
        by_comp.setdefault(str(item["competencia"]), {})[str(item["tipo_arquivo"]).upper()] = item

    # 2. Transforma ER -> RJ -> RD por competência (isolando erros por partição)
    results: list[SilverEntityResult] = []
    processed = len(dims)
    total_units = processed + len(bronze_items)

    for comp in resolved_comps:
        comp_files = by_comp[comp]
        bronze_rj = comp_files.get("RJ")
        bronze_rd = comp_files.get("RD")
        bronze_er = comp_files.get("ER")

        silver_er: SilverEntityResult | None = None
        if bronze_er is not None:
            silver_er = _transform_er_competence(
                settings=settings,
                store=store,
                comp=comp,
                bronze_er=bronze_er,
                bronze_rj=bronze_rj,
                dim_moterro=dims["dim_moterro"],
                regra_versao=regra_versao,
            )
            results.append(silver_er)
            processed += 1
            store.update_run_progress(
                run_id,
                progresso_pct=min(85, 15 + int((processed / max(1, total_units)) * 70)),
                etapa_atual=f"stage:stg_sih_er:{comp}",
                arquivos_processados=processed,
            )

        if bronze_rj is not None:
            silver_rj = _transform_rj_competence(
                settings=settings,
                store=store,
                comp=comp,
                bronze_rj=bronze_rj,
                silver_er=silver_er,
                dims=dims,
                regra_versao=regra_versao,
            )
            results.append(silver_rj)
            processed += 1
            store.update_run_progress(
                run_id,
                progresso_pct=min(85, 15 + int((processed / max(1, total_units)) * 70)),
                etapa_atual=f"stage:stg_sih_rj:{comp}",
                arquivos_processados=processed,
            )

        if bronze_rd is not None:
            silver_rd = _transform_rd_competence(
                settings=settings,
                store=store,
                comp=comp,
                bronze_rd=bronze_rd,
                dims=dims,
                regra_versao=regra_versao,
            )
            results.append(silver_rd)
            processed += 1
            store.update_run_progress(
                run_id,
                progresso_pct=min(85, 15 + int((processed / max(1, total_units)) * 70)),
                etapa_atual=f"stage:stg_sih_rd:{comp}",
                arquivos_processados=processed,
            )

    store.update_run_progress(
        run_id,
        progresso_pct=92,
        etapa_atual="stage:relatorio_qualidade",
        arquivos_processados=processed,
    )
    qualidade, schemas_finais = compute_silver_quality_by_competence(results)

    erros = [
        {
            "entidade": r.entidade,
            "competencia": r.competencia_iso,
            "status": r.status,
            "duplicatas_chave": r.duplicatas_chave,
            "erro": r.mensagem_erro,
        }
        for r in results
        if r.status != "ok"
    ]
    total_hist, total_active = store.count_silver_rows()

    totais = {
        "dimensoes_avaliadas": len(dims),
        "dimensoes_geradas": sum(
            1 for d in dims.values() if d.acao in ("gerado", "gerado_nova_versao")
        ),
        "dimensoes_inalteradas": sum(1 for d in dims.values() if d.acao == "inalterado_sha256"),
        "entidades_avaliadas": len(results),
        "entidades_geradas": sum(1 for r in results if r.acao in ("gerado", "gerado_nova_versao")),
        "entidades_nova_versao": sum(1 for r in results if r.acao == "gerado_nova_versao"),
        "entidades_inalteradas": sum(1 for r in results if r.acao == "inalterado_sha256"),
        "com_erro": len(erros),
        "catalogo_silver_total_registros": total_hist,
        "catalogo_silver_ativos": total_active,
    }

    if len(erros) == 0:
        run_status = "concluido"
        run_err = None
    elif len(erros) < len(results):
        run_status = "concluido_com_erros"
        run_err = f"{len(erros)} partição(ões) falharam na camada Silver."
    else:
        run_status = "erro"
        run_err = f"Todas as {len(erros)} partições falharam na camada Silver."

    summary: dict[str, Any] = {
        "run_id": run_id,
        "uf": settings.uf,
        "competencia_referencia": settings.competencia_referencia_iso,
        "silver_regra_versao": regra_versao,
        "competencias": [format_competence(c) for c in resolved_comps],
        "status_execucao": run_status,
        "totais": totais,
        "dimensoes": [
            {
                "entidade": d.entidade,
                "caminho_parquet": str(d.caminho_parquet),
                "parquet_sha256_resumido": d.parquet_sha256[:12],
                "linhas": d.linhas,
                "colunas": d.colunas,
                "acao": d.acao,
                "fontes_utilizadas": d.fontes_utilizadas,
                "avisos": d.avisos,
            }
            for d in dims.values()
        ],
        "particoes_silver": [asdict(r) for r in results],
        "erros_por_entidade": erros,
        "qualidade_por_competencia": qualidade,
        "schemas_finais": schemas_finais,
    }

    summary_path = settings.silver_dir / "silver_quality_summary.json"
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    store.finish_run(
        run_id,
        status=run_status,
        arquivos_processados=processed,
        resumo={**totais, "erros_por_entidade": erros},
        erro=run_err,
    )
    return summary
