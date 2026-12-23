"""Etapa 3 — Conversão auditável DBC -> Parquet (camada Bronze), validações e inventário auxiliar.

Diretrizes da camada Bronze:
    - Espelho bruto interno fiel ao arquivo .dbc original (preserva colunas e tipos originais).
    - NÃO é saída pública e NÃO remove campos pessoais (PII); a anonimização e descarte
      de campos pessoais ocorre na camada Silver (Etapa 4).
    - Idempotente por (arquivo_dbc_sha256, conversor_versao). Se o hash do DBC mudar
      (reprocessamento DATASUS) ou a versão do conversor mudar, um novo arquivo Parquet
      versionado é criado e o anterior permanece preservado em disco e marcado como histórico
      no catálogo DuckDB (`eh_versao_atual = FALSE`), sem sobrescrita silenciosa.
    - Falha em um arquivo individual é isolada: não apaga sucessos anteriores nem interrompe
      a conversão dos demais arquivos.
"""

from __future__ import annotations

import csv
import io
import json
import os
import re
import tempfile
import time
import zipfile
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import datasuspy
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from datx_aih_fila.competence import format_competence, parse_competence
from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256

CONVERTER_VERSION = f"datasuspy-{getattr(datasuspy, '__version__', '0.3.0')}-v1"

EXPECTED_COLUMNS: dict[str, tuple[str, ...]] = {
    "RJ": (
        "UF_ZI",
        "ANO_CMPT",
        "MES_CMPT",
        "ESPEC",
        "CGC_HOSP",
        "N_AIH",
        "IDENT",
        "CEP",
        "MUNIC_RES",
        "NASC",
        "SEXO",
        "UTI_MES_IN",
        "UTI_MES_AN",
        "UTI_MES_AL",
        "UTI_MES_TO",
        "MARCA_UTI",
        "UTI_INT_IN",
        "UTI_INT_AN",
        "UTI_INT_AL",
        "UTI_INT_TO",
        "DIAR_ACOM",
        "QT_DIARIAS",
        "PROC_SOLIC",
        "PROC_REA",
        "VAL_SH",
        "VAL_SP",
        "VAL_SADT",
        "VAL_RN",
        "VAL_ACOMP",
        "VAL_ORTP",
        "VAL_SANGUE",
        "VAL_SADTSR",
        "VAL_TRANSP",
        "VAL_OBSANG",
        "VAL_PED1AC",
        "VAL_TOT",
        "VAL_UTI",
        "US_TOT",
        "DT_INTER",
        "DT_SAIDA",
        "DIAG_PRINC",
        "DIAG_SECUN",
        "COBRANCA",
        "NATUREZA",
        "NAT_JUR",
        "GESTAO",
        "RUBRICA",
        "IND_VDRL",
        "MUNIC_MOV",
        "COD_IDADE",
        "IDADE",
        "DIAS_PERM",
        "MORTE",
        "NACIONAL",
        "NUM_PROC",
        "CAR_INT",
        "TOT_PT_SP",
        "CPF_AUT",
        "HOMONIMO",
        "NUM_FILHOS",
        "INSTRU",
        "CID_NOTIF",
        "CONTRACEP1",
        "CONTRACEP2",
        "GESTRISCO",
        "INSC_PN",
        "SEQ_AIH5",
        "CBOR",
        "CNAER",
        "VINCPREV",
        "GESTOR_COD",
        "GESTOR_TP",
        "GESTOR_CPF",
        "GESTOR_DT",
        "CNES",
        "CNPJ_MANT",
        "INFEHOSP",
        "CID_ASSO",
        "CID_MORTE",
        "COMPLEX",
        "FINANC",
        "FAEC_TP",
        "REGCT",
        "RACA_COR",
        "ETNIA",
        "ST_SITUAC",
        "ST_BLOQ",
        "ST_MOT_BLO",
        "SEQUENCIA",
        "REMESSA",
        "FONTE_ORC",
    ),
    "RD": (
        "UF_ZI",
        "ANO_CMPT",
        "MES_CMPT",
        "ESPEC",
        "CGC_HOSP",
        "N_AIH",
        "IDENT",
        "CEP",
        "MUNIC_RES",
        "NASC",
        "SEXO",
        "UTI_MES_IN",
        "UTI_MES_AN",
        "UTI_MES_AL",
        "UTI_MES_TO",
        "MARCA_UTI",
        "UTI_INT_IN",
        "UTI_INT_AN",
        "UTI_INT_AL",
        "UTI_INT_TO",
        "DIAR_ACOM",
        "QT_DIARIAS",
        "PROC_SOLIC",
        "PROC_REA",
        "VAL_SH",
        "VAL_SP",
        "VAL_SADT",
        "VAL_RN",
        "VAL_ACOMP",
        "VAL_ORTP",
        "VAL_SANGUE",
        "VAL_SADTSR",
        "VAL_TRANSP",
        "VAL_OBSANG",
        "VAL_PED1AC",
        "VAL_TOT",
        "VAL_UTI",
        "US_TOT",
        "DT_INTER",
        "DT_SAIDA",
        "DIAG_PRINC",
        "DIAG_SECUN",
        "COBRANCA",
        "NATUREZA",
        "NAT_JUR",
        "GESTAO",
        "RUBRICA",
        "IND_VDRL",
        "MUNIC_MOV",
        "COD_IDADE",
        "IDADE",
        "DIAS_PERM",
        "MORTE",
        "NACIONAL",
        "NUM_PROC",
        "CAR_INT",
        "TOT_PT_SP",
        "CPF_AUT",
        "HOMONIMO",
        "NUM_FILHOS",
        "INSTRU",
        "CID_NOTIF",
        "CONTRACEP1",
        "CONTRACEP2",
        "GESTRISCO",
        "INSC_PN",
        "SEQ_AIH5",
        "CBOR",
        "CNAER",
        "VINCPREV",
        "GESTOR_COD",
        "GESTOR_TP",
        "GESTOR_CPF",
        "GESTOR_DT",
        "CNES",
        "CNPJ_MANT",
        "INFEHOSP",
        "CID_ASSO",
        "CID_MORTE",
        "COMPLEX",
        "FINANC",
        "FAEC_TP",
        "REGCT",
        "RACA_COR",
        "ETNIA",
        "SEQUENCIA",
        "REMESSA",
        "AUD_JUST",
        "SIS_JUST",
        "VAL_SH_FED",
        "VAL_SP_FED",
        "VAL_SH_GES",
        "VAL_SP_GES",
        "VAL_UCI",
        "MARCA_UCI",
        "DIAGSEC1",
        "DIAGSEC2",
        "DIAGSEC3",
        "DIAGSEC4",
        "DIAGSEC5",
        "DIAGSEC6",
        "DIAGSEC7",
        "DIAGSEC8",
        "DIAGSEC9",
        "TPDISEC1",
        "TPDISEC2",
        "TPDISEC3",
        "TPDISEC4",
        "TPDISEC5",
        "TPDISEC6",
        "TPDISEC7",
        "TPDISEC8",
        "TPDISEC9",
        "FONTE_ORC",
    ),
    "ER": (
        "SEQUENCIA",
        "REMESSA",
        "CNES",
        "AIH",
        "ANO",
        "MES",
        "DT_INTER",
        "DT_SAIDA",
        "MUN_MOV",
        "UF_ZI",
        "MUN_RES",
        "UF_RES",
        "CO_ERRO",
    ),
}

REQUIRED_CORE_COLUMNS: dict[str, set[str]] = {
    "RJ": {
        "N_AIH",
        "CNES",
        "IDENT",
        "DT_INTER",
        "DT_SAIDA",
        "PROC_REA",
        "VAL_TOT",
        "VAL_SH",
        "VAL_SP",
        "ANO_CMPT",
        "MES_CMPT",
        "ST_SITUAC",
        "ST_BLOQ",
        "ST_MOT_BLO",
    },
    "RD": {
        "N_AIH",
        "CNES",
        "IDENT",
        "DT_INTER",
        "DT_SAIDA",
        "PROC_REA",
        "VAL_TOT",
        "VAL_SH",
        "VAL_SP",
        "ANO_CMPT",
        "MES_CMPT",
    },
    "ER": {"AIH", "CNES", "DT_SAIDA", "CO_ERRO", "ANO", "MES"},
}

DbcReaderFn = Callable[[Path], pa.Table]


@dataclass(frozen=True)
class BronzeFileResult:
    """Resultado auditável da conversão DBC -> Parquet de um arquivo."""

    competencia: str
    competencia_iso: str
    tipo_arquivo: str
    nome_arquivo_dbc: str
    arquivo_dbc_sha256: str
    conversor_versao: str
    caminho_parquet: str | None
    tamanho_parquet_bytes: int
    parquet_sha256: str
    parquet_sha256_resumido: str
    linhas_convertidas: int
    colunas_convertidas: int
    duracao_segundos: float
    status: str
    acao: str
    registro_alterado: bool
    colunas_ausentes: list[str]
    colunas_novas: list[str]
    mensagem_erro: str | None = None


def _default_dbc_reader(path: Path) -> pa.Table:
    return datasuspy.read_dbc(str(path), clean_names=False, trim_ws=True, encoding="latin1")


def _slug_converter(converter_version: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "_", converter_version).strip("_").lower()


def build_bronze_parquet_path(
    bronze_dir: Path,
    tipo_arquivo: str,
    uf: str,
    competencia: str,
    dbc_sha256: str,
    converter_version: str,
) -> Path:
    """Gera caminho versionado imutável para Parquet Bronze (sem sobrescrita silenciosa)."""
    comp = parse_competence(competencia)
    slug = _slug_converter(converter_version)
    filename = f"data__{dbc_sha256[:12]}__{slug}.parquet"
    return bronze_dir / tipo_arquivo.upper() / f"uf={uf.upper()}" / f"competencia={comp}" / filename


def check_schema_drift(
    tipo_arquivo: str, actual_columns: list[str]
) -> tuple[list[str], list[str], list[str]]:
    """Compara colunas reais com o layout conhecido e identifica ausências/novidades."""
    tipo = tipo_arquivo.upper()
    expected = set(EXPECTED_COLUMNS.get(tipo, ()))
    required = REQUIRED_CORE_COLUMNS.get(tipo, set())
    actual = set(actual_columns)

    ausentes = sorted(expected - actual)
    novas = sorted(actual - expected)
    obrigatorias_ausentes = sorted(required - actual)
    return ausentes, novas, obrigatorias_ausentes


def _convert_single_file(
    *,
    settings: Settings,
    store: MetadataStore,
    ingestion: dict[str, Any],
    converter_version: str,
    dbc_reader: DbcReaderFn,
) -> BronzeFileResult:
    tipo = str(ingestion["tipo_arquivo"]).upper()
    uf = str(ingestion["uf"]).upper()
    comp = str(ingestion["competencia"])
    comp_iso = format_competence(comp)
    dbc_name = str(ingestion["nome_arquivo"])
    dbc_path = Path(str(ingestion["caminho_local"]))
    dbc_sha_catalog = str(ingestion["sha256"])

    t0 = time.perf_counter()
    try:
        if not dbc_path.exists():
            raise FileNotFoundError(f"Arquivo DBC não encontrado em disco: {dbc_path}")

        dbc_sha = compute_sha256(dbc_path)
        if dbc_sha_catalog and dbc_sha != dbc_sha_catalog:
            raise ValueError(
                f"Divergência de integridade SHA-256 em {dbc_name}: "
                f"catálogo={dbc_sha_catalog[:12]} vs disco={dbc_sha[:12]}."
            )

        target_parquet = build_bronze_parquet_path(
            bronze_dir=settings.bronze_dir,
            tipo_arquivo=tipo,
            uf=uf,
            competencia=comp,
            dbc_sha256=dbc_sha,
            converter_version=converter_version,
        )

        active = store.get_active_bronze_conversion(tipo, uf, comp)
        if (
            active is not None
            and active["status"] == "ok"
            and active["arquivo_dbc_sha256"] == dbc_sha
            and active["conversor_versao"] == converter_version
            and Path(str(active["caminho_parquet"])) == target_parquet
            and target_parquet.exists()
        ):
            local_pq_sha = compute_sha256(target_parquet)
            if local_pq_sha == active["parquet_sha256"]:
                pq_schema = pq.read_schema(target_parquet)
                ausentes, novas, _ = check_schema_drift(tipo, list(pq_schema.names))
                elapsed = round(time.perf_counter() - t0, 4)
                return BronzeFileResult(
                    competencia=comp,
                    competencia_iso=comp_iso,
                    tipo_arquivo=tipo,
                    nome_arquivo_dbc=dbc_name,
                    arquivo_dbc_sha256=dbc_sha,
                    conversor_versao=converter_version,
                    caminho_parquet=str(target_parquet),
                    tamanho_parquet_bytes=target_parquet.stat().st_size,
                    parquet_sha256=local_pq_sha,
                    parquet_sha256_resumido=local_pq_sha[:12],
                    linhas_convertidas=int(active["linhas_convertidas"]),
                    colunas_convertidas=int(active["colunas_convertidas"]),
                    duracao_segundos=elapsed,
                    status="ok",
                    acao="inalterado_sha256",
                    registro_alterado=False,
                    colunas_ausentes=ausentes,
                    colunas_novas=novas,
                )

        table = dbc_reader(dbc_path)
        ausentes, novas, obrigatorias_ausentes = check_schema_drift(tipo, list(table.column_names))
        if obrigatorias_ausentes:
            raise ValueError(
                f"Colunas obrigatórias ausentes em {dbc_name}: {', '.join(obrigatorias_ausentes)}"
            )

        target_parquet.parent.mkdir(parents=True, exist_ok=True)
        tmp_parquet = target_parquet.with_suffix(".parquet.tmp")
        try:
            pq.write_table(table, tmp_parquet, compression="zstd")
            pq_sha = compute_sha256(tmp_parquet)
            pq_size = tmp_parquet.stat().st_size
            os.replace(tmp_parquet, target_parquet)
        finally:
            if tmp_parquet.exists():
                tmp_parquet.unlink(missing_ok=True)

        elapsed = round(time.perf_counter() - t0, 4)
        had_previous_ok = active is not None and active["status"] == "ok"
        _, changed = store.record_bronze_conversion(
            tipo_arquivo=tipo,
            uf=uf,
            competencia=comp,
            arquivo_dbc_sha256=dbc_sha,
            conversor_versao=converter_version,
            caminho_parquet=target_parquet,
            tamanho_parquet_bytes=pq_size,
            parquet_sha256=pq_sha,
            linhas_convertidas=int(table.num_rows),
            colunas_convertidas=int(table.num_columns),
            duracao_segundos=elapsed,
            status="ok",
            mensagem_erro=None,
        )
        acao = "convertido_nova_versao" if had_previous_ok else "convertido"
        return BronzeFileResult(
            competencia=comp,
            competencia_iso=comp_iso,
            tipo_arquivo=tipo,
            nome_arquivo_dbc=dbc_name,
            arquivo_dbc_sha256=dbc_sha,
            conversor_versao=converter_version,
            caminho_parquet=str(target_parquet),
            tamanho_parquet_bytes=pq_size,
            parquet_sha256=pq_sha,
            parquet_sha256_resumido=pq_sha[:12],
            linhas_convertidas=int(table.num_rows),
            colunas_convertidas=int(table.num_columns),
            duracao_segundos=elapsed,
            status="ok",
            acao=acao,
            registro_alterado=changed,
            colunas_ausentes=ausentes,
            colunas_novas=novas,
        )
    except Exception as exc:
        elapsed = round(time.perf_counter() - t0, 4)
        err_msg = f"{type(exc).__name__}: {exc}"
        _, changed = store.record_bronze_conversion(
            tipo_arquivo=tipo,
            uf=uf,
            competencia=comp,
            arquivo_dbc_sha256=dbc_sha_catalog,
            conversor_versao=converter_version,
            caminho_parquet=dbc_path,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            linhas_convertidas=0,
            colunas_convertidas=0,
            duracao_segundos=elapsed,
            status="erro",
            mensagem_erro=err_msg,
        )
        return BronzeFileResult(
            competencia=comp,
            competencia_iso=comp_iso,
            tipo_arquivo=tipo,
            nome_arquivo_dbc=dbc_name,
            arquivo_dbc_sha256=dbc_sha_catalog,
            conversor_versao=converter_version,
            caminho_parquet=None,
            tamanho_parquet_bytes=0,
            parquet_sha256="",
            parquet_sha256_resumido="-",
            linhas_convertidas=0,
            colunas_convertidas=0,
            duracao_segundos=elapsed,
            status="erro",
            acao="erro_conversao",
            registro_alterado=changed,
            colunas_ausentes=[],
            colunas_novas=[],
            mensagem_erro=err_msg,
        )


def validate_bronze_by_competence(
    results: list[BronzeFileResult],
) -> list[dict[str, Any]]:
    """Executa validações mínimas por competência sobre os Parquets Bronze convertidos."""
    by_comp: dict[str, dict[str, BronzeFileResult]] = {}
    for res in results:
        by_comp.setdefault(res.competencia, {})[res.tipo_arquivo] = res

    validations: list[dict[str, Any]] = []
    con = duckdb.connect()
    try:
        for comp in sorted(by_comp.keys()):
            files = by_comp[comp]
            rj = files.get("RJ")
            rd = files.get("RD")
            er = files.get("ER")

            entry: dict[str, Any] = {
                "competencia": comp,
                "competencia_iso": format_competence(comp),
                "rj_linhas": rj.linhas_convertidas if (rj and rj.status == "ok") else None,
                "rd_linhas": rd.linhas_convertidas if (rd and rd.status == "ok") else None,
                "er_linhas": er.linhas_convertidas if (er and er.status == "ok") else None,
                "schema_drift": {
                    tipo: {
                        "colunas_ausentes": item.colunas_ausentes,
                        "colunas_novas": item.colunas_novas,
                    }
                    for tipo, item in sorted(files.items())
                },
            }

            if rj and rj.status == "ok" and rj.caminho_parquet:
                rj_path = rj.caminho_parquet
                rj_stats = con.execute(
                    """
                    WITH base AS (
                        SELECT
                            TRIM(CAST(N_AIH AS VARCHAR)) AS n_aih,
                            TRIM(CAST(CNES AS VARCHAR)) AS cnes,
                            TRIM(CAST(IDENT AS VARCHAR)) AS ident,
                            TRIM(CAST(DT_SAIDA AS VARCHAR)) AS dt_saida,
                            COALESCE(CAST(VAL_TOT AS DOUBLE), 0.0) AS val_tot,
                            COALESCE(CAST(VAL_SH AS DOUBLE), 0.0) AS val_sh,
                            COALESCE(CAST(VAL_SP AS DOUBLE), 0.0) AS val_sp
                        FROM read_parquet(?)
                    ),
                    keyed AS (
                        SELECT
                            CONCAT(n_aih, '|', cnes, '|', ident, '|', dt_saida) AS conta_key
                        FROM base
                    ),
                    dup_groups AS (
                        SELECT conta_key, COUNT(*) AS cnt
                        FROM keyed
                        GROUP BY conta_key
                        HAVING COUNT(*) > 1
                    )
                    SELECT
                        COUNT(*) AS total_rows,
                        ROUND(SUM(val_tot), 2) AS soma_val_tot,
                        SUM(CASE WHEN val_tot > 0 THEN 1 ELSE 0 END) AS val_tot_pos,
                        SUM(CASE WHEN val_sh = 0 THEN 1 ELSE 0 END) AS val_sh_zero,
                        SUM(CASE WHEN val_sp = 0 THEN 1 ELSE 0 END) AS val_sp_zero,
                        COUNT(DISTINCT n_aih) AS n_aih_distintos,
                        (SELECT COUNT(DISTINCT conta_key) FROM keyed) AS chaves_distintas,
                        (SELECT COUNT(*) FROM dup_groups) AS grupos_duplicados
                    FROM base
                    """,
                    [rj_path],
                ).fetchone()
                total_rj = int(rj_stats[0])
                chaves_rj = int(rj_stats[6])
                entry["rj_validacao"] = {
                    "soma_val_tot": float(rj_stats[1] or 0.0),
                    "val_tot_positivo_qtd": int(rj_stats[2]),
                    "val_tot_positivo_pct": round((rj_stats[2] / total_rj) * 100, 2)
                    if total_rj
                    else 0.0,
                    "val_sh_zerado_pct": round((rj_stats[3] / total_rj) * 100, 2)
                    if total_rj
                    else 0.0,
                    "val_sp_zerado_pct": round((rj_stats[4] / total_rj) * 100, 2)
                    if total_rj
                    else 0.0,
                    "n_aih_distintos": int(rj_stats[5]),
                    "chave_candidata_distintas": chaves_rj,
                    "chave_candidata_duplicatas_linhas": total_rj - chaves_rj,
                    "chave_candidata_duplicatas_grupos": int(rj_stats[7]),
                    "chave_candidata_unica": total_rj == chaves_rj,
                }

            if rd and rd.status == "ok" and rd.caminho_parquet:
                rd_path = rd.caminho_parquet
                rd_stats = con.execute(
                    """
                    WITH base AS (
                        SELECT
                            TRIM(CAST(N_AIH AS VARCHAR)) AS n_aih,
                            TRIM(CAST(CNES AS VARCHAR)) AS cnes,
                            TRIM(CAST(IDENT AS VARCHAR)) AS ident,
                            TRIM(CAST(DT_SAIDA AS VARCHAR)) AS dt_saida,
                            COALESCE(CAST(VAL_TOT AS DOUBLE), 0.0) AS val_tot
                        FROM read_parquet(?)
                    ),
                    keyed AS (
                        SELECT
                            CONCAT(n_aih, '|', cnes, '|', ident, '|', dt_saida) AS conta_key
                        FROM base
                    ),
                    dup_groups AS (
                        SELECT conta_key, COUNT(*) AS cnt
                        FROM keyed
                        GROUP BY conta_key
                        HAVING COUNT(*) > 1
                    )
                    SELECT
                        COUNT(*) AS total_rows,
                        ROUND(SUM(val_tot), 2) AS soma_val_tot,
                        COUNT(DISTINCT n_aih) AS n_aih_distintos,
                        (SELECT COUNT(DISTINCT conta_key) FROM keyed) AS chaves_distintas,
                        (SELECT COUNT(*) FROM dup_groups) AS grupos_duplicados
                    FROM base
                    """,
                    [rd_path],
                ).fetchone()
                total_rd = int(rd_stats[0])
                chaves_rd = int(rd_stats[3])
                entry["rd_validacao"] = {
                    "soma_val_tot": float(rd_stats[1] or 0.0),
                    "n_aih_distintos": int(rd_stats[2]),
                    "chave_candidata_distintas": chaves_rd,
                    "chave_candidata_duplicatas_linhas": total_rd - chaves_rd,
                    "chave_candidata_duplicatas_grupos": int(rd_stats[4]),
                    "chave_candidata_unica": total_rd == chaves_rd,
                }

            if (
                er
                and er.status == "ok"
                and er.caminho_parquet
                and rj
                and rj.status == "ok"
                and rj.caminho_parquet
            ):
                er_stats = con.execute(
                    """
                    WITH er_t AS (
                        SELECT TRIM(CAST(AIH AS VARCHAR)) AS n_aih
                        FROM read_parquet(?)
                    ),
                    rj_t AS (
                        SELECT DISTINCT TRIM(CAST(N_AIH AS VARCHAR)) AS n_aih
                        FROM read_parquet(?)
                    )
                    SELECT
                        COUNT(*) AS er_linhas,
                        COUNT(DISTINCT er_t.n_aih) AS er_naih_distintos,
                        COUNT(DISTINCT CASE WHEN rj_t.n_aih IS NOT NULL THEN er_t.n_aih END)
                            AS er_naih_no_rj,
                        SUM(CASE WHEN rj_t.n_aih IS NOT NULL THEN 1 ELSE 0 END)
                            AS er_linhas_no_rj
                    FROM er_t
                    LEFT JOIN rj_t ON er_t.n_aih = rj_t.n_aih
                    """,
                    [er.caminho_parquet, rj.caminho_parquet],
                ).fetchone()
                er_total = int(er_stats[0])
                er_distinct = int(er_stats[1])
                er_in_rj_distinct = int(er_stats[2])
                er_in_rj_rows = int(er_stats[3])
                entry["er_validacao"] = {
                    "er_naih_distintos": er_distinct,
                    "er_naih_presentes_no_rj": er_in_rj_distinct,
                    "er_naih_presentes_no_rj_pct": round((er_in_rj_distinct / er_distinct) * 100, 2)
                    if er_distinct
                    else 0.0,
                    "er_linhas_presentes_no_rj_pct": round((er_in_rj_rows / er_total) * 100, 2)
                    if er_total
                    else 0.0,
                }

            validations.append(entry)
    finally:
        con.close()

    return validations


def _read_dbf_header_fallback(dbf_bytes: bytes) -> tuple[int, list[str]]:
    """Lê contagem de registros e nomes de campos de cabeçalhos DBF legados do TabWin."""
    if len(dbf_bytes) < 32:
        raise ValueError("Cabeçalho DBF menor que 32 bytes.")
    num_records = int.from_bytes(dbf_bytes[4:8], "little")
    header_len = int.from_bytes(dbf_bytes[8:10], "little")
    fields: list[str] = []
    pos = 32
    while pos + 32 <= min(len(dbf_bytes), header_len) and dbf_bytes[pos] != 0x0D:
        raw_name = dbf_bytes[pos : pos + 11].split(b"\x00", 1)[0]
        name = raw_name.decode("latin-1", errors="replace").strip()
        if name:
            fields.append(name)
        pos += 32
    return num_records, fields


def _inspect_dbf_member(zf: zipfile.ZipFile, actual_name: str) -> dict[str, Any]:
    raw_bytes = zf.read(actual_name)
    with tempfile.NamedTemporaryFile(suffix=".dbf", delete=False) as tmp:
        tmp.write(raw_bytes)
        tmp_path = Path(tmp.name)
    try:
        tbl = datasuspy.read_dbc(str(tmp_path), clean_names=False, trim_ws=True, encoding="latin1")
        return {
            "arquivo": actual_name,
            "linhas": int(tbl.num_rows),
            "campos": list(tbl.column_names),
            "leitor": "datasuspy",
        }
    except Exception:
        num_records, fields = _read_dbf_header_fallback(raw_bytes)
        return {
            "arquivo": actual_name,
            "linhas": num_records,
            "campos": fields,
            "leitor": "dbf_header_fallback",
        }
    finally:
        tmp_path.unlink(missing_ok=True)


def _inspect_cnv_member(zf: zipfile.ZipFile, actual_name: str) -> dict[str, Any]:
    raw_lines = zf.read(actual_name).decode("latin-1", errors="replace").splitlines()
    data_lines = [line for line in raw_lines[1:] if line.strip()]
    return {
        "arquivo": actual_name,
        "linhas_mapeamento": len(data_lines),
        "formato": "TabWin CNV (código -> descrição)",
    }


def inventory_auxiliaries(settings: Settings, store: MetadataStore) -> dict[str, Any]:
    """Inventaria conteúdo útil de TAB_SIH.zip, SIGTAP e CNES (sem realizar joins)."""
    uf = settings.uf.upper()
    inventory: dict[str, Any] = {}

    # 1. TAB_SIH.zip
    tab_meta = store.get_auxiliary_source("SIH_TAB_AUX")
    if tab_meta and tab_meta["status"] == "ok" and tab_meta["caminho_local"]:
        tab_path = Path(str(tab_meta["caminho_local"]))
        if tab_path.exists():
            try:
                with zipfile.ZipFile(tab_path, "r") as zf:
                    names_ci = {n.lower(): n for n in zf.namelist()}
                    dbf_targets = [
                        f"dbf/tcnes{uf.lower()}.dbf",
                        "dbf/tcnesbr.dbf",
                        "dbf/moterro.dbf",
                        "dbf/tb_sigtap.dbf",
                        "dbf/tb_grupo.dbf",
                    ]
                    cnv_targets = [
                        f"cnv/{uf.lower()}_municip.cnv",
                        "cnv/br_municip.cnv",
                        "cnv/motbloqueio.cnv",
                        "cnv/sitbloqueio.cnv",
                    ]
                    tabelas_uteis: list[dict[str, Any]] = []
                    for target in dbf_targets:
                        if actual := names_ci.get(target):
                            try:
                                tabelas_uteis.append(_inspect_dbf_member(zf, actual))
                            except Exception as member_exc:
                                tabelas_uteis.append(
                                    {
                                        "arquivo": actual,
                                        "status": "erro_leitura",
                                        "aviso": f"{type(member_exc).__name__}: {member_exc}",
                                    }
                                )
                    for target in cnv_targets:
                        if actual := names_ci.get(target):
                            tabelas_uteis.append(_inspect_cnv_member(zf, actual))
                    inventory["SIH_TAB_AUX"] = {
                        "status": "ok",
                        "arquivo": tab_path.name,
                        "total_membros_zip": len(zf.namelist()),
                        "conteudo_util": tabelas_uteis,
                    }
            except Exception as exc:
                inventory["SIH_TAB_AUX"] = {
                    "status": "erro_inventario",
                    "arquivo": tab_path.name,
                    "aviso": f"{type(exc).__name__}: {exc}",
                }
        else:
            inventory["SIH_TAB_AUX"] = {"status": "ausente_em_disco"}
    else:
        inventory["SIH_TAB_AUX"] = {
            "status": tab_meta["status"] if tab_meta else "nao_coletado",
            "aviso": tab_meta["aviso"] if tab_meta else None,
        }

    # 2. SIGTAP Tabela Unificada
    sigtap_meta = store.get_auxiliary_source("SIGTAP_UNIFICADA")
    if sigtap_meta and sigtap_meta["status"] == "ok" and sigtap_meta["caminho_local"]:
        sigtap_path = Path(str(sigtap_meta["caminho_local"]))
        if sigtap_path.exists():
            try:
                with zipfile.ZipFile(sigtap_path, "r") as zf:
                    names_ci = {n.lower(): n for n in zf.namelist()}
                    itens: list[dict[str, Any]] = []
                    for data_name, layout_name in (
                        ("tb_procedimento.txt", "tb_procedimento_layout.txt"),
                        ("tb_grupo.txt", "tb_grupo_layout.txt"),
                        ("tb_financiamento.txt", "tb_financiamento_layout.txt"),
                    ):
                        actual_data = names_ci.get(data_name)
                        if not actual_data:
                            continue
                        with zf.open(actual_data) as fh:
                            line_count = sum(1 for _ in fh)
                        fields: list[str] = []
                        if actual_layout := names_ci.get(layout_name):
                            layout_lines = (
                                zf.read(actual_layout)
                                .decode("latin-1", errors="replace")
                                .splitlines()
                            )
                            for row in layout_lines[1:]:
                                if row.strip():
                                    fields.append(row.split(",")[0].strip())
                        itens.append(
                            {
                                "arquivo": actual_data,
                                "linhas": line_count,
                                "campos_layout": fields,
                            }
                        )
                    inventory["SIGTAP_UNIFICADA"] = {
                        "status": "ok",
                        "arquivo": sigtap_path.name,
                        "total_membros_zip": len(zf.namelist()),
                        "conteudo_util": itens,
                    }
            except Exception as exc:
                inventory["SIGTAP_UNIFICADA"] = {
                    "status": "erro_inventario",
                    "arquivo": sigtap_path.name,
                    "aviso": f"{type(exc).__name__}: {exc}",
                }
        else:
            inventory["SIGTAP_UNIFICADA"] = {"status": "ausente_em_disco"}
    else:
        inventory["SIGTAP_UNIFICADA"] = {
            "status": sigtap_meta["status"] if sigtap_meta else "nao_coletado",
            "aviso": sigtap_meta["aviso"] if sigtap_meta else None,
        }

    # 3. CNES Estabelecimentos CSV
    cnes_meta = store.get_auxiliary_source("CNES_ESTABELECIMENTOS")
    if cnes_meta and cnes_meta["status"] == "ok" and cnes_meta["caminho_local"]:
        cnes_path = Path(str(cnes_meta["caminho_local"]))
        if cnes_path.exists():
            try:
                with zipfile.ZipFile(cnes_path, "r") as zf:
                    csv_members = [n for n in zf.namelist() if n.lower().endswith(".csv")]
                    member = csv_members[0] if csv_members else zf.namelist()[0]
                    with zf.open(member) as raw_fh:
                        text_fh = io.TextIOWrapper(raw_fh, encoding="latin-1", errors="replace")
                        reader = csv.reader(text_fh, delimiter=";")
                        header = [col.strip().strip('"') for col in next(reader, [])]
                        idx_uf = header.index("CO_UF") if "CO_UF" in header else None
                        idx_cnes = header.index("CO_CNES") if "CO_CNES" in header else None
                        total_rows = 0
                        sp_rows = 0
                        cnes_sem_zero_esq = 0
                        for row in reader:
                            total_rows += 1
                            if idx_uf is not None and idx_uf < len(row):
                                if row[idx_uf].strip().strip('"') == "35":
                                    sp_rows += 1
                            if idx_cnes is not None and idx_cnes < len(row):
                                if len(row[idx_cnes].strip().strip('"')) < 7:
                                    cnes_sem_zero_esq += 1
                    campos_chave = [
                        c
                        for c in (
                            "CO_CNES",
                            "CO_UNIDADE",
                            "CO_UF",
                            "CO_IBGE",
                            "NO_FANTASIA",
                            "NO_RAZAO_SOCIAL",
                            "TP_GESTAO",
                            "CO_ESFERA_ADMINISTRATIVA",
                            "DS_ESFERA_ADMINISTRATIVA",
                        )
                        if c in header
                    ]
                    inventory["CNES_ESTABELECIMENTOS"] = {
                        "status": "ok",
                        "arquivo": cnes_path.name,
                        "membro_csv": member,
                        "linhas_total_br": total_rows,
                        "linhas_uf_35_sp": sp_rows,
                        "total_colunas": len(header),
                        "campos_chave": campos_chave,
                        "nota_qualidade": (
                            f"{cnes_sem_zero_esq:,} registros com CO_CNES < 7 dígitos "
                            "(sem zeros à esquerda); aplicar LPAD(CO_CNES, 7, '0') na Silver."
                        ),
                    }
            except Exception as exc:
                inventory["CNES_ESTABELECIMENTOS"] = {
                    "status": "erro_inventario",
                    "arquivo": cnes_path.name,
                    "aviso": f"{type(exc).__name__}: {exc}",
                }
        else:
            inventory["CNES_ESTABELECIMENTOS"] = {"status": "ausente_em_disco"}
    else:
        inventory["CNES_ESTABELECIMENTOS"] = {
            "status": cnes_meta["status"] if cnes_meta else "nao_coletado",
            "aviso": cnes_meta["aviso"] if cnes_meta else None,
        }

    return inventory


def run_convert_bronze(
    settings: Settings,
    *,
    competencias: list[str] | None = None,
    converter_version: str = CONVERTER_VERSION,
    dbc_reader: DbcReaderFn | None = None,
    incluir_inventario_aux: bool = True,
) -> dict[str, Any]:
    """Executa a Etapa 3: conversão DBC -> Parquet (Bronze), validações e inventário auxiliar."""
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    reader = dbc_reader or _default_dbc_reader
    comp_filter = sorted({parse_competence(c) for c in competencias}) if competencias else None
    ingestions = store.list_active_ingestions(uf=settings.uf, competencias=comp_filter, status="ok")
    resolved_comps = sorted({str(i["competencia"]) for i in ingestions})

    run_id = store.start_run(
        etapa="convert",
        uf=settings.uf,
        competencia_referencia=settings.competencia_referencia_iso,
        competencias=resolved_comps,
    )

    if not ingestions:
        err_msg = (
            f"Nenhum arquivo bruto ativo encontrado no catálogo para UF={settings.uf}. "
            "Execute 'datx-aih-fila fetch' primeiro."
        )
        store.finish_run(run_id, status="erro", arquivos_processados=0, erro=err_msg)
        raise RuntimeError(err_msg)

    results: list[BronzeFileResult] = []
    total_files = len(ingestions)
    for idx, ingestion in enumerate(ingestions, start=1):
        res = _convert_single_file(
            settings=settings,
            store=store,
            ingestion=ingestion,
            converter_version=converter_version,
            dbc_reader=reader,
        )
        results.append(res)
        pct = min(85, int((idx / total_files) * 85))
        store.update_run_progress(
            run_id,
            progresso_pct=pct,
            etapa_atual=f"convert:{res.nome_arquivo_dbc}",
            arquivos_processados=idx,
        )

    store.update_run_progress(
        run_id,
        progresso_pct=90,
        etapa_atual="convert:validacoes_por_competencia",
        arquivos_processados=total_files,
    )
    validacoes = validate_bronze_by_competence(results)

    inventario_aux: dict[str, Any] = {}
    if incluir_inventario_aux:
        store.update_run_progress(
            run_id,
            progresso_pct=95,
            etapa_atual="convert:inventario_auxiliares",
            arquivos_processados=total_files,
        )
        inventario_aux = inventory_auxiliaries(settings, store)

    erros_arquivos = [
        {
            "competencia": r.competencia_iso,
            "tipo_arquivo": r.tipo_arquivo,
            "nome_arquivo_dbc": r.nome_arquivo_dbc,
            "erro": r.mensagem_erro,
        }
        for r in results
        if r.status != "ok"
    ]
    total_hist, total_active = store.count_bronze_rows()

    totais = {
        "arquivos_avaliados": len(results),
        "convertidos": sum(
            1 for r in results if r.acao in ("convertido", "convertido_nova_versao")
        ),
        "convertidos_nova_versao": sum(1 for r in results if r.acao == "convertido_nova_versao"),
        "inalterados_sha256": sum(1 for r in results if r.acao == "inalterado_sha256"),
        "com_erro": len(erros_arquivos),
        "catalogo_bronze_total_registros": total_hist,
        "catalogo_bronze_ativos": total_active,
    }

    if len(erros_arquivos) == 0:
        run_status = "concluido"
        run_err = None
    elif len(erros_arquivos) < len(results):
        run_status = "concluido_com_erros"
        run_err = f"{len(erros_arquivos)} arquivo(s) falharam na conversão Bronze."
    else:
        run_status = "erro"
        run_err = f"Todos os {len(erros_arquivos)} arquivos falharam na conversão Bronze."

    summary: dict[str, Any] = {
        "run_id": run_id,
        "uf": settings.uf,
        "competencia_referencia": settings.competencia_referencia_iso,
        "conversor_versao": converter_version,
        "competencias": [format_competence(c) for c in resolved_comps],
        "status_execucao": run_status,
        "totais": totais,
        "arquivos_bronze": [asdict(r) for r in results],
        "erros_por_arquivo": erros_arquivos,
        "validacoes_por_competencia": validacoes,
        "inventario_auxiliares": inventario_aux,
    }

    summary_path = settings.bronze_dir / "bronze_validation_summary.json"
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    store.finish_run(
        run_id,
        status=run_status,
        arquivos_processados=total_files,
        resumo={**totais, "erros_por_arquivo": erros_arquivos},
        erro=run_err,
    )
    return summary
