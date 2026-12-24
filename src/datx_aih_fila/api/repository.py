"""Camada de acesso somente leitura (DuckDB + Parquets Gold) para a API interna."""

from __future__ import annotations

import json
import math
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from datx_aih_fila.competence import format_competence, parse_competence
from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256
from datx_aih_fila.pipeline.gold import (
    AVISO_IMPACTO_FINANCEIRO,
    AVISO_PRAZO_FEDERAL,
)
from datx_aih_fila.pipeline.report import REPORT_FILENAME


class DataNotReadyError(RuntimeError):
    """Disparado quando os artefatos Gold necessários ainda não foram gerados."""


class ResourceNotFoundError(LookupError):
    """Disparado quando um recurso solicitado (ex.: CNES ou relatório) não existe."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class InvalidFilterError(ValueError):
    """Disparado quando parâmetros de filtro/ordenação são inválidos."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _sql_lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _serialize_val(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(round(value, 2))
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def _rows_to_dicts(columns: list[str], rows: list[tuple[Any, ...]]) -> list[dict[str, Any]]:
    return [
        {col: _serialize_val(val) for col, val in zip(columns, row, strict=True)}
        for row in rows
    ]


def _build_pagination(page: int, page_size: int, total_items: int) -> dict[str, Any]:
    total_pages = math.ceil(total_items / page_size) if total_items > 0 else 0
    return {
        "page": page,
        "page_size": page_size,
        "total_items": total_items,
        "total_pages": total_pages,
        "has_next": page < total_pages,
        "has_prev": page > 1 and total_pages > 0,
    }


def _validate_value_range(valor_min: float | None, valor_max: float | None) -> None:
    if valor_min is not None and valor_max is not None and valor_min > valor_max:
        raise InvalidFilterError(
            "faixa_valor_invalida",
            (
                f"Parâmetro 'valor_min' ({valor_min}) não pode ser maior "
                f"que 'valor_max' ({valor_max})."
            ),
        )


def _normalize_sort(
    sort_by: str,
    sort_dir: str,
    allowed_columns: dict[str, str],
    tie_breaker: str,
) -> tuple[str, str, str]:
    if sort_by not in allowed_columns:
        valid = ", ".join(sorted(allowed_columns))
        raise InvalidFilterError(
            "ordenacao_invalida",
            f"Campo de ordenação inválido '{sort_by}'. Opções válidas: {valid}.",
        )
    direction = sort_dir.strip().lower()
    if direction not in {"asc", "desc"}:
        raise InvalidFilterError(
            "direcao_ordenacao_invalida",
            f"Direção de ordenação inválida '{sort_dir}'. Use 'asc' ou 'desc'.",
        )
    col_sql = allowed_columns[sort_by]
    order_clause = f"{col_sql} {direction.upper()} NULLS LAST, {tie_breaker}"
    return sort_by, direction, order_clause


HOSPITAL_SORT_COLS = {
    "val_tot_sem_match_exato_no_prazo": "val_tot_sem_match_exato_no_prazo",
    "val_tot_rejeitado": "val_tot_rejeitado",
    "val_tot_sem_match_exato": "val_tot_sem_match_exato",
    "val_contas_unicas_fila_no_prazo": "val_contas_unicas_fila_no_prazo",
    "qtd_rj_total": "qtd_rj_total",
    "qtd_contas_unicas_fila_no_prazo": "qtd_contas_unicas_fila_no_prazo",
    "taxa_recuperacao_exata_pct": "taxa_recuperacao_exata_pct",
    "cnes_nome_fantasia": "cnes_nome_fantasia",
    "cnes": "cnes",
}

MUNICIPALITY_SORT_COLS = {
    "val_tot_sem_match_exato_no_prazo": "val_tot_sem_match_exato_no_prazo",
    "val_tot_rejeitado": "val_tot_rejeitado",
    "val_tot_sem_match_exato": "val_tot_sem_match_exato",
    "qtd_rj_total": "qtd_rj_total",
    "qtd_hospitais_distintos": "qtd_hospitais_distintos",
    "taxa_recuperacao_exata_pct": "taxa_recuperacao_exata_pct",
    "municipio_mov_nome": "municipio_mov_nome",
    "munic_mov": "munic_mov",
}

PROCEDURE_SORT_COLS = {
    "val_tot_sem_match_exato_no_prazo": "val_tot_sem_match_exato_no_prazo",
    "val_tot_rejeitado": "val_tot_rejeitado",
    "val_tot_sem_match_exato": "val_tot_sem_match_exato",
    "qtd_rj_total": "qtd_rj_total",
    "taxa_recuperacao_exata_pct": "taxa_recuperacao_exata_pct",
    "proc_rea_nome": "proc_rea_nome",
    "proc_rea": "proc_rea",
}

ERROR_SORT_COLS = {
    "qtd_rj_total": "qtd_rj_total",
    "val_tot_rejeitado": "val_tot_rejeitado",
    "val_tot_sem_match_exato_no_prazo": "val_tot_sem_match_exato_no_prazo",
    "val_tot_sem_match_exato": "val_tot_sem_match_exato",
    "taxa_recuperacao_exata_pct": "taxa_recuperacao_exata_pct",
    "co_erro_principal": "co_erro_principal",
}

QUEUE_SORT_COLS = {
    "rank_prioridade": "rank_prioridade",
    "val_tot": "val_tot",
    "competencias_restantes": "competencias_restantes",
    "dt_saida": "dt_saida",
    "competencia_rj": "competencia_rj",
    "cnes": "cnes",
    "proc_rea": "proc_rea",
}


class GoldReadRepository:
    """Repositório somente leitura dos artefatos Gold, catálogo de metadados e relatório."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.store = MetadataStore(settings.metadata_db_path)

    @property
    def uf(self) -> str:
        return self.settings.uf

    @property
    def comp_ref_yyyymm(self) -> str:
        return self.settings.competencia_referencia_yyyymm

    @property
    def comp_ref_iso(self) -> str:
        return self.settings.competencia_referencia_iso

    def _resolve_parquet(self, entidade: str) -> Path:
        if self.settings.metadata_db_path.exists():
            rec = self.store.get_active_gold_transformation(
                entidade, self.uf, self.comp_ref_yyyymm
            )
            if rec and rec["status"] == "ok":
                path = Path(str(rec["caminho_parquet"]))
                if path.exists():
                    return path
        for base in (
            self.settings.public_outputs_dir,
            self.settings.operacional_outputs_dir,
            self.settings.deploy_snapshot_dir,
        ):
            fallback = base / f"{entidade}.parquet"
            if fallback.exists():
                return fallback
        raise DataNotReadyError(
            f"Artefato Gold '{entidade}' não encontrado para UF={self.uf}, "
            f"referência={self.comp_ref_iso}. Execute `datx-aih-fila match` primeiro."
        )

    def _load_gold_summary_optional(self) -> dict[str, Any] | None:
        for summary_path in (
            self.settings.gold_dir / "gold_quality_summary.json",
            self.settings.deploy_snapshot_dir / "gold_quality_summary.json",
        ):
            if not summary_path.exists():
                continue
            try:
                data = json.loads(summary_path.read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                continue
            if (
                data.get("uf") == self.uf
                and data.get("competencia_referencia") == self.comp_ref_iso
            ):
                return data
        return None

    def build_meta(self) -> dict[str, Any]:
        summary = self._load_gold_summary_optional()
        return {
            "uf": self.uf,
            "competencia_referencia": self.comp_ref_iso,
            "ultima_comp_rd_observada": (
                summary.get("ultima_comp_rd_observada") if summary else None
            ),
            "gold_regra_versao": summary.get("gold_regra_versao") if summary else None,
            "aviso_prazo_federal": AVISO_PRAZO_FEDERAL,
            "aviso_impacto_financeiro": AVISO_IMPACTO_FINANCEIRO,
        }

    def get_status(self) -> dict[str, Any]:
        summary = self.store.get_status_summary()
        gold_summary = self._load_gold_summary_optional()
        if not summary.get("catalog_initialized") and gold_summary is not None:
            summary["modo_snapshot_deploy"] = True
            summary["total_gold_ativos"] = len(gold_summary.get("entidades_gold", []))
            summary["ultima_comp_rd_observada"] = gold_summary.get("ultima_comp_rd_observada")
        else:
            summary["modo_snapshot_deploy"] = False
            if gold_summary is not None:
                summary["ultima_comp_rd_observada"] = gold_summary.get("ultima_comp_rd_observada")
        report_path = self.settings.resolved_reports_dir / REPORT_FILENAME
        summary["competencia_referencia_configurada"] = self.comp_ref_iso
        summary["competencia_referencia_padrao"] = self.comp_ref_iso
        summary["uf_padrao"] = self.uf
        summary["auth_enabled"] = self.settings.auth_enabled
        summary["allow_web_refresh"] = self.settings.allow_web_refresh
        summary["relatorio_metodologico"] = {
            "disponivel": report_path.exists(),
            "caminho": str(report_path),
            "sha256_resumido": compute_sha256(report_path)[:12] if report_path.exists() else None,
        }
        return summary

    def get_competences(self, *, competencia: str | None = None) -> dict[str, Any]:
        comp_pq = self._resolve_parquet("mart_resumo_competencia")
        where_parts: list[str] = []
        params: list[Any] = []
        if competencia:
            try:
                comp_norm = parse_competence(competencia)
            except ValueError as exc:
                raise InvalidFilterError("competencia_invalida", str(exc)) from exc
            where_parts.append("competencia_rj = ?")
            params.append(comp_norm)
        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        con = duckdb.connect()
        try:
            rel = con.execute(
                f"""
                SELECT *
                FROM read_parquet({_sql_lit(str(comp_pq))}, hive_partitioning=false)
                {where_sql}
                ORDER BY competencia_rj ASC
                """,
                params,
            )
            cols = [d[0] for d in rel.description]
            items = _rows_to_dicts(cols, rel.fetchall())
        finally:
            con.close()
        return {
            "meta": self.build_meta(),
            "total_items": len(items),
            "items": items,
        }

    def get_resumo_geral(self) -> dict[str, Any]:
        summary = self._load_gold_summary_optional()
        if summary is None:
            raise DataNotReadyError(
                f"Resumo Gold não encontrado para UF={self.uf}, referência={self.comp_ref_iso}. "
                "Execute `datx-aih-fila match` primeiro."
            )
        comp_res = self.get_competences()
        faixas_res = self.get_deadline_buckets()
        return {
            "meta": self.build_meta(),
            "reconciliacao_silver_gold": summary["reconciliacao_silver_gold"],
            "valores_separados_eventos_rj": summary["valores_separados_eventos_rj"],
            "visao_contas_unicas_deduplicadas": summary["visao_contas_unicas_deduplicadas"],
            "fila_operacional_resumo": summary["fila_operacional_resumo"],
            "coortes_por_competencia": comp_res["items"],
            "distribuicao_faixa_prazo": faixas_res["items"],
        }

    def get_hospitals(
        self,
        *,
        cnes: str | None = None,
        municipio: str | None = None,
        valor_min: float | None = None,
        valor_max: float | None = None,
        q: str | None = None,
        page: int = 1,
        page_size: int = 50,
        sort_by: str = "val_tot_sem_match_exato_no_prazo",
        sort_dir: str = "desc",
    ) -> dict[str, Any]:
        _validate_value_range(valor_min, valor_max)
        sort_by_norm, sort_dir_norm, order_sql = _normalize_sort(
            sort_by, sort_dir, HOSPITAL_SORT_COLS, "cnes ASC"
        )
        pq_path = self._resolve_parquet("mart_agregado_hospital")

        where_parts: list[str] = []
        params: list[Any] = []
        if cnes:
            cleaned = cnes.strip()
            if cleaned.isdigit():
                where_parts.append("cnes = ?")
                params.append(cleaned.zfill(7))
            else:
                where_parts.append("UPPER(COALESCE(cnes_nome_fantasia, '')) LIKE ?")
                params.append(f"%{cleaned.upper()}%")
        if municipio:
            cleaned = municipio.strip()
            if cleaned.isdigit():
                where_parts.append("munic_mov = ?")
                params.append(cleaned.zfill(6))
            else:
                where_parts.append("UPPER(COALESCE(municipio_mov_nome, '')) LIKE ?")
                params.append(f"%{cleaned.upper()}%")
        if valor_min is not None:
            where_parts.append("val_tot_sem_match_exato_no_prazo >= ?")
            params.append(valor_min)
        if valor_max is not None:
            where_parts.append("val_tot_sem_match_exato_no_prazo <= ?")
            params.append(valor_max)
        if q:
            like = f"%{q.strip().upper()}%"
            where_parts.append(
                "(cnes LIKE ? OR UPPER(COALESCE(cnes_nome_fantasia, '')) LIKE ? "
                "OR UPPER(COALESCE(municipio_mov_nome, '')) LIKE ?)"
            )
            params.extend([like, like, like])

        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        offset = (page - 1) * page_size
        con = duckdb.connect()
        try:
            total = int(
                con.execute(
                    f"SELECT COUNT(*) FROM read_parquet({_sql_lit(str(pq_path))}, "
                    f"hive_partitioning=false) {where_sql}",
                    params,
                ).fetchone()[0]
            )
            rel = con.execute(
                f"""
                SELECT *
                FROM read_parquet({_sql_lit(str(pq_path))}, hive_partitioning=false)
                {where_sql}
                ORDER BY {order_sql}
                LIMIT ? OFFSET ?
                """,
                [*params, page_size, offset],
            )
            cols = [d[0] for d in rel.description]
            items = _rows_to_dicts(cols, rel.fetchall())
        finally:
            con.close()

        return {
            "meta": self.build_meta(),
            "pagination": _build_pagination(page, page_size, total),
            "sort": {"sort_by": sort_by_norm, "sort_dir": sort_dir_norm},
            "filters": {
                "cnes": cnes,
                "municipio": municipio,
                "valor_min": valor_min,
                "valor_max": valor_max,
                "q": q,
            },
            "items": items,
        }

    def get_hospital_detail(self, cnes: str) -> dict[str, Any]:
        cleaned = cnes.strip()
        if not cleaned.isdigit() or len(cleaned) > 7:
            raise InvalidFilterError(
                "cnes_invalido",
                f"Código CNES inválido '{cnes}'. Informe até 7 dígitos numéricos.",
            )
        cnes_norm = cleaned.zfill(7)

        hosp_pq = self._resolve_parquet("mart_agregado_hospital")
        fact_pq = self._resolve_parquet("fct_aih_rejeitada_ciclo")
        fila_pq = self._resolve_parquet("mart_fila_operacional")

        con = duckdb.connect()
        try:
            rel_h = con.execute(
                f"""
                SELECT *
                FROM read_parquet({_sql_lit(str(hosp_pq))}, hive_partitioning=false)
                WHERE cnes = ?
                LIMIT 1
                """,
                [cnes_norm],
            )
            h_cols = [d[0] for d in rel_h.description]
            h_rows = rel_h.fetchall()
            if not h_rows:
                raise ResourceNotFoundError(
                    "hospital_nao_encontrado",
                    f"Hospital CNES '{cnes_norm}' não encontrado na camada Gold ({self.uf}).",
                )
            hospital = _rows_to_dicts(h_cols, h_rows)[0]

            # Resumo da fila operacional para este hospital (agregado, sem n_aih)
            fila_row = con.execute(
                f"""
                SELECT
                    COUNT(*)::BIGINT AS qtd_contas_fila,
                    CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)) AS val_tot_fila,
                    SUM(CASE WHEN dentro_prazo_estimado THEN 1 ELSE 0 END)::BIGINT
                        AS qtd_dentro_prazo,
                    CAST(
                        COALESCE(SUM(CASE WHEN dentro_prazo_estimado THEN val_tot ELSE 0 END), 0)
                        AS DECIMAL(16, 2)
                    ) AS val_tot_dentro_prazo,
                    SUM(CASE WHEN NOT dentro_prazo_estimado THEN 1 ELSE 0 END)::BIGINT
                        AS qtd_vencido_recente_1_comp,
                    CAST(
                        COALESCE(
                            SUM(CASE WHEN NOT dentro_prazo_estimado THEN val_tot ELSE 0 END),
                            0
                        ) AS DECIMAL(16, 2)
                    ) AS val_tot_vencido_recente_1_comp,
                    SUM(CASE WHEN flag_aprovada_em_rd_anterior THEN 1 ELSE 0 END)::BIGINT
                        AS qtd_alerta_aprovada_rd_anterior
                FROM read_parquet({_sql_lit(str(fila_pq))}, hive_partitioning=false)
                WHERE cnes = ?
                """,
                [cnes_norm],
            ).fetchone()
            fila_resumo = {
                "qtd_contas_fila": int(fila_row[0]),
                "val_tot_fila": _serialize_val(fila_row[1]),
                "qtd_dentro_prazo": int(fila_row[2]),
                "val_tot_dentro_prazo": _serialize_val(fila_row[3]),
                "qtd_vencido_recente_1_comp": int(fila_row[4]),
                "val_tot_vencido_recente_1_comp": _serialize_val(fila_row[5]),
                "qtd_alerta_aprovada_rd_anterior": int(fila_row[6]),
            }

            # Série por competência do hospital (com censura à direita)
            rel_comp = con.execute(
                f"""
                SELECT
                    competencia_rj_iso,
                    MAX(competencias_futuras_observadas) AS competencias_futuras_observadas,
                    MAX(nivel_censura_direita) AS nivel_censura_direita,
                    COUNT(*)::BIGINT AS qtd_rj_total,
                    SUM(CASE WHEN status_match = 'match_exato' THEN 1 ELSE 0 END)::BIGINT
                        AS qtd_match_exato,
                    SUM(CASE WHEN status_match <> 'match_exato' THEN 1 ELSE 0 END)::BIGINT
                        AS qtd_sem_match_exato,
                    ROUND(
                        100.0 * SUM(CASE WHEN status_match = 'match_exato' THEN 1 ELSE 0 END)
                        / NULLIF(COUNT(*), 0),
                        2
                    ) AS taxa_recuperacao_exata_pct,
                    CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)) AS val_tot_rejeitado,
                    CAST(
                        COALESCE(
                            SUM(
                                CASE
                                    WHEN status_match <> 'match_exato' AND dentro_prazo_estimado
                                    THEN val_tot ELSE 0
                                END
                            ),
                            0
                        ) AS DECIMAL(16, 2)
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
                        ) AS DECIMAL(16, 2)
                    ) AS val_tot_sem_match_exato_vencido
                FROM read_parquet({_sql_lit(str(fact_pq))}, hive_partitioning=false)
                WHERE cnes = ?
                GROUP BY competencia_rj, competencia_rj_iso
                ORDER BY competencia_rj ASC
                """,
                [cnes_norm],
            )
            por_competencia = _rows_to_dicts(
                [d[0] for d in rel_comp.description], rel_comp.fetchall()
            )

            # Distribuição por faixa de prazo do hospital
            rel_faixa = con.execute(
                f"""
                SELECT
                    faixa_prazo,
                    dentro_prazo_estimado,
                    COUNT(*)::BIGINT AS qtd_rj_total,
                    SUM(CASE WHEN status_match <> 'match_exato' THEN 1 ELSE 0 END)::BIGINT
                        AS qtd_sem_match_exato,
                    CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)) AS val_tot_rejeitado,
                    CAST(
                        COALESCE(
                            SUM(CASE WHEN status_match <> 'match_exato' THEN val_tot ELSE 0 END),
                            0
                        ) AS DECIMAL(16, 2)
                    ) AS val_tot_sem_match_exato
                FROM read_parquet({_sql_lit(str(fact_pq))}, hive_partitioning=false)
                WHERE cnes = ?
                GROUP BY faixa_prazo, dentro_prazo_estimado
                ORDER BY
                    CASE
                        WHEN faixa_prazo = 'critico_0_comp' THEN 1
                        WHEN faixa_prazo = 'urgente_1_comp' THEN 2
                        WHEN faixa_prazo = 'atencao_2_3_comp' THEN 3
                        WHEN faixa_prazo = 'folga_4_5_comp' THEN 4
                        ELSE 5
                    END ASC
                """,
                [cnes_norm],
            )
            por_faixa_prazo = _rows_to_dicts(
                [d[0] for d in rel_faixa.description], rel_faixa.fetchall()
            )

            # Top 15 procedimentos do hospital
            rel_proc = con.execute(
                f"""
                SELECT
                    proc_rea,
                    COALESCE(MAX(proc_rea_nome), 'SEM DESCRICAO NA SIGTAP') AS proc_rea_nome,
                    COUNT(*)::BIGINT AS qtd_rj_total,
                    SUM(CASE WHEN status_match <> 'match_exato' THEN 1 ELSE 0 END)::BIGINT
                        AS qtd_sem_match_exato,
                    CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)) AS val_tot_rejeitado,
                    CAST(
                        COALESCE(
                            SUM(
                                CASE
                                    WHEN status_match <> 'match_exato' AND dentro_prazo_estimado
                                    THEN val_tot ELSE 0
                                END
                            ),
                            0
                        ) AS DECIMAL(16, 2)
                    ) AS val_tot_sem_match_exato_no_prazo
                FROM read_parquet({_sql_lit(str(fact_pq))}, hive_partitioning=false)
                WHERE cnes = ?
                GROUP BY proc_rea
                ORDER BY val_tot_sem_match_exato_no_prazo DESC, qtd_rj_total DESC, proc_rea ASC
                LIMIT 15
                """,
                [cnes_norm],
            )
            top_procedimentos = _rows_to_dicts(
                [d[0] for d in rel_proc.description], rel_proc.fetchall()
            )

            # Top 15 erros do hospital
            rel_err = con.execute(
                f"""
                SELECT
                    COALESCE(er_erro_principal_codigo, 'SEM_ER') AS co_erro_principal,
                    COALESCE(MAX(er_erro_principal_desc), 'SEM DESCRICAO NO MOTERRO')
                        AS co_erro_principal_desc,
                    COUNT(*)::BIGINT AS qtd_rj_total,
                    SUM(CASE WHEN status_match = 'match_exato' THEN 1 ELSE 0 END)::BIGINT
                        AS qtd_match_exato,
                    CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)) AS val_tot_rejeitado,
                    CAST(
                        COALESCE(
                            SUM(
                                CASE
                                    WHEN status_match <> 'match_exato' AND dentro_prazo_estimado
                                    THEN val_tot ELSE 0
                                END
                            ),
                            0
                        ) AS DECIMAL(16, 2)
                    ) AS val_tot_sem_match_exato_no_prazo
                FROM read_parquet({_sql_lit(str(fact_pq))}, hive_partitioning=false)
                WHERE cnes = ?
                GROUP BY COALESCE(er_erro_principal_codigo, 'SEM_ER')
                ORDER BY qtd_rj_total DESC, val_tot_rejeitado DESC, co_erro_principal ASC
                LIMIT 15
                """,
                [cnes_norm],
            )
            top_erros = _rows_to_dicts([d[0] for d in rel_err.description], rel_err.fetchall())
        finally:
            con.close()

        return {
            "meta": self.build_meta(),
            "hospital": hospital,
            "fila_resumo": fila_resumo,
            "por_competencia": por_competencia,
            "por_faixa_prazo": por_faixa_prazo,
            "top_procedimentos": top_procedimentos,
            "top_erros": top_erros,
        }

    def get_municipalities(
        self,
        *,
        municipio: str | None = None,
        valor_min: float | None = None,
        valor_max: float | None = None,
        q: str | None = None,
        page: int = 1,
        page_size: int = 50,
        sort_by: str = "val_tot_sem_match_exato_no_prazo",
        sort_dir: str = "desc",
    ) -> dict[str, Any]:
        _validate_value_range(valor_min, valor_max)
        sort_by_norm, sort_dir_norm, order_sql = _normalize_sort(
            sort_by, sort_dir, MUNICIPALITY_SORT_COLS, "munic_mov ASC"
        )
        pq_path = self._resolve_parquet("mart_agregado_municipio")

        where_parts: list[str] = []
        params: list[Any] = []
        if municipio:
            cleaned = municipio.strip()
            if cleaned.isdigit():
                where_parts.append("munic_mov = ?")
                params.append(cleaned.zfill(6))
            else:
                where_parts.append("UPPER(COALESCE(municipio_mov_nome, '')) LIKE ?")
                params.append(f"%{cleaned.upper()}%")
        if valor_min is not None:
            where_parts.append("val_tot_sem_match_exato_no_prazo >= ?")
            params.append(valor_min)
        if valor_max is not None:
            where_parts.append("val_tot_sem_match_exato_no_prazo <= ?")
            params.append(valor_max)
        if q:
            like = f"%{q.strip().upper()}%"
            where_parts.append(
                "(munic_mov LIKE ? OR UPPER(COALESCE(municipio_mov_nome, '')) LIKE ?)"
            )
            params.extend([like, like])

        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        offset = (page - 1) * page_size
        con = duckdb.connect()
        try:
            total = int(
                con.execute(
                    f"SELECT COUNT(*) FROM read_parquet({_sql_lit(str(pq_path))}, "
                    f"hive_partitioning=false) {where_sql}",
                    params,
                ).fetchone()[0]
            )
            rel = con.execute(
                f"""
                SELECT *
                FROM read_parquet({_sql_lit(str(pq_path))}, hive_partitioning=false)
                {where_sql}
                ORDER BY {order_sql}
                LIMIT ? OFFSET ?
                """,
                [*params, page_size, offset],
            )
            items = _rows_to_dicts([d[0] for d in rel.description], rel.fetchall())
        finally:
            con.close()

        return {
            "meta": self.build_meta(),
            "pagination": _build_pagination(page, page_size, total),
            "sort": {"sort_by": sort_by_norm, "sort_dir": sort_dir_norm},
            "filters": {
                "municipio": municipio,
                "valor_min": valor_min,
                "valor_max": valor_max,
                "q": q,
            },
            "items": items,
        }

    def get_procedures(
        self,
        *,
        procedimento: str | None = None,
        grupo: str | None = None,
        complexidade: str | None = None,
        valor_min: float | None = None,
        valor_max: float | None = None,
        q: str | None = None,
        page: int = 1,
        page_size: int = 50,
        sort_by: str = "val_tot_sem_match_exato_no_prazo",
        sort_dir: str = "desc",
    ) -> dict[str, Any]:
        _validate_value_range(valor_min, valor_max)
        sort_by_norm, sort_dir_norm, order_sql = _normalize_sort(
            sort_by, sort_dir, PROCEDURE_SORT_COLS, "proc_rea ASC"
        )
        pq_path = self._resolve_parquet("mart_agregado_procedimento")

        where_parts: list[str] = []
        params: list[Any] = []
        if procedimento:
            cleaned = procedimento.strip()
            if cleaned.isdigit():
                where_parts.append("proc_rea = ?")
                params.append(cleaned.zfill(10))
            else:
                where_parts.append("UPPER(COALESCE(proc_rea_nome, '')) LIKE ?")
                params.append(f"%{cleaned.upper()}%")
        if grupo:
            cleaned = grupo.strip()
            if cleaned.isdigit():
                where_parts.append("proc_rea_grupo_codigo = ?")
                params.append(cleaned.zfill(2))
            else:
                where_parts.append("UPPER(COALESCE(proc_rea_grupo_nome, '')) LIKE ?")
                params.append(f"%{cleaned.upper()}%")
        if complexidade:
            where_parts.append("complex = ?")
            params.append(complexidade.strip().zfill(2))
        if valor_min is not None:
            where_parts.append("val_tot_sem_match_exato_no_prazo >= ?")
            params.append(valor_min)
        if valor_max is not None:
            where_parts.append("val_tot_sem_match_exato_no_prazo <= ?")
            params.append(valor_max)
        if q:
            like = f"%{q.strip().upper()}%"
            where_parts.append(
                "(proc_rea LIKE ? OR UPPER(COALESCE(proc_rea_nome, '')) LIKE ? "
                "OR UPPER(COALESCE(proc_rea_grupo_nome, '')) LIKE ?)"
            )
            params.extend([like, like, like])

        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        offset = (page - 1) * page_size
        con = duckdb.connect()
        try:
            total = int(
                con.execute(
                    f"SELECT COUNT(*) FROM read_parquet({_sql_lit(str(pq_path))}, "
                    f"hive_partitioning=false) {where_sql}",
                    params,
                ).fetchone()[0]
            )
            rel = con.execute(
                f"""
                SELECT *
                FROM read_parquet({_sql_lit(str(pq_path))}, hive_partitioning=false)
                {where_sql}
                ORDER BY {order_sql}
                LIMIT ? OFFSET ?
                """,
                [*params, page_size, offset],
            )
            items = _rows_to_dicts([d[0] for d in rel.description], rel.fetchall())
        finally:
            con.close()

        return {
            "meta": self.build_meta(),
            "pagination": _build_pagination(page, page_size, total),
            "sort": {"sort_by": sort_by_norm, "sort_dir": sort_dir_norm},
            "filters": {
                "procedimento": procedimento,
                "grupo": grupo,
                "complexidade": complexidade,
                "valor_min": valor_min,
                "valor_max": valor_max,
                "q": q,
            },
            "items": items,
        }

    def get_errors(
        self,
        *,
        erro: str | None = None,
        valor_min: float | None = None,
        valor_max: float | None = None,
        q: str | None = None,
        page: int = 1,
        page_size: int = 50,
        sort_by: str = "qtd_rj_total",
        sort_dir: str = "desc",
    ) -> dict[str, Any]:
        _validate_value_range(valor_min, valor_max)
        sort_by_norm, sort_dir_norm, order_sql = _normalize_sort(
            sort_by, sort_dir, ERROR_SORT_COLS, "co_erro_principal ASC"
        )
        pq_path = self._resolve_parquet("mart_agregado_erro")

        where_parts: list[str] = []
        params: list[Any] = []
        if erro:
            cleaned = erro.strip().upper()
            if cleaned.isdigit() or cleaned == "SEM_ER":
                where_parts.append("co_erro_principal = ?")
                params.append(cleaned)
            else:
                where_parts.append("UPPER(COALESCE(co_erro_principal_desc, '')) LIKE ?")
                params.append(f"%{cleaned}%")
        if valor_min is not None:
            where_parts.append("val_tot_rejeitado >= ?")
            params.append(valor_min)
        if valor_max is not None:
            where_parts.append("val_tot_rejeitado <= ?")
            params.append(valor_max)
        if q:
            like = f"%{q.strip().upper()}%"
            where_parts.append(
                "(co_erro_principal LIKE ? OR UPPER(COALESCE(co_erro_principal_desc, '')) LIKE ?)"
            )
            params.extend([like, like])

        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        offset = (page - 1) * page_size
        con = duckdb.connect()
        try:
            total = int(
                con.execute(
                    f"SELECT COUNT(*) FROM read_parquet({_sql_lit(str(pq_path))}, "
                    f"hive_partitioning=false) {where_sql}",
                    params,
                ).fetchone()[0]
            )
            rel = con.execute(
                f"""
                SELECT *
                FROM read_parquet({_sql_lit(str(pq_path))}, hive_partitioning=false)
                {where_sql}
                ORDER BY {order_sql}
                LIMIT ? OFFSET ?
                """,
                [*params, page_size, offset],
            )
            items = _rows_to_dicts([d[0] for d in rel.description], rel.fetchall())
        finally:
            con.close()

        return {
            "meta": self.build_meta(),
            "pagination": _build_pagination(page, page_size, total),
            "sort": {"sort_by": sort_by_norm, "sort_dir": sort_dir_norm},
            "filters": {
                "erro": erro,
                "valor_min": valor_min,
                "valor_max": valor_max,
                "q": q,
            },
            "items": items,
        }

    def get_deadline_buckets(
        self,
        *,
        faixa_prazo: str | None = None,
        dentro_prazo: bool | None = None,
    ) -> dict[str, Any]:
        pq_path = self._resolve_parquet("mart_agregado_faixa_prazo")
        where_parts: list[str] = []
        params: list[Any] = []
        if faixa_prazo:
            where_parts.append("faixa_prazo = ?")
            params.append(faixa_prazo.strip())
        if dentro_prazo is not None:
            where_parts.append("dentro_prazo_estimado = ?")
            params.append(dentro_prazo)
        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        con = duckdb.connect()
        try:
            rel = con.execute(
                f"""
                SELECT *
                FROM read_parquet({_sql_lit(str(pq_path))}, hive_partitioning=false)
                {where_sql}
                ORDER BY ordem_faixa ASC
                """,
                params,
            )
            items = _rows_to_dicts([d[0] for d in rel.description], rel.fetchall())
        finally:
            con.close()

        return {
            "meta": self.build_meta(),
            "total_items": len(items),
            "items": items,
        }

    def _build_queue_where(
        self,
        *,
        cnes: str | None = None,
        hospital: str | None = None,
        municipio: str | None = None,
        procedimento: str | None = None,
        competencia: str | None = None,
        erro: str | None = None,
        faixa_prazo: str | None = None,
        status_match: str | None = None,
        dentro_prazo: bool | None = None,
        apenas_sem_alerta_rd_anterior: bool | None = None,
        valor_min: float | None = None,
        valor_max: float | None = None,
        q: str | None = None,
    ) -> tuple[str, list[Any], str | None]:
        _validate_value_range(valor_min, valor_max)
        where_parts: list[str] = []
        params: list[Any] = []
        comp_iso: str | None = None

        hosp_filter = cnes or hospital
        if hosp_filter:
            cleaned = hosp_filter.strip()
            if cleaned.isdigit():
                where_parts.append("cnes = ?")
                params.append(cleaned.zfill(7))
            else:
                where_parts.append("UPPER(COALESCE(cnes_nome_fantasia, '')) LIKE ?")
                params.append(f"%{cleaned.upper()}%")
        if municipio:
            cleaned = municipio.strip()
            if cleaned.isdigit():
                where_parts.append("munic_mov = ?")
                params.append(cleaned.zfill(6))
            else:
                where_parts.append("UPPER(COALESCE(municipio_mov_nome, '')) LIKE ?")
                params.append(f"%{cleaned.upper()}%")
        if procedimento:
            cleaned = procedimento.strip()
            if cleaned.isdigit():
                where_parts.append("proc_rea = ?")
                params.append(cleaned.zfill(10))
            else:
                where_parts.append("UPPER(COALESCE(proc_rea_nome, '')) LIKE ?")
                params.append(f"%{cleaned.upper()}%")
        if competencia:
            try:
                comp_norm = parse_competence(competencia)
            except ValueError as exc:
                raise InvalidFilterError("competencia_invalida", str(exc)) from exc
            comp_iso = format_competence(comp_norm)
            where_parts.append("competencia_rj = ?")
            params.append(comp_norm)
        if erro:
            cleaned = erro.strip().upper()
            if cleaned.isdigit():
                where_parts.append("er_erro_principal_codigo = ?")
                params.append(cleaned)
            else:
                where_parts.append("UPPER(COALESCE(er_erro_principal_desc, '')) LIKE ?")
                params.append(f"%{cleaned}%")
        if faixa_prazo:
            fp = faixa_prazo.strip()
            where_parts.append("(faixa_prazo = ? OR subfaixa_fila = ?)")
            params.extend([fp, fp])
        if status_match:
            where_parts.append("status_match = ?")
            params.append(status_match.strip())
        if dentro_prazo is not None:
            where_parts.append("dentro_prazo_estimado = ?")
            params.append(dentro_prazo)
        if apenas_sem_alerta_rd_anterior:
            where_parts.append("flag_aprovada_em_rd_anterior = FALSE")
        if valor_min is not None:
            where_parts.append("val_tot >= ?")
            params.append(valor_min)
        if valor_max is not None:
            where_parts.append("val_tot <= ?")
            params.append(valor_max)
        if q:
            like = f"%{q.strip().upper()}%"
            where_parts.append(
                "(cnes LIKE ? OR UPPER(COALESCE(cnes_nome_fantasia, '')) LIKE ? "
                "OR UPPER(COALESCE(municipio_mov_nome, '')) LIKE ? "
                "OR proc_rea LIKE ? OR UPPER(COALESCE(proc_rea_nome, '')) LIKE ? "
                "OR COALESCE(er_erro_principal_codigo, '') LIKE ? "
                "OR UPPER(COALESCE(er_erro_principal_desc, '')) LIKE ? "
                "OR n_aih LIKE ?)"
            )
            params.extend([like] * 8)

        where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        return where_sql, params, comp_iso

    def get_queue(
        self,
        *,
        cnes: str | None = None,
        hospital: str | None = None,
        municipio: str | None = None,
        procedimento: str | None = None,
        competencia: str | None = None,
        erro: str | None = None,
        faixa_prazo: str | None = None,
        status_match: str | None = None,
        dentro_prazo: bool | None = None,
        apenas_sem_alerta_rd_anterior: bool | None = None,
        valor_min: float | None = None,
        valor_max: float | None = None,
        q: str | None = None,
        page: int = 1,
        page_size: int = 50,
        sort_by: str = "rank_prioridade",
        sort_dir: str = "asc",
    ) -> dict[str, Any]:
        where_sql, params, comp_iso = self._build_queue_where(
            cnes=cnes,
            hospital=hospital,
            municipio=municipio,
            procedimento=procedimento,
            competencia=competencia,
            erro=erro,
            faixa_prazo=faixa_prazo,
            status_match=status_match,
            dentro_prazo=dentro_prazo,
            apenas_sem_alerta_rd_anterior=apenas_sem_alerta_rd_anterior,
            valor_min=valor_min,
            valor_max=valor_max,
            q=q,
        )
        sort_by_norm, sort_dir_norm, order_sql = _normalize_sort(
            sort_by, sort_dir, QUEUE_SORT_COLS, "rank_prioridade ASC"
        )
        pq_path = self._resolve_parquet("mart_fila_operacional")
        offset = (page - 1) * page_size
        con = duckdb.connect()
        try:
            agg_row = con.execute(
                f"""
                SELECT
                    COUNT(*)::BIGINT,
                    CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)),
                    SUM(CASE WHEN dentro_prazo_estimado THEN 1 ELSE 0 END)::BIGINT,
                    CAST(
                        COALESCE(SUM(CASE WHEN dentro_prazo_estimado THEN val_tot ELSE 0 END), 0)
                        AS DECIMAL(16, 2)
                    ),
                    SUM(CASE WHEN NOT dentro_prazo_estimado THEN 1 ELSE 0 END)::BIGINT,
                    CAST(
                        COALESCE(
                            SUM(CASE WHEN NOT dentro_prazo_estimado THEN val_tot ELSE 0 END),
                            0
                        ) AS DECIMAL(16, 2)
                    ),
                    SUM(CASE WHEN flag_aprovada_em_rd_anterior THEN 1 ELSE 0 END)::BIGINT
                FROM read_parquet({_sql_lit(str(pq_path))}, hive_partitioning=false)
                {where_sql}
                """,
                params,
            ).fetchone()
            total = int(agg_row[0])
            totais_filtrados = {
                "qtd_contas": total,
                "val_tot_filtrado": _serialize_val(agg_row[1]),
                "qtd_dentro_prazo": int(agg_row[2]),
                "val_tot_dentro_prazo": _serialize_val(agg_row[3]),
                "qtd_vencido_recente_1_comp": int(agg_row[4]),
                "val_tot_vencido_recente_1_comp": _serialize_val(agg_row[5]),
                "qtd_alerta_aprovada_rd_anterior": int(agg_row[6]),
            }

            rel = con.execute(
                f"""
                SELECT *
                FROM read_parquet({_sql_lit(str(pq_path))}, hive_partitioning=false)
                {where_sql}
                ORDER BY {order_sql}
                LIMIT ? OFFSET ?
                """,
                [*params, page_size, offset],
            )
            items = _rows_to_dicts([d[0] for d in rel.description], rel.fetchall())
        finally:
            con.close()

        return {
            "meta": self.build_meta(),
            "pagination": _build_pagination(page, page_size, total),
            "sort": {"sort_by": sort_by_norm, "sort_dir": sort_dir_norm},
            "filters": {
                "cnes": cnes,
                "hospital": hospital,
                "municipio": municipio,
                "procedimento": procedimento,
                "competencia": comp_iso,
                "erro": erro,
                "faixa_prazo": faixa_prazo,
                "status_match": status_match,
                "dentro_prazo": dentro_prazo,
                "apenas_sem_alerta_rd_anterior": apenas_sem_alerta_rd_anterior,
                "valor_min": valor_min,
                "valor_max": valor_max,
                "q": q,
            },
            "totais_filtrados": totais_filtrados,
            "items": items,
        }

    def get_queue_export_rows(
        self,
        *,
        cnes: str | None = None,
        hospital: str | None = None,
        municipio: str | None = None,
        procedimento: str | None = None,
        competencia: str | None = None,
        erro: str | None = None,
        faixa_prazo: str | None = None,
        status_match: str | None = None,
        dentro_prazo: bool | None = None,
        apenas_sem_alerta_rd_anterior: bool | None = None,
        valor_min: float | None = None,
        valor_max: float | None = None,
        q: str | None = None,
        sort_by: str = "rank_prioridade",
        sort_dir: str = "asc",
    ) -> list[dict[str, Any]]:
        """Retorna todas as linhas filtradas da fila operacional para exportação CSV."""
        where_sql, params, _comp_iso = self._build_queue_where(
            cnes=cnes,
            hospital=hospital,
            municipio=municipio,
            procedimento=procedimento,
            competencia=competencia,
            erro=erro,
            faixa_prazo=faixa_prazo,
            status_match=status_match,
            dentro_prazo=dentro_prazo,
            apenas_sem_alerta_rd_anterior=apenas_sem_alerta_rd_anterior,
            valor_min=valor_min,
            valor_max=valor_max,
            q=q,
        )
        _sb, _sd, order_sql = _normalize_sort(
            sort_by, sort_dir, QUEUE_SORT_COLS, "rank_prioridade ASC"
        )
        pq_path = self._resolve_parquet("mart_fila_operacional")
        con = duckdb.connect()
        try:
            rel = con.execute(
                f"""
                SELECT *
                FROM read_parquet({_sql_lit(str(pq_path))}, hive_partitioning=false)
                {where_sql}
                ORDER BY {order_sql}
                """,
                params,
            )
            return _rows_to_dicts([d[0] for d in rel.description], rel.fetchall())
        finally:
            con.close()

    def get_filter_domains(self) -> dict[str, Any]:
        comp_pq = self._resolve_parquet("mart_resumo_competencia")
        fila_pq = self._resolve_parquet("mart_fila_operacional")
        mun_pq = self._resolve_parquet("mart_agregado_municipio")
        hosp_pq = self._resolve_parquet("mart_agregado_hospital")
        erro_pq = self._resolve_parquet("mart_agregado_erro")
        faixa_pq = self._resolve_parquet("mart_agregado_faixa_prazo")

        con = duckdb.connect()
        try:
            competencias = [
                r[0]
                for r in con.execute(
                    f"SELECT competencia_rj_iso FROM read_parquet({_sql_lit(str(comp_pq))}, "
                    "hive_partitioning=false) ORDER BY competencia_rj ASC"
                ).fetchall()
            ]
            faixas = [
                r[0]
                for r in con.execute(
                    f"SELECT faixa_prazo FROM read_parquet({_sql_lit(str(faixa_pq))}, "
                    "hive_partitioning=false) ORDER BY ordem_faixa ASC"
                ).fetchall()
            ]
            subfaixas = [
                r[0]
                for r in con.execute(
                    f"SELECT DISTINCT subfaixa_fila, prioridade_ordem "
                    f"FROM read_parquet({_sql_lit(str(fila_pq))}, hive_partitioning=false) "
                    "ORDER BY prioridade_ordem ASC"
                ).fetchall()
            ]
            status_fila = [
                r[0]
                for r in con.execute(
                    f"SELECT DISTINCT status_match "
                    f"FROM read_parquet({_sql_lit(str(fila_pq))}, hive_partitioning=false) "
                    "ORDER BY status_match ASC"
                ).fetchall()
            ]
            municipios = [
                {"munic_mov": r[0], "municipio_mov_nome": r[1], "qtd_rj_total": int(r[2])}
                for r in con.execute(
                    f"SELECT munic_mov, municipio_mov_nome, qtd_rj_total "
                    f"FROM read_parquet({_sql_lit(str(mun_pq))}, hive_partitioning=false) "
                    "ORDER BY val_tot_sem_match_exato_no_prazo DESC, munic_mov ASC LIMIT 100"
                ).fetchall()
            ]
            hospitais = [
                {
                    "cnes": r[0],
                    "cnes_nome_fantasia": r[1],
                    "municipio_mov_nome": r[2],
                    "qtd_rj_total": int(r[3]),
                }
                for r in con.execute(
                    f"SELECT cnes, cnes_nome_fantasia, municipio_mov_nome, qtd_rj_total "
                    f"FROM read_parquet({_sql_lit(str(hosp_pq))}, hive_partitioning=false) "
                    "ORDER BY val_tot_sem_match_exato_no_prazo DESC, cnes ASC LIMIT 100"
                ).fetchall()
            ]
            erros = [
                {
                    "co_erro_principal": r[0],
                    "co_erro_principal_desc": r[1],
                    "qtd_rj_total": int(r[2]),
                }
                for r in con.execute(
                    f"SELECT co_erro_principal, co_erro_principal_desc, qtd_rj_total "
                    f"FROM read_parquet({_sql_lit(str(erro_pq))}, hive_partitioning=false) "
                    "ORDER BY qtd_rj_total DESC, co_erro_principal ASC LIMIT 50"
                ).fetchall()
            ]
        finally:
            con.close()

        return {
            "meta": self.build_meta(),
            "competencias": competencias,
            "faixas_prazo": faixas,
            "subfaixas_fila": subfaixas,
            "status_match_fila": status_fila,
            "municipios": municipios,
            "hospitais": hospitais,
            "erros": erros,
        }

    def get_quality(self) -> dict[str, Any]:
        qual_pq = self._resolve_parquet("mart_qualidade_cruzamento")
        rev_pq = self._resolve_parquet("mart_auditoria_match_revisado")
        con = duckdb.connect()
        try:
            rel_q = con.execute(
                f"SELECT * FROM read_parquet({_sql_lit(str(qual_pq))}, "
                "hive_partitioning=false) LIMIT 1"
            )
            qual = _rows_to_dicts([d[0] for d in rel_q.description], rel_q.fetchall())[0]

            rel_r = con.execute(
                f"SELECT * FROM read_parquet({_sql_lit(str(rev_pq))}, "
                "hive_partitioning=false) ORDER BY competencia_rj ASC, cnes ASC"
            )
            revisados = _rows_to_dicts([d[0] for d in rel_r.description], rel_r.fetchall())
        finally:
            con.close()

        return {
            "meta": self.build_meta(),
            "qualidade_cruzamento": qual,
            "amostra_anonimizada_match_revisado": revisados,
        }

    def get_report(self) -> dict[str, Any]:
        report_path = self.settings.resolved_reports_dir / REPORT_FILENAME
        if not report_path.exists():
            raise ResourceNotFoundError(
                "relatorio_nao_encontrado",
                f"Relatório metodológico não encontrado em '{report_path}'. "
                "Execute `datx-aih-fila report` primeiro.",
            )
        content = report_path.read_text(encoding="utf-8")
        sha = compute_sha256(report_path)
        return {
            "meta": self.build_meta(),
            "caminho_relatorio": str(report_path),
            "tamanho_bytes": report_path.stat().st_size,
            "sha256": sha,
            "sha256_resumido": sha[:12],
            "conteudo_markdown": content,
        }
