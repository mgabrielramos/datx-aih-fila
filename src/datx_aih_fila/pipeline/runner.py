"""Orquestrador ponta a ponta idempotente do pipeline datx-aih-fila (Etapa 7).

Executa em ordem auditável:
1. init (diretórios e catálogo de metadados DuckDB)
2. fetch (opcional via incluir_fetch=True; coleta RJ, RD, ER e auxiliares)
3. convert (Bronze DBC -> Parquet versionado)
4. stage (Silver sem PII, deduplicada e enriquecida)
5. match (Gold ciclo RJ->RD, prazos, fila operacional e marts agregados)
6. report (Relatório metodológico reproduzível em Markdown)
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore
from datx_aih_fila.pipeline.bronze import run_convert_bronze
from datx_aih_fila.pipeline.fetch import run_fetch
from datx_aih_fila.pipeline.gold import run_gold_pipeline
from datx_aih_fila.pipeline.report import generate_methodological_report
from datx_aih_fila.pipeline.silver import run_stage_silver

ProgressCallback = Callable[[dict[str, Any]], None]


def _count_files_from_summary(stage: str, summary: dict[str, Any]) -> int:
    if stage == "fetch":
        return len(summary.get("arquivos_principais", [])) + len(
            summary.get("arquivos_auxiliares", [])
        )
    if stage == "convert":
        return len(summary.get("arquivos", []))
    if stage == "stage":
        return len(summary.get("entidades_silver", []))
    if stage == "match":
        return len(summary.get("entidades_gold", []))
    if stage == "report":
        return 1
    return 0


def run_all_pipeline(
    settings: Settings,
    *,
    competencias: list[str] | None = None,
    incluir_fetch: bool = True,
    force_check: bool = False,
    progress_callback: ProgressCallback | None = None,
) -> dict[str, Any]:
    """Executa o pipeline completo de forma idempotente e reporta progresso por etapa."""
    started_at = datetime.now(UTC).isoformat()
    steps: list[tuple[str, str]] = [("init", "Inicializando diretórios e catálogo DuckDB")]
    if incluir_fetch:
        steps.append(("fetch", "Coletando microdados DATASUS (RJ, RD, ER) e auxiliares"))
    steps.extend(
        [
            ("convert", "Convertendo DBC para Parquet Bronze versionado"),
            ("stage", "Executando camada Silver (sem PII, CNES, SIGTAP e ER)"),
            ("match", "Calculando ciclo RJ->RD, prazos e fila operacional Gold"),
            ("report", "Gerando relatório metodológico reproduzível em Markdown"),
        ]
    )
    total_steps = len(steps)
    etapas_resultado: dict[str, Any] = {}
    etapas_concluidas: list[str] = []
    arquivos_processados = 0
    erros: list[dict[str, str]] = []

    def _emit(idx: int, stage: str, msg: str, pct: int) -> None:
        if progress_callback is None:
            return
        progress_callback(
            {
                "etapa_atual": stage,
                "etapa_indice": idx,
                "total_etapas": total_steps,
                "percentual": pct,
                "mensagem": msg,
                "arquivos_processados": arquivos_processados,
                "etapas_concluidas": list(etapas_concluidas),
                "erros": list(erros),
            }
        )

    for idx, (stage_key, label) in enumerate(steps, start=1):
        pct_start = int(((idx - 1) / total_steps) * 100)
        _emit(idx, stage_key, label, pct_start)
        try:
            if stage_key == "init":
                settings.ensure_directories()
                store = MetadataStore(settings.metadata_db_path)
                store.initialize()
                res: dict[str, Any] = {
                    "status": "initialized",
                    "metadata_db_path": str(settings.metadata_db_path),
                }
            elif stage_key == "fetch":
                res = run_fetch(settings, competencias=competencias, force_check=force_check)
            elif stage_key == "convert":
                res = run_convert_bronze(settings, competencias=competencias)
                if res.get("status_execucao") != "concluido":
                    raise RuntimeError(
                        f"Etapa convert finalizou com status '{res.get('status_execucao')}'."
                    )
            elif stage_key == "stage":
                res = run_stage_silver(settings, competencias=competencias)
                if res.get("status_execucao") != "concluido":
                    raise RuntimeError(
                        f"Etapa stage finalizou com status '{res.get('status_execucao')}'."
                    )
            elif stage_key == "match":
                res = run_gold_pipeline(settings, competencias=competencias)
                if res.get("status_execucao") != "concluido":
                    raise RuntimeError(
                        f"Etapa match finalizou com status '{res.get('status_execucao')}'."
                    )
            elif stage_key == "report":
                res = generate_methodological_report(settings)
            else:
                raise RuntimeError(f"Etapa desconhecida: {stage_key}")

            etapas_resultado[stage_key] = res
            etapas_concluidas.append(stage_key)
            arquivos_processados += _count_files_from_summary(stage_key, res)
            pct_done = int((idx / total_steps) * 100)
            _emit(idx, stage_key, f"Etapa '{stage_key}' concluída.", pct_done)
        except Exception as exc:
            erros.append({"etapa": stage_key, "mensagem": str(exc)})
            _emit(idx, stage_key, f"Falha na etapa '{stage_key}': {exc}", pct_start)
            raise

    finished_at = datetime.now(UTC).isoformat()
    return {
        "status_execucao": "concluido",
        "uf": settings.uf,
        "competencia_referencia": settings.competencia_referencia_iso,
        "incluir_fetch": incluir_fetch,
        "iniciado_em": started_at,
        "finalizado_em": finished_at,
        "arquivos_processados": arquivos_processados,
        "etapas_concluidas": etapas_concluidas,
        "erros": erros,
        "resumo_etapas": {
            "fetch": {
                "status": etapas_resultado["fetch"].get("status_execucao"),
                "arquivos_principais": len(
                    etapas_resultado["fetch"].get("arquivos_principais", [])
                ),
                "arquivos_auxiliares": len(
                    etapas_resultado["fetch"].get("arquivos_auxiliares", [])
                ),
            }
            if "fetch" in etapas_resultado
            else None,
            "convert": {
                "status": etapas_resultado["convert"].get("status_execucao"),
                "arquivos": len(etapas_resultado["convert"].get("arquivos", [])),
            },
            "stage": {
                "status": etapas_resultado["stage"].get("status_execucao"),
                "entidades_silver": len(etapas_resultado["stage"].get("entidades_silver", [])),
            },
            "match": {
                "status": etapas_resultado["match"].get("status_execucao"),
                "entidades_gold": len(etapas_resultado["match"].get("entidades_gold", [])),
                "gold_fato_linhas": etapas_resultado["match"]
                .get("reconciliacao_silver_gold", {})
                .get("gold_fato_linhas"),
                "qtd_contas_fila": etapas_resultado["match"]
                .get("fila_operacional_resumo", {})
                .get("qtd_contas_fila"),
            },
            "report": {
                "acao": etapas_resultado["report"].get("acao"),
                "sha256_resumido": etapas_resultado["report"].get("sha256_resumido"),
                "tamanho_bytes": etapas_resultado["report"].get("tamanho_bytes"),
            },
        },
    }
