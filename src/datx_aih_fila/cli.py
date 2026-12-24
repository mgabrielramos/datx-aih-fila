"""CLI modular do datx-aih-fila (pronta para operação local, CI e orquestração via n8n)."""

from __future__ import annotations

import json
from typing import Annotated

import typer

from datx_aih_fila import __version__
from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore

app = typer.Typer(
    name="datx-aih-fila",
    help=(
        "Pipeline auditável, API interna e PWA para priorização de AIHs rejeitadas "
        "do SIH/SUS (DATASUS)."
    ),
    no_args_is_help=True,
)


def _load_settings(
    uf: str | None = None,
    competencia_referencia: str | None = None,
) -> Settings:
    overrides: dict[str, object] = {}
    if uf is not None:
        overrides["uf"] = uf
    if competencia_referencia is not None:
        overrides["competencia_referencia"] = competencia_referencia
    return Settings(**overrides)


def _echo_json(payload: dict[str, object]) -> None:
    typer.echo(json.dumps(payload, indent=2, ensure_ascii=False))


@app.command("version")
def cmd_version() -> None:
    """Exibe a versão instalada do datx-aih-fila."""
    _echo_json({"name": "datx-aih-fila", "version": __version__})


@app.command("config")
def cmd_config(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para prazo estimado (YYYY-MM ou YYYYMM).",
        ),
    ] = None,
) -> None:
    """Exibe a configuração efetiva do pipeline em JSON."""
    settings = _load_settings(uf=uf, competencia_referencia=competencia_referencia)
    _echo_json(settings.to_public_dict())


@app.command("init")
def cmd_init(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para prazo estimado (YYYY-MM ou YYYYMM).",
        ),
    ] = None,
) -> None:
    """Cria a estrutura de diretórios e inicializa o catálogo de metadados DuckDB."""
    settings = _load_settings(uf=uf, competencia_referencia=competencia_referencia)
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()
    _echo_json(
        {
            "status": "initialized",
            "metadata_db_path": str(settings.metadata_db_path),
            "uf": settings.uf,
            "competencia_referencia": settings.competencia_referencia_iso,
        }
    )


@app.command("status")
def cmd_status(
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Sobrescreve a competência de referência exibida no status (YYYY-MM ou YYYYMM).",
        ),
    ] = None,
) -> None:
    """Exibe o estado atual do catálogo, última execução, arquivos ativos e fontes auxiliares."""
    settings = _load_settings(competencia_referencia=competencia_referencia)
    store = MetadataStore(settings.metadata_db_path)
    summary = store.get_status_summary()
    summary["competencia_referencia_configurada"] = settings.competencia_referencia_iso
    summary["competencia_referencia_padrao"] = settings.competencia_referencia_iso
    summary["uf_padrao"] = settings.uf
    _echo_json(summary)



@app.command("fetch")
def cmd_fetch(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    qtd_competencias: Annotated[
        int | None,
        typer.Option(
            "--qtd-competencias",
            min=1,
            max=36,
            help="Quantidade de competências mais recentes a coletar (padrão: 6).",
        ),
    ] = None,
    competencias: Annotated[
        str | None,
        typer.Option(
            "--competencias",
            help="Lista explícita separada por vírgula (ex.: 2026-05,2026-06,2026-07).",
        ),
    ] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para prazo estimado (padrão: 2026-12).",
        ),
    ] = None,
    incluir_er: Annotated[
        bool | None,
        typer.Option(
            "--incluir-er/--sem-er",
            help="Inclui arquivos ER (códigos de erro CO_ERRO) como enriquecimento.",
        ),
    ] = None,
    incluir_auxiliares: Annotated[
        bool | None,
        typer.Option(
            "--incluir-auxiliares/--sem-auxiliares",
            help="Coleta tabelas auxiliares (TAB_SIH, SIGTAP, CNES) com fallback resiliente.",
        ),
    ] = None,
    force_check: Annotated[
        bool,
        typer.Option(
            "--force-check",
            help="Força revalidação de bytes e SHA-256 mesmo quando tamanho/mtime coincidem.",
        ),
    ] = False,
) -> None:
    """Coleta idempotente de RJ, RD, ER e tabelas auxiliares (CNES/SIGTAP) no DATASUS."""
    from datx_aih_fila.pipeline.fetch import MissingMandatoryFilesError, run_fetch

    overrides: dict[str, object] = {}
    if uf is not None:
        overrides["uf"] = uf
    if qtd_competencias is not None:
        overrides["qtd_competencias"] = qtd_competencias
    if competencia_referencia is not None:
        overrides["competencia_referencia"] = competencia_referencia
    if incluir_er is not None:
        overrides["incluir_er"] = incluir_er
    if incluir_auxiliares is not None:
        overrides["incluir_auxiliares"] = incluir_auxiliares

    settings = Settings(**overrides)
    comp_list = (
        [item.strip() for item in competencias.split(",") if item.strip()] if competencias else None
    )
    try:
        summary = run_fetch(settings, competencias=comp_list, force_check=force_check)
    except MissingMandatoryFilesError as exc:
        _echo_json({"status": "erro", "erro": str(exc), "ausentes": exc.missing_items})
        raise typer.Exit(code=1) from exc
    _echo_json(summary)


@app.command("convert")
def cmd_convert(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencias: Annotated[
        str | None,
        typer.Option(
            "--competencias",
            help="Lista opcional de competências (ex.: 2026-05,2026-06).",
        ),
    ] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para registro da execução (padrão: 2026-12).",
        ),
    ] = None,
    incluir_inventario_aux: Annotated[
        bool,
        typer.Option(
            "--inventario-aux/--sem-inventario-aux",
            help="Inventaria conteúdo útil de TAB_SIH, SIGTAP e CNES (sem joins).",
        ),
    ] = True,
) -> None:
    """Converte arquivos .dbc coletados para Parquet Bronze, valida e inventaria auxiliares."""
    from datx_aih_fila.pipeline.bronze import run_convert_bronze

    overrides: dict[str, object] = {}
    if uf is not None:
        overrides["uf"] = uf
    if competencia_referencia is not None:
        overrides["competencia_referencia"] = competencia_referencia

    settings = Settings(**overrides)
    comp_list = (
        [item.strip() for item in competencias.split(",") if item.strip()] if competencias else None
    )
    summary = run_convert_bronze(
        settings,
        competencias=comp_list,
        incluir_inventario_aux=incluir_inventario_aux,
    )
    _echo_json(summary)
    if summary["status_execucao"] != "concluido":
        raise typer.Exit(code=1)


@app.command("stage")
def cmd_stage(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencias: Annotated[
        str | None,
        typer.Option(
            "--competencias",
            help="Lista opcional de competências (ex.: 2026-05,2026-06).",
        ),
    ] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para registro da execução (padrão: 2026-12).",
        ),
    ] = None,
) -> None:
    """Executa camada Silver: padronização, remoção de PII, validação de chave e enriquecimento."""
    from datx_aih_fila.pipeline.silver import run_stage_silver

    overrides: dict[str, object] = {}
    if uf is not None:
        overrides["uf"] = uf
    if competencia_referencia is not None:
        overrides["competencia_referencia"] = competencia_referencia

    settings = Settings(**overrides)
    comp_list = (
        [item.strip() for item in competencias.split(",") if item.strip()] if competencias else None
    )
    summary = run_stage_silver(settings, competencias=comp_list)
    _echo_json(summary)
    if summary["status_execucao"] != "concluido":
        raise typer.Exit(code=1)


@app.command("match")
def cmd_match(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencias: Annotated[
        str | None,
        typer.Option(
            "--competencias",
            help="Lista opcional de competências RJ (ex.: 2026-05,2026-06).",
        ),
    ] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para prazo federal estimado (padrão: 2026-12).",
        ),
    ] = None,
) -> None:
    """Executa camada Gold: ciclo RJ->RD posterior, prazos, fila priorizada e agregações."""
    from datx_aih_fila.pipeline.gold import run_gold_pipeline

    overrides: dict[str, object] = {}
    if uf is not None:
        overrides["uf"] = uf
    if competencia_referencia is not None:
        overrides["competencia_referencia"] = competencia_referencia

    settings = Settings(**overrides)
    comp_list = (
        [item.strip() for item in competencias.split(",") if item.strip()] if competencias else None
    )
    summary = run_gold_pipeline(settings, competencias=comp_list)
    _echo_json(summary)
    if summary["status_execucao"] != "concluido":
        raise typer.Exit(code=1)


@app.command("queue")
def cmd_queue(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencias: Annotated[
        str | None,
        typer.Option(
            "--competencias",
            help="Lista opcional de competências RJ (ex.: 2026-05,2026-06).",
        ),
    ] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para prazo federal estimado (padrão: 2026-12).",
        ),
    ] = None,
) -> None:
    """Gera/revalida fila priorizada operacional e marts agregados Gold (idempotente)."""
    from datx_aih_fila.pipeline.gold import run_gold_pipeline

    overrides: dict[str, object] = {}
    if uf is not None:
        overrides["uf"] = uf
    if competencia_referencia is not None:
        overrides["competencia_referencia"] = competencia_referencia

    settings = Settings(**overrides)
    comp_list = (
        [item.strip() for item in competencias.split(",") if item.strip()] if competencias else None
    )
    summary = run_gold_pipeline(settings, competencias=comp_list)
    _echo_json(summary)
    if summary["status_execucao"] != "concluido":
        raise typer.Exit(code=1)


@app.command("report")
def cmd_report(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência usada na camada Gold (padrão: 2026-12).",
        ),
    ] = None,
) -> None:
    """Gera relatório metodológico reproduzível em Markdown (reports/relatorio-metodologico.md)."""
    from datx_aih_fila.pipeline.report import generate_methodological_report

    settings = _load_settings(uf=uf, competencia_referencia=competencia_referencia)
    summary = generate_methodological_report(settings)
    _echo_json(summary)


@app.command("api")
def cmd_api(
    host: Annotated[
        str | None, typer.Option("--host", help="Endereço de bind da API (padrão: 0.0.0.0).")
    ] = None,
    port: Annotated[
        int | None, typer.Option("--port", min=1, max=65535, help="Porta HTTP (padrão: 8000).")
    ] = None,
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para consultas (padrão: 2026-12).",
        ),
    ] = None,
) -> None:
    """Inicia a API interna FastAPI somente leitura (/api/v1/... e /docs)."""
    import uvicorn

    from datx_aih_fila.api.app import create_app

    overrides: dict[str, object] = {}
    if uf is not None:
        overrides["uf"] = uf
    if competencia_referencia is not None:
        overrides["competencia_referencia"] = competencia_referencia
    if host is not None:
        overrides["api_host"] = host
    if port is not None:
        overrides["api_port"] = port

    settings = Settings(**overrides)
    fastapi_app = create_app(settings)
    uvicorn.run(fastapi_app, host=settings.api_host, port=settings.api_port)


@app.command("run-all")
def cmd_run_all(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    qtd_competencias: Annotated[
        int | None,
        typer.Option(
            "--qtd-competencias",
            min=1,
            max=36,
            help="Quantidade de competências mais recentes a coletar (padrão: 6).",
        ),
    ] = None,
    competencias: Annotated[
        str | None,
        typer.Option(
            "--competencias",
            help="Lista explícita separada por vírgula (ex.: 2026-05,2026-06).",
        ),
    ] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para prazo federal estimado (padrão: 2026-12).",
        ),
    ] = None,
    incluir_fetch: Annotated[
        bool,
        typer.Option(
            "--com-fetch/--sem-fetch",
            help="Executa coleta no DATASUS antes das etapas Bronze/Silver/Gold/Relatório.",
        ),
    ] = True,
    force_check: Annotated[
        bool,
        typer.Option(
            "--force-check",
            help="Revalida bytes/SHA-256 no FTP durante a coleta.",
        ),
    ] = False,
) -> None:
    """Executa o pipeline completo ponta a ponta de forma idempotente."""
    from datx_aih_fila.pipeline.runner import run_all_pipeline

    overrides: dict[str, object] = {}
    if uf is not None:
        overrides["uf"] = uf
    if qtd_competencias is not None:
        overrides["qtd_competencias"] = qtd_competencias
    if competencia_referencia is not None:
        overrides["competencia_referencia"] = competencia_referencia

    settings = Settings(**overrides)
    comp_list = (
        [item.strip() for item in competencias.split(",") if item.strip()] if competencias else None
    )
    summary = run_all_pipeline(
        settings,
        competencias=comp_list,
        incluir_fetch=incluir_fetch,
        force_check=force_check,
    )
    _echo_json(summary)


@app.command("serve")
def cmd_serve(
    host: Annotated[
        str | None, typer.Option("--host", help="Endereço de bind HTTP (padrão: 0.0.0.0).")
    ] = None,
    port: Annotated[
        int | None, typer.Option("--port", min=1, max=65535, help="Porta HTTP (padrão: 8000).")
    ] = None,
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência para consultas e interface (padrão: 2026-12).",
        ),
    ] = None,
) -> None:
    """Inicia o servidor integrado: interface Web/PWA (/) + API interna FastAPI (/api/v1/...)."""
    import uvicorn

    from datx_aih_fila.api.app import create_app

    overrides: dict[str, object] = {}
    if uf is not None:
        overrides["uf"] = uf
    if competencia_referencia is not None:
        overrides["competencia_referencia"] = competencia_referencia
    if host is not None:
        overrides["api_host"] = host
    if port is not None:
        overrides["api_port"] = port

    settings = Settings(**overrides)
    fastapi_app = create_app(settings)
    uvicorn.run(fastapi_app, host=settings.api_host, port=settings.api_port)


@app.command("export-snapshot")
def cmd_export_snapshot(
    uf: Annotated[str | None, typer.Option("--uf", help="Sigla da UF (ex.: SP).")] = None,
    competencia_referencia: Annotated[
        str | None,
        typer.Option(
            "--competencia-referencia",
            help="Competência de referência do snapshot Gold (padrão: 2026-12).",
        ),
    ] = None,
) -> None:
    """Exporta snapshot enxuto da camada Gold para deploy leve (ex.: Render Free)."""
    from datx_aih_fila.pipeline.snapshot import export_deploy_snapshot

    settings = _load_settings(uf=uf, competencia_referencia=competencia_referencia)
    summary = export_deploy_snapshot(settings)
    _echo_json(summary)


