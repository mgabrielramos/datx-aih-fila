"""Aplicação FastAPI interna somente leitura do projeto datx-aih-fila.

Expõe endpoints `/api/v1/...` sobre as camadas Gold, Metadados e Relatório,
mantendo o motor de dados desacoplado da futura interface Web/PWA e de integrações
externas (como n8n).
"""

from __future__ import annotations

from typing import Any, Literal

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

from datx_aih_fila import __version__
from datx_aih_fila.api.repository import (
    DataNotReadyError,
    GoldReadRepository,
    InvalidFilterError,
    ResourceNotFoundError,
)
from datx_aih_fila.api.schemas import (
    CompetencesResponse,
    DeadlineBucketsResponse,
    ErrorResponse,
    FiltersDomainResponse,
    HealthResponse,
    HospitalDetailResponse,
    PaginatedErrorsResponse,
    PaginatedHospitalsResponse,
    PaginatedMunicipalitiesResponse,
    PaginatedProceduresResponse,
    PaginatedQueueResponse,
    QualityResponse,
    ReportResponse,
    ResumoGeralResponse,
)
from datx_aih_fila.config import Settings


def create_app(settings: Settings | None = None) -> FastAPI:
    """Factory da aplicação FastAPI (facilita testes isolados e múltiplas configurações)."""
    cfg = settings or Settings()
    repo = GoldReadRepository(cfg)

    api = FastAPI(
        title="datx-aih-fila — API Interna",
        version=__version__,
        description=(
            "API interna somente leitura sobre a camada Gold do SIH/SUS (DATASUS) para "
            "consulta de resumo por competência, agregados (hospital, município, procedimento, "
            "erro e faixa de prazo), fila operacional priorizada sem PII e relatório metodológico."
        ),
        responses={
            404: {"model": ErrorResponse, "description": "Recurso não encontrado"},
            422: {"model": ErrorResponse, "description": "Parâmetro de consulta inválido"},
            503: {"model": ErrorResponse, "description": "Camada Gold ainda não materializada"},
        },
    )

    @api.exception_handler(DataNotReadyError)
    async def _handle_not_ready(_request: Request, exc: DataNotReadyError) -> JSONResponse:
        return JSONResponse(
            status_code=503,
            content={"error": {"code": "dados_indisponiveis", "message": str(exc)}},
        )

    @api.exception_handler(ResourceNotFoundError)
    async def _handle_not_found(_request: Request, exc: ResourceNotFoundError) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content={"error": {"code": exc.code, "message": exc.message}},
        )

    @api.exception_handler(InvalidFilterError)
    async def _handle_invalid_filter(_request: Request, exc: InvalidFilterError) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content={"error": {"code": exc.code, "message": exc.message}},
        )

    @api.get("/health", response_model=HealthResponse, tags=["sistema"])
    def get_health() -> dict[str, Any]:
        """Verificação leve de disponibilidade do serviço."""
        return {
            "status": "ok",
            "service": "datx-aih-fila-api",
            "version": __version__,
            "uf": cfg.uf,
            "competencia_referencia": cfg.competencia_referencia_iso,
        }

    @api.get("/api/v1/status", tags=["sistema"])
    def get_status() -> dict[str, Any]:
        """Retorna estado do catálogo DuckDB, última execução, camadas ativas e erros."""
        return repo.get_status()

    @api.get("/api/v1/resumo", response_model=ResumoGeralResponse, tags=["resumo"])
    def get_resumo() -> dict[str, Any]:
        """Resumo executivo reconciliado com valores financeiros estritamente separados."""
        return repo.get_resumo_geral()

    @api.get(
        "/api/v1/resumo/competencias",
        response_model=CompetencesResponse,
        tags=["resumo"],
    )
    def get_resumo_competencias(
        competencia: str | None = Query(
            default=None,
            description="Filtra competência RJ específica (YYYY-MM ou YYYYMM).",
        ),
    ) -> dict[str, Any]:
        """Resumo por competência RJ com janela futura observada e censura à direita."""
        return repo.get_competences(competencia=competencia)

    @api.get(
        "/api/v1/hospitais",
        response_model=PaginatedHospitalsResponse,
        tags=["agregados"],
    )
    def list_hospitais(
        cnes: str | None = Query(default=None, description="Código CNES (7 dígitos) ou nome."),
        municipio: str | None = Query(default=None, description="Código IBGE (6 dígitos) ou nome."),
        valor_min: float | None = Query(
            default=None, ge=0, description="Valor mínimo sem match_exato no prazo (R$)."
        ),
        valor_max: float | None = Query(
            default=None, ge=0, description="Valor máximo sem match_exato no prazo (R$)."
        ),
        q: str | None = Query(default=None, description="Busca textual em CNES, nome e município."),
        page: int = Query(default=1, ge=1, description="Página (1-indexada)."),
        page_size: int = Query(default=50, ge=1, le=200, description="Itens por página (1–200)."),
        sort_by: Literal[
            "val_tot_sem_match_exato_no_prazo",
            "val_tot_rejeitado",
            "val_tot_sem_match_exato",
            "val_contas_unicas_fila_no_prazo",
            "qtd_rj_total",
            "qtd_contas_unicas_fila_no_prazo",
            "taxa_recuperacao_exata_pct",
            "cnes_nome_fantasia",
            "cnes",
        ] = Query(default="val_tot_sem_match_exato_no_prazo"),
        sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    ) -> dict[str, Any]:
        """Lista agregada e paginada por hospital (CNES), sem PII e sem n_aih."""
        return repo.get_hospitals(
            cnes=cnes,
            municipio=municipio,
            valor_min=valor_min,
            valor_max=valor_max,
            q=q,
            page=page,
            page_size=page_size,
            sort_by=sort_by,
            sort_dir=sort_dir,
        )

    @api.get(
        "/api/v1/hospitais/{cnes}",
        response_model=HospitalDetailResponse,
        tags=["agregados"],
    )
    def get_hospital_detail(cnes: str) -> dict[str, Any]:
        """Detalhe agregado de um hospital (CNES): coortes, faixas, top procedimentos e erros."""
        return repo.get_hospital_detail(cnes)

    @api.get(
        "/api/v1/municipios",
        response_model=PaginatedMunicipalitiesResponse,
        tags=["agregados"],
    )
    def list_municipios(
        municipio: str | None = Query(default=None, description="Código IBGE (6) ou nome."),
        valor_min: float | None = Query(
            default=None, ge=0, description="Valor mínimo sem match_exato no prazo (R$)."
        ),
        valor_max: float | None = Query(
            default=None, ge=0, description="Valor máximo sem match_exato no prazo (R$)."
        ),
        q: str | None = Query(default=None, description="Busca textual em código ou nome."),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=50, ge=1, le=200),
        sort_by: Literal[
            "val_tot_sem_match_exato_no_prazo",
            "val_tot_rejeitado",
            "val_tot_sem_match_exato",
            "qtd_rj_total",
            "qtd_hospitais_distintos",
            "taxa_recuperacao_exata_pct",
            "municipio_mov_nome",
            "munic_mov",
        ] = Query(default="val_tot_sem_match_exato_no_prazo"),
        sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    ) -> dict[str, Any]:
        """Lista agregada e paginada por município de movimento."""
        return repo.get_municipalities(
            municipio=municipio,
            valor_min=valor_min,
            valor_max=valor_max,
            q=q,
            page=page,
            page_size=page_size,
            sort_by=sort_by,
            sort_dir=sort_dir,
        )

    @api.get(
        "/api/v1/procedimentos",
        response_model=PaginatedProceduresResponse,
        tags=["agregados"],
    )
    def list_procedimentos(
        procedimento: str | None = Query(
            default=None, description="Código SIGTAP (10 dígitos) ou descrição."
        ),
        grupo: str | None = Query(default=None, description="Código (2 dígitos) ou nome do grupo."),
        complexidade: str | None = Query(default=None, description="Código de complexidade SIH."),
        valor_min: float | None = Query(default=None, ge=0),
        valor_max: float | None = Query(default=None, ge=0),
        q: str | None = Query(default=None, description="Busca textual em código, nome ou grupo."),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=50, ge=1, le=200),
        sort_by: Literal[
            "val_tot_sem_match_exato_no_prazo",
            "val_tot_rejeitado",
            "val_tot_sem_match_exato",
            "qtd_rj_total",
            "taxa_recuperacao_exata_pct",
            "proc_rea_nome",
            "proc_rea",
        ] = Query(default="val_tot_sem_match_exato_no_prazo"),
        sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    ) -> dict[str, Any]:
        """Lista agregada e paginada por procedimento realizado (SIGTAP)."""
        return repo.get_procedures(
            procedimento=procedimento,
            grupo=grupo,
            complexidade=complexidade,
            valor_min=valor_min,
            valor_max=valor_max,
            q=q,
            page=page,
            page_size=page_size,
            sort_by=sort_by,
            sort_dir=sort_dir,
        )

    @api.get(
        "/api/v1/erros",
        response_model=PaginatedErrorsResponse,
        tags=["agregados"],
    )
    def list_erros(
        erro: str | None = Query(default=None, description="Código CO_ERRO ou descrição."),
        valor_min: float | None = Query(default=None, ge=0),
        valor_max: float | None = Query(default=None, ge=0),
        q: str | None = Query(default=None, description="Busca textual em código ou descrição."),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=50, ge=1, le=200),
        sort_by: Literal[
            "qtd_rj_total",
            "val_tot_rejeitado",
            "val_tot_sem_match_exato_no_prazo",
            "val_tot_sem_match_exato",
            "taxa_recuperacao_exata_pct",
            "co_erro_principal",
        ] = Query(default="qtd_rj_total"),
        sort_dir: Literal["asc", "desc"] = Query(default="desc"),
    ) -> dict[str, Any]:
        """Lista agregada e paginada por código de erro principal (ER/MOTERRO)."""
        return repo.get_errors(
            erro=erro,
            valor_min=valor_min,
            valor_max=valor_max,
            q=q,
            page=page,
            page_size=page_size,
            sort_by=sort_by,
            sort_dir=sort_dir,
        )

    @api.get(
        "/api/v1/faixas-prazo",
        response_model=DeadlineBucketsResponse,
        tags=["agregados"],
    )
    def list_faixas_prazo(
        faixa_prazo: str | None = Query(default=None, description="Filtro de faixa de prazo."),
        dentro_prazo: bool | None = Query(
            default=None, description="Filtra faixas dentro (true) ou fora (false) do prazo."
        ),
    ) -> dict[str, Any]:
        """Agregado por faixa de prazo federal estimado (Portaria SAES/MS nº 1.110/2021)."""
        return repo.get_deadline_buckets(faixa_prazo=faixa_prazo, dentro_prazo=dentro_prazo)

    @api.get(
        "/api/v1/fila",
        response_model=PaginatedQueueResponse,
        tags=["operacional"],
    )
    def list_fila_operacional(
        cnes: str | None = Query(default=None, description="Código CNES (7 dígitos) ou nome."),
        hospital: str | None = Query(
            default=None, description="Alias para filtro por hospital (CNES ou nome)."
        ),
        municipio: str | None = Query(default=None, description="Código IBGE (6) ou nome."),
        procedimento: str | None = Query(default=None, description="Código SIGTAP (10) ou nome."),
        competencia: str | None = Query(
            default=None, description="Competência RJ (YYYY-MM ou YYYYMM)."
        ),
        erro: str | None = Query(default=None, description="Código CO_ERRO ou descrição."),
        faixa_prazo: str | None = Query(
            default=None,
            description=(
                "Faixa ou subfaixa da fila (critico_0_comp, urgente_1_comp, atencao_2_3_comp, "
                "folga_4_5_comp, vencido, vencido_recente_1_comp)."
            ),
        ),
        status_match: str | None = Query(
            default=None,
            description=(
                "Status do cruzamento (sem_match, revisado_sem_exato, "
                "conflito_sem_exato_e_sem_revisado)."
            ),
        ),
        dentro_prazo: bool | None = Query(
            default=None, description="true = dentro do prazo federal; false = vencido recente -1."
        ),
        apenas_sem_alerta_rd_anterior: bool | None = Query(
            default=None,
            description="Quando true, oculta contas sinalizadas com alerta 040006 (RD anterior).",
        ),
        valor_min: float | None = Query(default=None, ge=0, description="Valor mínimo (R$)."),
        valor_max: float | None = Query(default=None, ge=0, description="Valor máximo (R$)."),
        q: str | None = Query(
            default=None,
            description="Busca textual em hospital, município, procedimento, erro ou n_aih.",
        ),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=50, ge=1, le=200),
        sort_by: Literal[
            "rank_prioridade",
            "val_tot",
            "competencias_restantes",
            "dt_saida",
            "competencia_rj",
            "cnes",
            "proc_rea",
        ] = Query(default="rank_prioridade"),
        sort_dir: Literal["asc", "desc"] = Query(default="asc"),
    ) -> dict[str, Any]:
        """Fila priorizada operacional paginada (contas únicas sem match_exato, zero PII)."""
        return repo.get_queue(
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
            page=page,
            page_size=page_size,
            sort_by=sort_by,
            sort_dir=sort_dir,
        )

    @api.get(
        "/api/v1/filtros",
        response_model=FiltersDomainResponse,
        tags=["sistema"],
    )
    def get_filtros() -> dict[str, Any]:
        """Retorna domínios disponíveis para popular filtros em clientes ou automações."""
        return repo.get_filter_domains()

    @api.get(
        "/api/v1/qualidade",
        response_model=QualityResponse,
        tags=["auditoria"],
    )
    def get_qualidade() -> dict[str, Any]:
        """Retorna reconciliação Gold e amostra anonimizada de match_aih_cnes_revisado."""
        return repo.get_quality()

    @api.get(
        "/api/v1/relatorio",
        response_model=ReportResponse,
        tags=["auditoria"],
    )
    def get_relatorio() -> dict[str, Any]:
        """Retorna o relatório metodológico Markdown gerado pelo pipeline e seu SHA-256."""
        return repo.get_report()

    return api


app = create_app()
