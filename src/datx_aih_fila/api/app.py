"""Aplicação FastAPI interna + serviço Web/PWA do projeto datx-aih-fila.

Expõe endpoints `/api/v1/...` sobre as camadas Gold, Metadados e Relatório,
exportações CSV/PDF, disparo assíncrono idempotente de atualização (`POST /api/v1/jobs/refresh`)
e a aplicação Web/PWA responsiva em `/`.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

from fastapi import Body, FastAPI, Query, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from datx_aih_fila import __version__
from datx_aih_fila.api.auth import SESSION_COOKIE_NAME, AuthManager
from datx_aih_fila.api.export import (
    build_hospital_pdf_bytes,
    build_queue_csv_bytes,
    build_report_pdf_bytes,
    build_summary_pdf_bytes,
)
from datx_aih_fila.api.jobs import (
    RefreshAlreadyRunningError,
    RefreshJobManager,
    RefreshRunnerFn,
)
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
    RefreshJobResponse,
    RefreshRequest,
    ReportResponse,
    ResumoGeralResponse,
)
from datx_aih_fila.config import Settings

WEB_DIR = Path(__file__).resolve().parents[1] / "web"


class _LoginBody(BaseModel):
    username: str
    password: str


def create_app(
    settings: Settings | None = None,
    *,
    refresh_runner: RefreshRunnerFn | None = None,
) -> FastAPI:
    """Factory da aplicação FastAPI (facilita testes isolados e múltiplas configurações)."""
    cfg = settings or Settings()
    repo = GoldReadRepository(cfg)
    job_manager = RefreshJobManager(cfg, runner_fn=refresh_runner)
    auth = AuthManager(cfg)

    api = FastAPI(
        title="datx-aih-fila — API Interna e Web/PWA",
        version=__version__,
        description=(
            "API interna sobre a camada Gold do SIH/SUS (DATASUS) para consulta de resumo "
            "por competência, agregados (hospital, município, procedimento, erro e faixa de "
            "prazo), fila operacional priorizada sem PII, exportação CSV/PDF, relatório "
            "metodológico e disparo assíncrono de atualização."
        ),
        responses={
            401: {"model": ErrorResponse, "description": "Autenticação necessária"},
            403: {"model": ErrorResponse, "description": "Ação desabilitada neste ambiente"},
            404: {"model": ErrorResponse, "description": "Recurso não encontrado"},
            409: {"model": ErrorResponse, "description": "Conflito de execução concorrente"},
            422: {"model": ErrorResponse, "description": "Parâmetro de consulta inválido"},
            503: {"model": ErrorResponse, "description": "Camada Gold ainda não materializada"},
        },
    )

    @api.middleware("http")
    async def _auth_middleware(request: Request, call_next: Any) -> Response:
        if not auth.enabled or auth.is_public_path(request.url.path):
            return await call_next(request)

        user = auth.get_authenticated_user(request)
        if user is not None:
            request.state.user = user
            return await call_next(request)

        if request.url.path == "/" or request.url.path == "/index.html":
            return RedirectResponse(url="/login", status_code=302)

        return JSONResponse(
            status_code=401,
            content={
                "error": {
                    "code": "nao_autenticado",
                    "message": "Autenticação necessária. Faça login em /login ou envie HTTP Basic.",
                }
            },
            headers={"WWW-Authenticate": 'Basic realm="datx-aih-fila"'},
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

    @api.exception_handler(RefreshAlreadyRunningError)
    async def _handle_refresh_conflict(
        _request: Request, exc: RefreshAlreadyRunningError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=409,
            content={
                "error": {"code": "atualizacao_em_andamento", "message": str(exc)},
                "job": exc.current_job,
            },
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

    @api.get("/api/v1/auth/me", tags=["autenticacao"])
    def get_auth_me(request: Request) -> dict[str, Any]:
        """Retorna estado de autenticação da sessão atual (nunca expõe senhas)."""
        user = auth.get_authenticated_user(request)
        return {
            "auth_enabled": auth.enabled,
            "authenticated": bool(user is not None),
            "username": user if auth.enabled else None,
            "allow_web_refresh": cfg.allow_web_refresh,
        }

    @api.post("/api/v1/auth/login", tags=["autenticacao"])
    def post_auth_login(payload: _LoginBody, request: Request) -> Response:
        """Autentica o usuário e grava cookie de sessão HttpOnly assinado via HMAC-SHA256."""
        if not auth.enabled:
            return JSONResponse(
                status_code=200,
                content={"authenticated": True, "auth_enabled": False, "username": None},
            )
        if not auth.configured:
            return JSONResponse(
                status_code=503,
                content={
                    "error": {
                        "code": "auth_nao_configurada",
                        "message": (
                            "DATX_AUTH_ENABLED=true, mas DATX_AUTH_PASSWORD não foi "
                            "configurada no servidor."
                        ),
                    }
                },
            )
        if not auth.verify_credentials(payload.username, payload.password):
            return JSONResponse(
                status_code=401,
                content={
                    "error": {
                        "code": "credenciais_invalidas",
                        "message": "Usuário ou senha inválidos.",
                    }
                },
            )
        token = auth.create_session_token(cfg.auth_username.strip())
        resp = JSONResponse(
            status_code=200,
            content={
                "authenticated": True,
                "auth_enabled": True,
                "username": cfg.auth_username.strip(),
            },
        )
        resp.set_cookie(
            key=SESSION_COOKIE_NAME,
            value=token,
            httponly=True,
            samesite="lax",
            secure=auth.is_secure_request(request),
            max_age=cfg.auth_session_hours * 3600,
            path="/",
        )
        return resp

    @api.post("/api/v1/auth/logout", tags=["autenticacao"])
    def post_auth_logout() -> Response:
        """Encerra a sessão atual removendo o cookie de autenticação."""
        resp = JSONResponse(status_code=200, content={"authenticated": False})
        resp.delete_cookie(key=SESSION_COOKIE_NAME, path="/")
        return resp

    @api.get("/api/v1/status", tags=["sistema"])
    def get_status() -> dict[str, Any]:
        """Retorna estado do catálogo DuckDB, última execução, camadas ativas e job atual."""
        payload = repo.get_status()
        payload["job_atualizacao"] = job_manager.get_latest_job()
        return payload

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

    @api.get("/api/v1/export/csv", tags=["exportacao"])
    def export_fila_csv(
        cnes: str | None = Query(default=None),
        hospital: str | None = Query(default=None),
        municipio: str | None = Query(default=None),
        procedimento: str | None = Query(default=None),
        competencia: str | None = Query(default=None),
        erro: str | None = Query(default=None),
        faixa_prazo: str | None = Query(default=None),
        status_match: str | None = Query(default=None),
        dentro_prazo: bool | None = Query(default=None),
        apenas_sem_alerta_rd_anterior: bool | None = Query(default=None),
        valor_min: float | None = Query(default=None, ge=0),
        valor_max: float | None = Query(default=None, ge=0),
        q: str | None = Query(default=None),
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
    ) -> Response:
        """Exporta a fila operacional filtrada em CSV UTF-8-SIG (zero PII de paciente)."""
        rows = repo.get_queue_export_rows(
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
            sort_by=sort_by,
            sort_dir=sort_dir,
        )
        csv_bytes = build_queue_csv_bytes(rows)
        filename = f"datx-aih-fila-operacional-{cfg.uf}-ref-{cfg.competencia_referencia_yyyymm}.csv"
        return Response(
            content=csv_bytes,
            media_type="text/csv; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="{filename}"',
                "X-Competencia-Referencia": cfg.competencia_referencia_iso,
                "X-Total-Registros": str(len(rows)),
                "Cache-Control": "no-store",
            },
        )

    @api.get("/api/v1/export/pdf", tags=["exportacao"])
    def export_summary_or_report_pdf(
        escopo: Literal["resumo", "relatorio"] = Query(
            default="resumo",
            description="Escopo público/agregado do PDF ('resumo' ou 'relatorio').",
        ),
        cnes: str | None = Query(
            default=None,
            description="Opcional: gera ficha agregada em PDF para um hospital (CNES).",
        ),
    ) -> Response:
        """Exporta PDF público/agregado (resumo, relatório ou ficha hospitalar; zero n_aih/PII)."""
        if cnes:
            detail = repo.get_hospital_detail(cnes)
            pdf_bytes = build_hospital_pdf_bytes(detail)
            cnes_clean = detail["hospital"]["cnes"]
            filename = (
                f"datx-aih-hospital-{cnes_clean}-{cfg.uf}-"
                f"ref-{cfg.competencia_referencia_yyyymm}.pdf"
            )
        elif escopo == "relatorio":
            report_payload = repo.get_report()
            pdf_bytes = build_report_pdf_bytes(report_payload)
            filename = (
                f"datx-aih-relatorio-metodologico-{cfg.uf}-"
                f"ref-{cfg.competencia_referencia_yyyymm}.pdf"
            )
        else:
            resumo = repo.get_resumo_geral()
            hosp_top = repo.get_hospitals(page=1, page_size=10)["items"]
            erros_top = repo.get_errors(page=1, page_size=10)["items"]
            pdf_bytes = build_summary_pdf_bytes(
                resumo=resumo,
                top_hospitais=hosp_top,
                top_erros=erros_top,
            )
            filename = (
                f"datx-aih-resumo-executivo-{cfg.uf}-ref-{cfg.competencia_referencia_yyyymm}.pdf"
            )

        return Response(
            content=pdf_bytes,
            media_type="application/pdf",
            headers={
                "Content-Disposition": f'attachment; filename="{filename}"',
                "X-Competencia-Referencia": cfg.competencia_referencia_iso,
                "Cache-Control": "no-store",
            },
        )

    @api.post(
        "/api/v1/jobs/refresh",
        status_code=202,
        response_model=RefreshJobResponse,
        tags=["jobs"],
    )
    def trigger_refresh_job(
        payload: RefreshRequest | None = Body(default=None),
    ) -> Any:
        """Dispara atualização idempotente do pipeline em background (com trava de concorrência)."""
        if not cfg.allow_web_refresh:
            return JSONResponse(
                status_code=403,
                content={
                    "error": {
                        "code": "atualizacao_web_desabilitada",
                        "message": (
                            "Atualização via navegador desabilitada neste servidor "
                            "(plano gratuito de 512 MB). Execute a atualização pelo "
                            "GitHub Actions ou localmente com `datx-aih-fila run-all` "
                            "e `datx-aih-fila export-snapshot`."
                        ),
                    }
                },
            )
        req = payload or RefreshRequest()
        return job_manager.start_refresh(
            incluir_fetch=req.incluir_fetch,
            force_check=req.force_check,
        )

    @api.get(
        "/api/v1/jobs/refresh",
        response_model=RefreshJobResponse,
        tags=["jobs"],
    )
    def get_latest_refresh_job() -> dict[str, Any]:
        """Consulta o status/progresso do job de atualização mais recente."""
        return job_manager.get_latest_job()

    @api.get(
        "/api/v1/jobs/refresh/{job_id}",
        response_model=RefreshJobResponse,
        tags=["jobs"],
    )
    def get_refresh_job_by_id(job_id: str) -> dict[str, Any]:
        """Consulta o status/progresso de um job de atualização específico."""
        job = job_manager.get_job(job_id)
        if job is None:
            raise ResourceNotFoundError(
                "job_nao_encontrado",
                f"Job de atualização '{job_id}' não encontrado.",
            )
        return job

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

    # Aplicação Web/PWA responsiva servida na raiz "/" consumindo exclusivamente /api/v1/*
    if WEB_DIR.exists():
        static_dir = WEB_DIR / "static"
        if static_dir.exists():
            api.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

        @api.get("/", include_in_schema=False)
        def serve_pwa_index() -> FileResponse:
            return FileResponse(WEB_DIR / "index.html", media_type="text/html; charset=utf-8")

        @api.get("/login", include_in_schema=False)
        def serve_pwa_login() -> FileResponse:
            return FileResponse(WEB_DIR / "login.html", media_type="text/html; charset=utf-8")

        @api.get("/manifest.webmanifest", include_in_schema=False)
        def serve_pwa_manifest() -> FileResponse:
            return FileResponse(
                WEB_DIR / "manifest.webmanifest",
                media_type="application/manifest+json; charset=utf-8",
            )

        @api.get("/sw.js", include_in_schema=False)
        def serve_pwa_sw() -> FileResponse:
            return FileResponse(
                WEB_DIR / "sw.js",
                media_type="application/javascript; charset=utf-8",
                headers={"Service-Worker-Allowed": "/", "Cache-Control": "no-cache"},
            )

    return api


app = create_app()

