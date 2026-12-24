"""Schemas Pydantic estáveis e documentados (OpenAPI) para a API interna FastAPI."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class ErrorDetail(BaseModel):
    code: str = Field(..., description="Código de erro estável da aplicação.")
    message: str = Field(..., description="Mensagem clara em português explicando o erro.")


class ErrorResponse(BaseModel):
    error: ErrorDetail


class HealthResponse(BaseModel):
    status: str
    service: str
    version: str
    uf: str
    competencia_referencia: str


class ApiMeta(BaseModel):
    uf: str
    competencia_referencia: str
    ultima_comp_rd_observada: str | None = None
    gold_regra_versao: str | None = None
    aviso_prazo_federal: str
    aviso_impacto_financeiro: str


class PaginationInfo(BaseModel):
    page: int
    page_size: int
    total_items: int
    total_pages: int
    has_next: bool
    has_prev: bool


class SortInfo(BaseModel):
    sort_by: str
    sort_dir: str


class CompetenceSummaryItem(BaseModel):
    uf: str
    competencia_rj: str
    competencia_rj_iso: str
    competencia_referencia_iso: str
    ultima_comp_rd_observada_iso: str
    competencias_futuras_observadas: int
    nivel_censura_direita: str
    aviso_censura_direita: str
    qtd_rj_total: int
    qtd_contas_unicas: int
    qtd_match_exato: int
    qtd_revisado_sem_exato: int
    qtd_conflito_cnes: int
    qtd_sem_match: int
    qtd_sem_match_exato: int
    qtd_sem_match_exato_no_prazo: int
    qtd_sem_match_exato_vencido: int
    taxa_recuperacao_exata_pct: float
    val_tot_rejeitado: float
    val_tot_match_exato: float
    val_tot_sem_match_exato: float
    val_tot_sem_match_exato_no_prazo: float
    val_tot_sem_match_exato_vencido: float
    val_tot_match_revisado: float
    val_tot_conflito_cnes: float
    val_tot_sem_match: float
    aviso_prazo_federal: str


class CompetencesResponse(BaseModel):
    meta: ApiMeta
    total_items: int
    items: list[CompetenceSummaryItem]


class ResumoGeralResponse(BaseModel):
    meta: ApiMeta
    reconciliacao_silver_gold: dict[str, Any]
    valores_separados_eventos_rj: dict[str, Any]
    visao_contas_unicas_deduplicadas: dict[str, Any]
    fila_operacional_resumo: dict[str, Any]
    coortes_por_competencia: list[CompetenceSummaryItem]
    distribuicao_faixa_prazo: list[dict[str, Any]]


class HospitalAggregateItem(BaseModel):
    uf: str
    cnes: str
    cnes_nome_fantasia: str
    cnes_esfera_desc: str | None = None
    munic_mov: str | None = None
    municipio_mov_nome: str | None = None
    competencia_referencia_iso: str
    min_comp_futuras_obs: int
    max_comp_futuras_obs: int
    qtd_rj_total: int
    qtd_contas_unicas: int
    qtd_match_exato: int
    qtd_revisado_sem_exato: int
    qtd_conflito_cnes: int
    qtd_sem_match: int
    qtd_sem_match_exato: int
    qtd_sem_match_exato_no_prazo: int
    qtd_sem_match_exato_vencido: int
    taxa_recuperacao_exata_pct: float
    val_tot_rejeitado: float
    val_tot_match_exato: float
    val_tot_sem_match_exato: float
    val_tot_sem_match_exato_no_prazo: float
    val_tot_sem_match_exato_vencido: float
    val_tot_match_revisado: float
    val_tot_conflito_cnes: float
    val_tot_sem_match: float
    qtd_contas_unicas_fila_no_prazo: int
    val_contas_unicas_fila_no_prazo: float


class PaginatedHospitalsResponse(BaseModel):
    meta: ApiMeta
    pagination: PaginationInfo
    sort: SortInfo
    filters: dict[str, Any]
    items: list[HospitalAggregateItem]


class HospitalDetailResponse(BaseModel):
    meta: ApiMeta
    hospital: HospitalAggregateItem
    fila_resumo: dict[str, Any]
    por_competencia: list[dict[str, Any]]
    por_faixa_prazo: list[dict[str, Any]]
    top_procedimentos: list[dict[str, Any]]
    top_erros: list[dict[str, Any]]


class MunicipalityAggregateItem(BaseModel):
    uf: str
    munic_mov: str
    municipio_mov_nome: str
    qtd_hospitais_distintos: int
    competencia_referencia_iso: str
    qtd_rj_total: int
    qtd_contas_unicas: int
    qtd_match_exato: int
    qtd_revisado_sem_exato: int
    qtd_conflito_cnes: int
    qtd_sem_match: int
    qtd_sem_match_exato: int
    qtd_sem_match_exato_no_prazo: int
    qtd_sem_match_exato_vencido: int
    taxa_recuperacao_exata_pct: float
    val_tot_rejeitado: float
    val_tot_match_exato: float
    val_tot_sem_match_exato: float
    val_tot_sem_match_exato_no_prazo: float
    val_tot_sem_match_exato_vencido: float
    val_tot_match_revisado: float
    val_tot_conflito_cnes: float
    val_tot_sem_match: float


class PaginatedMunicipalitiesResponse(BaseModel):
    meta: ApiMeta
    pagination: PaginationInfo
    sort: SortInfo
    filters: dict[str, Any]
    items: list[MunicipalityAggregateItem]


class ProcedureAggregateItem(BaseModel):
    uf: str
    proc_rea: str
    proc_rea_nome: str
    proc_rea_grupo_codigo: str | None = None
    proc_rea_grupo_nome: str | None = None
    complex: str | None = None
    competencia_referencia_iso: str
    qtd_rj_total: int
    qtd_contas_unicas: int
    qtd_match_exato: int
    qtd_revisado_sem_exato: int
    qtd_conflito_cnes: int
    qtd_sem_match: int
    qtd_sem_match_exato: int
    qtd_sem_match_exato_no_prazo: int
    qtd_sem_match_exato_vencido: int
    taxa_recuperacao_exata_pct: float
    val_tot_rejeitado: float
    val_tot_match_exato: float
    val_tot_sem_match_exato: float
    val_tot_sem_match_exato_no_prazo: float
    val_tot_sem_match_exato_vencido: float
    val_tot_match_revisado: float
    val_tot_conflito_cnes: float
    val_tot_sem_match: float


class PaginatedProceduresResponse(BaseModel):
    meta: ApiMeta
    pagination: PaginationInfo
    sort: SortInfo
    filters: dict[str, Any]
    items: list[ProcedureAggregateItem]


class ErrorCodeAggregateItem(BaseModel):
    uf: str
    co_erro_principal: str
    co_erro_principal_desc: str
    competencia_referencia_iso: str
    qtd_rj_total: int
    qtd_contas_unicas: int
    qtd_match_exato: int
    qtd_revisado_sem_exato: int
    qtd_conflito_cnes: int
    qtd_sem_match: int
    qtd_sem_match_exato: int
    qtd_sem_match_exato_no_prazo: int
    qtd_sem_match_exato_vencido: int
    taxa_recuperacao_exata_pct: float
    val_tot_rejeitado: float
    val_tot_match_exato: float
    val_tot_sem_match_exato: float
    val_tot_sem_match_exato_no_prazo: float
    val_tot_sem_match_exato_vencido: float
    val_tot_match_revisado: float
    val_tot_conflito_cnes: float
    val_tot_sem_match: float


class PaginatedErrorsResponse(BaseModel):
    meta: ApiMeta
    pagination: PaginationInfo
    sort: SortInfo
    filters: dict[str, Any]
    items: list[ErrorCodeAggregateItem]


class DeadlineBucketItem(BaseModel):
    uf: str
    competencia_referencia_iso: str
    faixa_prazo: str
    dentro_prazo_estimado: bool
    ordem_faixa: int
    qtd_rj_total: int
    qtd_contas_unicas: int
    qtd_match_exato: int
    qtd_revisado_sem_exato: int
    qtd_conflito_cnes: int
    qtd_sem_match: int
    qtd_sem_match_exato: int
    qtd_sem_match_exato_no_prazo: int
    qtd_sem_match_exato_vencido: int
    taxa_recuperacao_exata_pct: float
    val_tot_rejeitado: float
    val_tot_match_exato: float
    val_tot_sem_match_exato: float
    val_tot_sem_match_exato_no_prazo: float
    val_tot_sem_match_exato_vencido: float
    val_tot_match_revisado: float
    val_tot_conflito_cnes: float
    val_tot_sem_match: float
    aviso_prazo_federal: str


class DeadlineBucketsResponse(BaseModel):
    meta: ApiMeta
    total_items: int
    items: list[DeadlineBucketItem]


class QueueItem(BaseModel):
    rank_prioridade: int
    conta_key: str
    n_aih: str
    cnes: str
    cnes_nome_fantasia: str | None = None
    cnes_esfera_desc: str | None = None
    munic_mov: str | None = None
    municipio_mov_nome: str | None = None
    ident: str
    proc_rea: str | None = None
    proc_rea_nome: str | None = None
    proc_rea_grupo_codigo: str | None = None
    proc_rea_grupo_nome: str | None = None
    complex: str | None = None
    financ: str | None = None
    er_erro_principal_codigo: str | None = None
    er_erro_principal_desc: str | None = None
    er_qtd_erros: int | None = None
    st_bloq: str | None = None
    st_bloq_desc: str | None = None
    st_mot_blo: str | None = None
    st_mot_blo_desc: str | None = None
    competencia_rj: str
    competencia_rj_iso: str
    primeira_comp_rj_conta: str
    qtd_comp_rj_conta: int
    dt_inter: str | None = None
    dt_saida: str | None = None
    competencia_alta: str | None = None
    competencia_limite: str | None = None
    competencia_limite_iso: str | None = None
    competencia_referencia: str
    competencia_referencia_iso: str
    competencias_restantes: int
    dentro_prazo_estimado: bool
    faixa_prazo: str
    subfaixa_fila: str
    prioridade_ordem: int
    val_tot: float
    status_match: str
    flag_match_revisado: bool
    flag_conflito_cnes: bool
    flag_aprovada_em_rd_anterior: bool
    comp_rd_anterior: str | None = None
    competencias_futuras_observadas: int
    nivel_censura_direita: str
    aviso_censura_direita: str
    aviso_prazo_federal: str


class QueueFilteredTotals(BaseModel):
    qtd_contas: int
    val_tot_filtrado: float
    qtd_dentro_prazo: int
    val_tot_dentro_prazo: float
    qtd_vencido_recente_1_comp: int
    val_tot_vencido_recente_1_comp: float
    qtd_alerta_aprovada_rd_anterior: int


class PaginatedQueueResponse(BaseModel):
    meta: ApiMeta
    pagination: PaginationInfo
    sort: SortInfo
    filters: dict[str, Any]
    totais_filtrados: QueueFilteredTotals
    items: list[QueueItem]


class FiltersDomainResponse(BaseModel):
    meta: ApiMeta
    competencias: list[str]
    faixas_prazo: list[str]
    subfaixas_fila: list[str]
    status_match_fila: list[str]
    municipios: list[dict[str, Any]]
    hospitais: list[dict[str, Any]]
    erros: list[dict[str, Any]]


class QualityResponse(BaseModel):
    meta: ApiMeta
    qualidade_cruzamento: dict[str, Any]
    amostra_anonimizada_match_revisado: list[dict[str, Any]]


class ReportResponse(BaseModel):
    meta: ApiMeta
    caminho_relatorio: str
    tamanho_bytes: int
    sha256: str
    sha256_resumido: str
    conteudo_markdown: str


class RefreshRequest(BaseModel):
    incluir_fetch: bool = Field(
        default=True,
        description="Quando true, inclui coleta no DATASUS antes de converter/reprocessar.",
    )
    force_check: bool = Field(
        default=False,
        description="Quando true, revalida bytes/SHA-256 dos arquivos remotos no FTP.",
    )


class RefreshJobResponse(BaseModel):
    job_id: str | None = None
    status: str
    uf: str
    competencia_referencia: str
    incluir_fetch: bool
    force_check: bool
    iniciado_em: str | None = None
    finalizado_em: str | None = None
    etapa_atual: str | None = None
    etapa_indice: int
    total_etapas: int
    percentual: int
    mensagem: str
    arquivos_processados: int
    etapas_concluidas: list[str]
    erros: list[dict[str, Any]]
    resumo_final: dict[str, Any] | None = None

