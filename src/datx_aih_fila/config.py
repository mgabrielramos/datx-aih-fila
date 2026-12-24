"""Configuração centralizada do projeto datx-aih-fila."""

from __future__ import annotations

from pathlib import Path

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from datx_aih_fila.competence import format_competence, parse_competence


class Settings(BaseSettings):
    """Parâmetros operacionais e caminhos do pipeline, API interna e PWA."""

    model_config = SettingsConfigDict(
        env_prefix="DATX_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    uf: str = Field(default="SP", description="Sigla da UF (2 letras) para coleta SIH/DATASUS.")
    qtd_competencias: int = Field(
        default=6,
        ge=1,
        le=36,
        description="Quantidade de competências mensais mais recentes a coletar.",
    )
    competencia_referencia: str = Field(
        default="2026-12",
        description=(
            "Competência de referência (YYYY-MM ou YYYYMM) para o cálculo do prazo "
            "federal estimado (Portaria SAES/MS nº 1.110/2021)."
        ),
    )
    incluir_er: bool = Field(
        default=True,
        description="Inclui arquivo complementar ER (códigos de erro CO_ERRO) como enriquecimento.",
    )
    incluir_auxiliares: bool = Field(
        default=True,
        description=(
            "Tenta carregar nomes de hospitais (CNES) e descrições de procedimentos (SIGTAP) "
            "com fallback resiliente caso indisponíveis."
        ),
    )

    ftp_host: str = Field(default="ftp.datasus.gov.br")
    sih_ftp_dir: str = Field(default="/dissemin/publicos/SIHSUS/200801_/Dados")
    sih_aux_ftp_dir: str = Field(default="/dissemin/publicos/SIHSUS/200801_/Auxiliar")
    sih_aux_filename: str = Field(default="TAB_SIH.zip")
    sigtap_ftp_host: str = Field(default="ftp2.datasus.gov.br")
    sigtap_ftp_dir: str = Field(default="/pub/sistemas/tup/downloads")
    cnes_estabelecimentos_url: str = Field(
        default=(
            "https://s3.sa-east-1.amazonaws.com/ckan.saude.gov.br/"
            "CNES/cnes_estabelecimentos_csv.zip"
        )
    )
    ftp_timeout_seconds: int = Field(default=60, ge=5, le=600)
    http_timeout_seconds: int = Field(default=90, ge=5, le=600)

    project_root: Path = Field(
        default_factory=lambda: Path(__file__).resolve().parents[2],
        description="Diretório raiz do repositório.",
    )
    data_dir: Path = Field(default=Path("data"))
    outputs_dir: Path = Field(default=Path("outputs"))
    reports_dir: Path = Field(default=Path("reports"))

    api_host: str = Field(default="0.0.0.0")
    api_port: int = Field(default=8000, ge=1, le=65535)

    auth_enabled: bool = Field(
        default=False,
        description=(
            "Quando true, exige login (sessão cookie ou HTTP Basic) para acessar app e API."
        ),
    )
    auth_username: str = Field(
        default="admin",
        description="Usuário padrão quando DATX_AUTH_ENABLED=true.",
    )
    auth_password: str = Field(
        default="",
        description="Senha configurada via variável de ambiente quando DATX_AUTH_ENABLED=true.",
    )
    auth_secret_key: str = Field(
        default="",
        description="Chave HMAC-SHA256 para assinar cookies de sessão (auto-gerada se omitida).",
    )
    auth_session_hours: int = Field(default=24, ge=1, le=720)
    allow_web_refresh: bool = Field(
        default=True,
        description=(
            "Permite disparar o pipeline completo via POST /api/v1/jobs/refresh. "
            "Defina false em planos gratuitos de 512 MB (ex.: Render Free)."
        ),
    )

    @field_validator("uf")
    @classmethod
    def _validate_uf(cls, value: str) -> str:
        cleaned = value.strip().upper()
        if len(cleaned) != 2 or not cleaned.isalpha():
            raise ValueError(f"UF inválida: '{value}'. Informe 2 letras (ex.: SP).")
        return cleaned

    @field_validator("competencia_referencia")
    @classmethod
    def _validate_competencia_referencia(cls, value: str) -> str:
        return format_competence(parse_competence(value))

    def _resolve_dir(self, path: Path) -> Path:
        return path if path.is_absolute() else (self.project_root / path).resolve()

    @property
    def competencia_referencia_yyyymm(self) -> str:
        return parse_competence(self.competencia_referencia)

    @property
    def competencia_referencia_iso(self) -> str:
        return format_competence(self.competencia_referencia)

    @property
    def resolved_data_dir(self) -> Path:
        return self._resolve_dir(self.data_dir)

    @property
    def resolved_outputs_dir(self) -> Path:
        return self._resolve_dir(self.outputs_dir)

    @property
    def resolved_reports_dir(self) -> Path:
        return self._resolve_dir(self.reports_dir)

    @property
    def raw_dir(self) -> Path:
        return self.resolved_data_dir / "raw"

    @property
    def bronze_dir(self) -> Path:
        return self.resolved_data_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        return self.resolved_data_dir / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.resolved_data_dir / "gold"

    @property
    def deploy_snapshot_dir(self) -> Path:
        return (
            self.resolved_data_dir
            / "deploy_snapshot"
            / f"uf={self.uf}"
            / f"ref={self.competencia_referencia_yyyymm}"
        )

    @property
    def aux_dir(self) -> Path:
        return self.resolved_data_dir / "aux"

    @property
    def metadata_dir(self) -> Path:
        return self.resolved_data_dir / "metadata"

    @property
    def metadata_db_path(self) -> Path:
        return self.metadata_dir / "catalog.duckdb"

    @property
    def public_outputs_dir(self) -> Path:
        return self.resolved_outputs_dir / "public"

    @property
    def operacional_outputs_dir(self) -> Path:
        return self.resolved_outputs_dir / "operacional"

    def ensure_directories(self) -> None:
        """Garante a existência da árvore de diretórios do pipeline."""
        for directory in (
            self.raw_dir,
            self.bronze_dir,
            self.silver_dir,
            self.gold_dir,
            self.aux_dir,
            self.metadata_dir,
            self.public_outputs_dir,
            self.operacional_outputs_dir,
            self.resolved_reports_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)

    def to_public_dict(self) -> dict[str, object]:
        """Retorna resumo serializável da configuração efetiva (sem segredos)."""
        return {
            "uf": self.uf,
            "qtd_competencias": self.qtd_competencias,
            "competencia_referencia": self.competencia_referencia_iso,
            "competencia_referencia_yyyymm": self.competencia_referencia_yyyymm,
            "incluir_er": self.incluir_er,
            "incluir_auxiliares": self.incluir_auxiliares,
            "ftp_host": self.ftp_host,
            "sih_ftp_dir": self.sih_ftp_dir,
            "metadata_db_path": str(self.metadata_db_path),
            "public_outputs_dir": str(self.public_outputs_dir),
            "operacional_outputs_dir": str(self.operacional_outputs_dir),
            "reports_dir": str(self.resolved_reports_dir),
            "auth_enabled": self.auth_enabled,
            "allow_web_refresh": self.allow_web_refresh,
        }
