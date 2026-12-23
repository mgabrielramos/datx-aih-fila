"""Catálogo de metadados e trilha de auditoria do pipeline em DuckDB.

Registra de forma idempotente:
1. meta_ingestao_arquivos: origem FTP, competência, data UTC de coleta, tamanho e SHA-256;
2. meta_conversao_bronze: integridade da conversão .dbc -> .parquet;
3. meta_fontes_auxiliares: estado das fontes enriquecedoras opcionais (ER, CNES, SIGTAP);
4. meta_execucoes_pipeline: histórico de execuções, progresso, arquivos processados e erros
   (consumido pela CLI, pela API interna e pelo botão 'Atualizar dados' do PWA).
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS meta_ingestao_arquivos (
    arquivo_id VARCHAR PRIMARY KEY,
    tipo_arquivo VARCHAR NOT NULL,
    uf VARCHAR NOT NULL,
    competencia VARCHAR NOT NULL,
    nome_arquivo VARCHAR NOT NULL,
    url_origem VARCHAR NOT NULL,
    caminho_local VARCHAR NOT NULL,
    tamanho_bytes BIGINT NOT NULL,
    sha256 VARCHAR NOT NULL,
    mtime_ftp VARCHAR,
    coletado_em_utc TIMESTAMP NOT NULL,
    status VARCHAR NOT NULL,
    eh_versao_atual BOOLEAN NOT NULL DEFAULT TRUE,
    mensagem_erro VARCHAR
);

CREATE TABLE IF NOT EXISTS meta_conversao_bronze (
    conversao_id VARCHAR PRIMARY KEY,
    tipo_arquivo VARCHAR NOT NULL,
    uf VARCHAR NOT NULL,
    competencia VARCHAR NOT NULL,
    arquivo_dbc_sha256 VARCHAR NOT NULL,
    conversor_versao VARCHAR NOT NULL DEFAULT 'v1',
    caminho_parquet VARCHAR NOT NULL,
    tamanho_parquet_bytes BIGINT NOT NULL DEFAULT 0,
    parquet_sha256 VARCHAR NOT NULL,
    linhas_convertidas BIGINT NOT NULL,
    colunas_convertidas INTEGER NOT NULL,
    duracao_segundos DOUBLE NOT NULL,
    convertido_em_utc TIMESTAMP NOT NULL,
    status VARCHAR NOT NULL,
    eh_versao_atual BOOLEAN NOT NULL DEFAULT TRUE,
    mensagem_erro VARCHAR
);

CREATE TABLE IF NOT EXISTS meta_fontes_auxiliares (
    fonte VARCHAR PRIMARY KEY,
    obrigatoria BOOLEAN NOT NULL,
    status VARCHAR NOT NULL,
    url_origem VARCHAR,
    caminho_local VARCHAR,
    sha256 VARCHAR,
    registros_carregados BIGINT NOT NULL DEFAULT 0,
    atualizado_em_utc TIMESTAMP NOT NULL,
    aviso VARCHAR
);

CREATE TABLE IF NOT EXISTS meta_transformacao_silver (
    transformacao_id VARCHAR PRIMARY KEY,
    entidade VARCHAR NOT NULL,
    uf VARCHAR NOT NULL,
    competencia VARCHAR NOT NULL,
    input_fingerprint_sha256 VARCHAR NOT NULL,
    silver_regra_versao VARCHAR NOT NULL,
    caminho_parquet VARCHAR NOT NULL,
    tamanho_parquet_bytes BIGINT NOT NULL DEFAULT 0,
    parquet_sha256 VARCHAR NOT NULL,
    linhas_saida BIGINT NOT NULL,
    colunas_saida INTEGER NOT NULL,
    duplicatas_chave BIGINT NOT NULL DEFAULT 0,
    duracao_segundos DOUBLE NOT NULL,
    processado_em_utc TIMESTAMP NOT NULL,
    status VARCHAR NOT NULL,
    eh_versao_atual BOOLEAN NOT NULL DEFAULT TRUE,
    mensagem_erro VARCHAR
);

CREATE TABLE IF NOT EXISTS meta_transformacao_gold (
    gold_id VARCHAR PRIMARY KEY,
    entidade VARCHAR NOT NULL,
    uf VARCHAR NOT NULL,
    competencia_referencia VARCHAR NOT NULL,
    input_fingerprint_sha256 VARCHAR NOT NULL,
    gold_regra_versao VARCHAR NOT NULL,
    caminho_parquet VARCHAR NOT NULL,
    caminho_csv VARCHAR,
    tamanho_parquet_bytes BIGINT NOT NULL DEFAULT 0,
    parquet_sha256 VARCHAR NOT NULL,
    linhas_saida BIGINT NOT NULL,
    colunas_saida INTEGER NOT NULL,
    duracao_segundos DOUBLE NOT NULL,
    processado_em_utc TIMESTAMP NOT NULL,
    status VARCHAR NOT NULL,
    eh_versao_atual BOOLEAN NOT NULL DEFAULT TRUE,
    mensagem_erro VARCHAR
);

CREATE TABLE IF NOT EXISTS meta_execucoes_pipeline (
    run_id VARCHAR PRIMARY KEY,
    etapa VARCHAR NOT NULL,
    uf VARCHAR NOT NULL,
    competencias_json VARCHAR,
    competencia_referencia VARCHAR NOT NULL,
    iniciado_em_utc TIMESTAMP NOT NULL,
    finalizado_em_utc TIMESTAMP,
    status VARCHAR NOT NULL,
    progresso_pct INTEGER NOT NULL DEFAULT 0,
    etapa_atual VARCHAR,
    arquivos_processados INTEGER NOT NULL DEFAULT 0,
    resumo_json VARCHAR,
    erro VARCHAR
);
"""

MIGRATIONS_DDL = (
    "ALTER TABLE meta_conversao_bronze "
    "ADD COLUMN IF NOT EXISTS conversor_versao VARCHAR DEFAULT 'v1'",
    "ALTER TABLE meta_conversao_bronze "
    "ADD COLUMN IF NOT EXISTS tamanho_parquet_bytes BIGINT DEFAULT 0",
)


def compute_sha256(file_path: Path, chunk_size: int = 1024 * 1024) -> str:
    """Calcula SHA-256 de um arquivo em streaming."""
    digest = hashlib.sha256()
    with file_path.open("rb") as handle:
        while chunk := handle.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def utc_now() -> datetime:
    """Retorna timestamp UTC naive compatível com TIMESTAMP do DuckDB."""
    return datetime.now(UTC).replace(tzinfo=None)


class MetadataStore:
    """Repositório auditável de metadados e execuções em DuckDB."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path

    def _connect(self) -> duckdb.DuckDBPyConnection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        return duckdb.connect(str(self.db_path))

    def initialize(self) -> None:
        """Cria ou migra as tabelas de metadados caso ainda não existam (idempotente)."""
        with self._connect() as con:
            con.execute(SCHEMA_DDL)
            for stmt in MIGRATIONS_DDL:
                con.execute(stmt)

    def get_active_ingestion(
        self, tipo_arquivo: str, uf: str, competencia: str
    ) -> dict[str, Any] | None:
        """Retorna o registro ativo mais recente para (tipo_arquivo, uf, competencia)."""
        with self._connect() as con:
            row = con.execute(
                """
                SELECT arquivo_id, tipo_arquivo, uf, competencia, nome_arquivo,
                       url_origem, caminho_local, tamanho_bytes, sha256, mtime_ftp,
                       coletado_em_utc, status, eh_versao_atual, mensagem_erro
                FROM meta_ingestao_arquivos
                WHERE tipo_arquivo = ? AND uf = ? AND competencia = ?
                  AND eh_versao_atual = TRUE
                ORDER BY coletado_em_utc DESC
                LIMIT 1
                """,
                [tipo_arquivo.upper(), uf.upper(), competencia],
            ).fetchone()
            if not row:
                return None
            cols = [
                "arquivo_id",
                "tipo_arquivo",
                "uf",
                "competencia",
                "nome_arquivo",
                "url_origem",
                "caminho_local",
                "tamanho_bytes",
                "sha256",
                "mtime_ftp",
                "coletado_em_utc",
                "status",
                "eh_versao_atual",
                "mensagem_erro",
            ]
            return dict(zip(cols, row, strict=True))

    def record_ingestion(
        self,
        *,
        tipo_arquivo: str,
        uf: str,
        competencia: str,
        nome_arquivo: str,
        url_origem: str,
        caminho_local: Path,
        tamanho_bytes: int,
        sha256: str,
        mtime_ftp: str | None = None,
        status: str = "ok",
        mensagem_erro: str | None = None,
    ) -> tuple[str, bool]:
        """Registra ingestão de forma idempotente.

        Retorna `(arquivo_id, foi_novo_ou_atualizado)`:
        - Se já existe versão ativa com o mesmo SHA-256 e status 'ok', não duplica o registro
          e retorna `(arquivo_id_existente, False)`.
        - Se o SHA-256 mudou (ex.: reprocessamento oficial do DATASUS), desativa a versão
          anterior e grava uma nova versão ativa, retornando `(novo_arquivo_id, True)`.
        """
        tipo = tipo_arquivo.upper()
        uf_norm = uf.upper()
        existing = self.get_active_ingestion(tipo, uf_norm, competencia)
        if existing and existing["sha256"] == sha256 and existing["status"] == status:
            return str(existing["arquivo_id"]), False

        arquivo_id = str(uuid.uuid4())
        now = utc_now()
        with self._connect() as con:
            con.execute(
                """
                UPDATE meta_ingestao_arquivos
                SET eh_versao_atual = FALSE
                WHERE tipo_arquivo = ? AND uf = ? AND competencia = ?
                  AND eh_versao_atual = TRUE
                """,
                [tipo, uf_norm, competencia],
            )
            con.execute(
                """
                INSERT INTO meta_ingestao_arquivos (
                    arquivo_id, tipo_arquivo, uf, competencia, nome_arquivo,
                    url_origem, caminho_local, tamanho_bytes, sha256, mtime_ftp,
                    coletado_em_utc, status, eh_versao_atual, mensagem_erro
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TRUE, ?)
                """,
                [
                    arquivo_id,
                    tipo,
                    uf_norm,
                    competencia,
                    nome_arquivo,
                    url_origem,
                    str(caminho_local),
                    tamanho_bytes,
                    sha256,
                    mtime_ftp,
                    now,
                    status,
                    mensagem_erro,
                ],
            )
        return arquivo_id, True

    def list_active_ingestions(
        self,
        *,
        uf: str,
        competencias: list[str] | None = None,
        status: str | None = "ok",
    ) -> list[dict[str, Any]]:
        """Lista ingestões ativas de uma UF ordenadas por competência e tipo."""
        uf_norm = uf.upper()
        with self._connect() as con:
            query = """
                SELECT arquivo_id, tipo_arquivo, uf, competencia, nome_arquivo,
                       url_origem, caminho_local, tamanho_bytes, sha256, mtime_ftp,
                       coletado_em_utc, status, eh_versao_atual, mensagem_erro
                FROM meta_ingestao_arquivos
                WHERE uf = ? AND eh_versao_atual = TRUE
            """
            params: list[Any] = [uf_norm]
            if status is not None:
                query += " AND status = ?"
                params.append(status)
            if competencias:
                placeholders = ", ".join(["?"] * len(competencias))
                query += f" AND competencia IN ({placeholders})"
                params.extend(competencias)
            query += (
                " ORDER BY competencia ASC, "
                "CASE tipo_arquivo WHEN 'RJ' THEN 1 WHEN 'RD' THEN 2 WHEN 'ER' THEN 3 ELSE 4 END"
            )
            rows = con.execute(query, params).fetchall()
        cols = [
            "arquivo_id",
            "tipo_arquivo",
            "uf",
            "competencia",
            "nome_arquivo",
            "url_origem",
            "caminho_local",
            "tamanho_bytes",
            "sha256",
            "mtime_ftp",
            "coletado_em_utc",
            "status",
            "eh_versao_atual",
            "mensagem_erro",
        ]
        return [dict(zip(cols, row, strict=True)) for row in rows]

    def get_active_bronze_conversion(
        self, tipo_arquivo: str, uf: str, competencia: str
    ) -> dict[str, Any] | None:
        """Retorna a conversão Bronze ativa mais recente para (tipo_arquivo, uf, competencia)."""
        with self._connect() as con:
            row = con.execute(
                """
                SELECT conversao_id, tipo_arquivo, uf, competencia, arquivo_dbc_sha256,
                       conversor_versao, caminho_parquet, tamanho_parquet_bytes,
                       parquet_sha256, linhas_convertidas, colunas_convertidas,
                       duracao_segundos, convertido_em_utc, status, eh_versao_atual,
                       mensagem_erro
                FROM meta_conversao_bronze
                WHERE tipo_arquivo = ? AND uf = ? AND competencia = ?
                  AND eh_versao_atual = TRUE
                ORDER BY convertido_em_utc DESC
                LIMIT 1
                """,
                [tipo_arquivo.upper(), uf.upper(), competencia],
            ).fetchone()
            if not row:
                return None
            cols = [
                "conversao_id",
                "tipo_arquivo",
                "uf",
                "competencia",
                "arquivo_dbc_sha256",
                "conversor_versao",
                "caminho_parquet",
                "tamanho_parquet_bytes",
                "parquet_sha256",
                "linhas_convertidas",
                "colunas_convertidas",
                "duracao_segundos",
                "convertido_em_utc",
                "status",
                "eh_versao_atual",
                "mensagem_erro",
            ]
            return dict(zip(cols, row, strict=True))

    def count_bronze_rows(self) -> tuple[int, int]:
        """Retorna (total_registros, registros_ativos) em meta_conversao_bronze."""
        with self._connect() as con:
            row = con.execute(
                """
                SELECT COUNT(*),
                       COALESCE(SUM(CASE WHEN eh_versao_atual THEN 1 ELSE 0 END), 0)
                FROM meta_conversao_bronze
                """
            ).fetchone()
            return int(row[0]), int(row[1])

    def record_bronze_conversion(
        self,
        *,
        tipo_arquivo: str,
        uf: str,
        competencia: str,
        arquivo_dbc_sha256: str,
        conversor_versao: str = "v1",
        caminho_parquet: Path,
        tamanho_parquet_bytes: int = 0,
        parquet_sha256: str,
        linhas_convertidas: int,
        colunas_convertidas: int,
        duracao_segundos: float,
        status: str = "ok",
        mensagem_erro: str | None = None,
    ) -> tuple[str, bool]:
        """Registra conversão DBC -> Parquet de forma idempotente por hash do DBC + conversor."""
        tipo = tipo_arquivo.upper()
        uf_norm = uf.upper()
        with self._connect() as con:
            existing = con.execute(
                """
                SELECT conversao_id, arquivo_dbc_sha256, conversor_versao,
                       parquet_sha256, status, mensagem_erro
                FROM meta_conversao_bronze
                WHERE tipo_arquivo = ? AND uf = ? AND competencia = ?
                  AND eh_versao_atual = TRUE
                LIMIT 1
                """,
                [tipo, uf_norm, competencia],
            ).fetchone()
            if (
                existing
                and existing[1] == arquivo_dbc_sha256
                and existing[2] == conversor_versao
                and existing[3] == parquet_sha256
                and existing[4] == status
                and existing[5] == mensagem_erro
            ):
                return str(existing[0]), False

            conversao_id = str(uuid.uuid4())
            con.execute(
                """
                UPDATE meta_conversao_bronze
                SET eh_versao_atual = FALSE
                WHERE tipo_arquivo = ? AND uf = ? AND competencia = ?
                  AND eh_versao_atual = TRUE
                """,
                [tipo, uf_norm, competencia],
            )
            con.execute(
                """
                INSERT INTO meta_conversao_bronze (
                    conversao_id, tipo_arquivo, uf, competencia, arquivo_dbc_sha256,
                    conversor_versao, caminho_parquet, tamanho_parquet_bytes, parquet_sha256,
                    linhas_convertidas, colunas_convertidas, duracao_segundos,
                    convertido_em_utc, status, eh_versao_atual, mensagem_erro
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TRUE, ?)
                """,
                [
                    conversao_id,
                    tipo,
                    uf_norm,
                    competencia,
                    arquivo_dbc_sha256,
                    conversor_versao,
                    str(caminho_parquet),
                    tamanho_parquet_bytes,
                    parquet_sha256,
                    linhas_convertidas,
                    colunas_convertidas,
                    duracao_segundos,
                    utc_now(),
                    status,
                    mensagem_erro,
                ],
            )
            return conversao_id, True

    def list_active_bronze_conversions(
        self,
        *,
        uf: str,
        competencias: list[str] | None = None,
        status: str | None = "ok",
    ) -> list[dict[str, Any]]:
        """Lista conversões Bronze ativas de uma UF ordenadas por competência e tipo."""
        uf_norm = uf.upper()
        with self._connect() as con:
            query = """
                SELECT conversao_id, tipo_arquivo, uf, competencia, arquivo_dbc_sha256,
                       conversor_versao, caminho_parquet, tamanho_parquet_bytes,
                       parquet_sha256, linhas_convertidas, colunas_convertidas,
                       duracao_segundos, convertido_em_utc, status, eh_versao_atual,
                       mensagem_erro
                FROM meta_conversao_bronze
                WHERE uf = ? AND eh_versao_atual = TRUE
            """
            params: list[Any] = [uf_norm]
            if status is not None:
                query += " AND status = ?"
                params.append(status)
            if competencias:
                placeholders = ", ".join(["?"] * len(competencias))
                query += f" AND competencia IN ({placeholders})"
                params.extend(competencias)
            query += (
                " ORDER BY competencia ASC, "
                "CASE tipo_arquivo WHEN 'RJ' THEN 1 WHEN 'RD' THEN 2 WHEN 'ER' THEN 3 ELSE 4 END"
            )
            rows = con.execute(query, params).fetchall()
        cols = [
            "conversao_id",
            "tipo_arquivo",
            "uf",
            "competencia",
            "arquivo_dbc_sha256",
            "conversor_versao",
            "caminho_parquet",
            "tamanho_parquet_bytes",
            "parquet_sha256",
            "linhas_convertidas",
            "colunas_convertidas",
            "duracao_segundos",
            "convertido_em_utc",
            "status",
            "eh_versao_atual",
            "mensagem_erro",
        ]
        return [dict(zip(cols, row, strict=True)) for row in rows]

    def get_active_silver_transformation(
        self, entidade: str, uf: str, competencia: str
    ) -> dict[str, Any] | None:
        """Retorna a transformação Silver ativa para (entidade, uf, competencia)."""
        with self._connect() as con:
            row = con.execute(
                """
                SELECT transformacao_id, entidade, uf, competencia, input_fingerprint_sha256,
                       silver_regra_versao, caminho_parquet, tamanho_parquet_bytes,
                       parquet_sha256, linhas_saida, colunas_saida, duplicatas_chave,
                       duracao_segundos, processado_em_utc, status, eh_versao_atual,
                       mensagem_erro
                FROM meta_transformacao_silver
                WHERE entidade = ? AND uf = ? AND competencia = ?
                  AND eh_versao_atual = TRUE
                ORDER BY processado_em_utc DESC
                LIMIT 1
                """,
                [entidade, uf.upper(), competencia],
            ).fetchone()
            if not row:
                return None
            cols = [
                "transformacao_id",
                "entidade",
                "uf",
                "competencia",
                "input_fingerprint_sha256",
                "silver_regra_versao",
                "caminho_parquet",
                "tamanho_parquet_bytes",
                "parquet_sha256",
                "linhas_saida",
                "colunas_saida",
                "duplicatas_chave",
                "duracao_segundos",
                "processado_em_utc",
                "status",
                "eh_versao_atual",
                "mensagem_erro",
            ]
            return dict(zip(cols, row, strict=True))

    def count_silver_rows(self) -> tuple[int, int]:
        """Retorna (total_registros, registros_ativos) em meta_transformacao_silver."""
        with self._connect() as con:
            row = con.execute(
                """
                SELECT COUNT(*),
                       COALESCE(SUM(CASE WHEN eh_versao_atual THEN 1 ELSE 0 END), 0)
                FROM meta_transformacao_silver
                """
            ).fetchone()
            return int(row[0]), int(row[1])

    def record_silver_transformation(
        self,
        *,
        entidade: str,
        uf: str,
        competencia: str,
        input_fingerprint_sha256: str,
        silver_regra_versao: str,
        caminho_parquet: Path,
        tamanho_parquet_bytes: int,
        parquet_sha256: str,
        linhas_saida: int,
        colunas_saida: int,
        duplicatas_chave: int,
        duracao_segundos: float,
        status: str = "ok",
        mensagem_erro: str | None = None,
    ) -> tuple[str, bool]:
        """Registra transformação Silver de forma idempotente e versionada."""
        uf_norm = uf.upper()
        with self._connect() as con:
            existing = con.execute(
                """
                SELECT transformacao_id, input_fingerprint_sha256, silver_regra_versao,
                       parquet_sha256, status, mensagem_erro
                FROM meta_transformacao_silver
                WHERE entidade = ? AND uf = ? AND competencia = ?
                  AND eh_versao_atual = TRUE
                LIMIT 1
                """,
                [entidade, uf_norm, competencia],
            ).fetchone()
            if (
                existing
                and existing[1] == input_fingerprint_sha256
                and existing[2] == silver_regra_versao
                and existing[3] == parquet_sha256
                and existing[4] == status
                and existing[5] == mensagem_erro
            ):
                return str(existing[0]), False

            transformacao_id = str(uuid.uuid4())
            con.execute(
                """
                UPDATE meta_transformacao_silver
                SET eh_versao_atual = FALSE
                WHERE entidade = ? AND uf = ? AND competencia = ?
                  AND eh_versao_atual = TRUE
                """,
                [entidade, uf_norm, competencia],
            )
            con.execute(
                """
                INSERT INTO meta_transformacao_silver (
                    transformacao_id, entidade, uf, competencia, input_fingerprint_sha256,
                    silver_regra_versao, caminho_parquet, tamanho_parquet_bytes,
                    parquet_sha256, linhas_saida, colunas_saida, duplicatas_chave,
                    duracao_segundos, processado_em_utc, status, eh_versao_atual, mensagem_erro
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TRUE, ?)
                """,
                [
                    transformacao_id,
                    entidade,
                    uf_norm,
                    competencia,
                    input_fingerprint_sha256,
                    silver_regra_versao,
                    str(caminho_parquet),
                    tamanho_parquet_bytes,
                    parquet_sha256,
                    linhas_saida,
                    colunas_saida,
                    duplicatas_chave,
                    duracao_segundos,
                    utc_now(),
                    status,
                    mensagem_erro,
                ],
            )
            return transformacao_id, True

    def list_active_silver_transformations(
        self,
        uf: str,
        *,
        entidade: str | None = None,
        competencias: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Lista transformações Silver ativas com status 'ok' para uma UF."""
        query = """
            SELECT transformacao_id, entidade, uf, competencia, input_fingerprint_sha256,
                   silver_regra_versao, caminho_parquet, tamanho_parquet_bytes,
                   parquet_sha256, linhas_saida, colunas_saida, duplicatas_chave,
                   duracao_segundos, processado_em_utc, status, eh_versao_atual, mensagem_erro
            FROM meta_transformacao_silver
            WHERE uf = ? AND eh_versao_atual = TRUE AND status = 'ok'
        """
        params: list[Any] = [uf.upper()]
        if entidade is not None:
            query += " AND entidade = ?"
            params.append(entidade)
        if competencias:
            placeholders = ", ".join("?" for _ in competencias)
            query += f" AND competencia IN ({placeholders})"
            params.extend(competencias)
        query += " ORDER BY competencia ASC, entidade ASC"
        cols = [
            "transformacao_id",
            "entidade",
            "uf",
            "competencia",
            "input_fingerprint_sha256",
            "silver_regra_versao",
            "caminho_parquet",
            "tamanho_parquet_bytes",
            "parquet_sha256",
            "linhas_saida",
            "colunas_saida",
            "duplicatas_chave",
            "duracao_segundos",
            "processado_em_utc",
            "status",
            "eh_versao_atual",
            "mensagem_erro",
        ]
        with self._connect() as con:
            rows = con.execute(query, params).fetchall()
            return [dict(zip(cols, r, strict=True)) for r in rows]

    def get_active_gold_transformation(
        self, entidade: str, uf: str, competencia_referencia: str
    ) -> dict[str, Any] | None:
        """Retorna transformação Gold ativa para (entidade, uf, competencia_referencia)."""
        with self._connect() as con:
            row = con.execute(
                """
                SELECT gold_id, entidade, uf, competencia_referencia, input_fingerprint_sha256,
                       gold_regra_versao, caminho_parquet, caminho_csv, tamanho_parquet_bytes,
                       parquet_sha256, linhas_saida, colunas_saida, duracao_segundos,
                       processado_em_utc, status, eh_versao_atual, mensagem_erro
                FROM meta_transformacao_gold
                WHERE entidade = ? AND uf = ? AND competencia_referencia = ?
                  AND eh_versao_atual = TRUE
                ORDER BY processado_em_utc DESC
                LIMIT 1
                """,
                [entidade, uf.upper(), competencia_referencia],
            ).fetchone()
            if not row:
                return None
            cols = [
                "gold_id",
                "entidade",
                "uf",
                "competencia_referencia",
                "input_fingerprint_sha256",
                "gold_regra_versao",
                "caminho_parquet",
                "caminho_csv",
                "tamanho_parquet_bytes",
                "parquet_sha256",
                "linhas_saida",
                "colunas_saida",
                "duracao_segundos",
                "processado_em_utc",
                "status",
                "eh_versao_atual",
                "mensagem_erro",
            ]
            return dict(zip(cols, row, strict=True))

    def count_gold_rows(self) -> tuple[int, int]:
        """Retorna (total_registros, registros_ativos) em meta_transformacao_gold."""
        with self._connect() as con:
            row = con.execute(
                """
                SELECT COUNT(*),
                       COALESCE(SUM(CASE WHEN eh_versao_atual THEN 1 ELSE 0 END), 0)
                FROM meta_transformacao_gold
                """
            ).fetchone()
            return int(row[0]), int(row[1])

    def record_gold_transformation(
        self,
        *,
        entidade: str,
        uf: str,
        competencia_referencia: str,
        input_fingerprint_sha256: str,
        gold_regra_versao: str,
        caminho_parquet: Path,
        caminho_csv: Path | None,
        tamanho_parquet_bytes: int,
        parquet_sha256: str,
        linhas_saida: int,
        colunas_saida: int,
        duracao_segundos: float,
        status: str = "ok",
        mensagem_erro: str | None = None,
    ) -> tuple[str, bool]:
        """Registra transformação Gold de forma idempotente e versionada sem sobrescrita."""
        uf_norm = uf.upper()
        csv_str = str(caminho_csv) if caminho_csv else None
        with self._connect() as con:
            existing = con.execute(
                """
                SELECT gold_id, input_fingerprint_sha256, gold_regra_versao,
                       parquet_sha256, caminho_csv, status, mensagem_erro
                FROM meta_transformacao_gold
                WHERE entidade = ? AND uf = ? AND competencia_referencia = ?
                  AND eh_versao_atual = TRUE
                LIMIT 1
                """,
                [entidade, uf_norm, competencia_referencia],
            ).fetchone()
            if (
                existing
                and existing[1] == input_fingerprint_sha256
                and existing[2] == gold_regra_versao
                and existing[3] == parquet_sha256
                and existing[4] == csv_str
                and existing[5] == status
                and existing[6] == mensagem_erro
            ):
                return str(existing[0]), False

            gold_id = str(uuid.uuid4())
            con.execute(
                """
                UPDATE meta_transformacao_gold
                SET eh_versao_atual = FALSE
                WHERE entidade = ? AND uf = ? AND competencia_referencia = ?
                  AND eh_versao_atual = TRUE
                """,
                [entidade, uf_norm, competencia_referencia],
            )
            con.execute(
                """
                INSERT INTO meta_transformacao_gold (
                    gold_id, entidade, uf, competencia_referencia, input_fingerprint_sha256,
                    gold_regra_versao, caminho_parquet, caminho_csv, tamanho_parquet_bytes,
                    parquet_sha256, linhas_saida, colunas_saida, duracao_segundos,
                    processado_em_utc, status, eh_versao_atual, mensagem_erro
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TRUE, ?)
                """,
                [
                    gold_id,
                    entidade,
                    uf_norm,
                    competencia_referencia,
                    input_fingerprint_sha256,
                    gold_regra_versao,
                    str(caminho_parquet),
                    csv_str,
                    tamanho_parquet_bytes,
                    parquet_sha256,
                    linhas_saida,
                    colunas_saida,
                    duracao_segundos,
                    utc_now(),
                    status,
                    mensagem_erro,
                ],
            )
            return gold_id, True

    def get_auxiliary_source(self, fonte: str) -> dict[str, Any] | None:
        """Retorna o registro atual de uma fonte auxiliar (CNES, SIGTAP, TAB_SIH)."""
        with self._connect() as con:
            row = con.execute(
                """
                SELECT fonte, obrigatoria, status, url_origem, caminho_local,
                       sha256, registros_carregados, atualizado_em_utc, aviso
                FROM meta_fontes_auxiliares
                WHERE fonte = ?
                LIMIT 1
                """,
                [fonte],
            ).fetchone()
            if not row:
                return None
            cols = [
                "fonte",
                "obrigatoria",
                "status",
                "url_origem",
                "caminho_local",
                "sha256",
                "registros_carregados",
                "atualizado_em_utc",
                "aviso",
            ]
            return dict(zip(cols, row, strict=True))

    def count_ingestion_rows(self) -> tuple[int, int]:
        """Retorna (total_registros, registros_ativos) em meta_ingestao_arquivos."""
        with self._connect() as con:
            row = con.execute(
                """
                SELECT COUNT(*),
                       COALESCE(SUM(CASE WHEN eh_versao_atual THEN 1 ELSE 0 END), 0)
                FROM meta_ingestao_arquivos
                """
            ).fetchone()
            return int(row[0]), int(row[1])

    def upsert_auxiliary_source(
        self,
        *,
        fonte: str,
        obrigatoria: bool,
        status: str,
        url_origem: str | None = None,
        caminho_local: Path | None = None,
        sha256: str | None = None,
        registros_carregados: int = 0,
        aviso: str | None = None,
    ) -> bool:
        """Registra ou atualiza fonte auxiliar de forma idempotente.

        Retorna True se o registro foi inserido ou alterado; False se já estava idêntico.
        """
        existing = self.get_auxiliary_source(fonte)
        caminho_str = str(caminho_local) if caminho_local else None
        if (
            existing
            and existing["status"] == status
            and existing["url_origem"] == url_origem
            and existing["caminho_local"] == caminho_str
            and existing["sha256"] == sha256
            and existing["registros_carregados"] == registros_carregados
            and existing["aviso"] == aviso
        ):
            return False

        with self._connect() as con:
            con.execute("DELETE FROM meta_fontes_auxiliares WHERE fonte = ?", [fonte])
            con.execute(
                """
                INSERT INTO meta_fontes_auxiliares (
                    fonte, obrigatoria, status, url_origem, caminho_local,
                    sha256, registros_carregados, atualizado_em_utc, aviso
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    fonte,
                    obrigatoria,
                    status,
                    url_origem,
                    caminho_str,
                    sha256,
                    registros_carregados,
                    utc_now(),
                    aviso,
                ],
            )
        return True

    def start_run(
        self,
        *,
        etapa: str,
        uf: str,
        competencia_referencia: str,
        competencias: list[str] | None = None,
    ) -> str:
        """Inicia uma execução auditável no catálogo e retorna seu `run_id`."""
        run_id = str(uuid.uuid4())
        with self._connect() as con:
            con.execute(
                """
                INSERT INTO meta_execucoes_pipeline (
                    run_id, etapa, uf, competencias_json, competencia_referencia,
                    iniciado_em_utc, status, progresso_pct, etapa_atual, arquivos_processados
                ) VALUES (?, ?, ?, ?, ?, ?, 'em_execucao', 0, ?, 0)
                """,
                [
                    run_id,
                    etapa,
                    uf.upper(),
                    json.dumps(competencias or []),
                    competencia_referencia,
                    utc_now(),
                    etapa,
                ],
            )
        return run_id

    def update_run_competences(self, run_id: str, competencias: list[str]) -> None:
        """Persiste as competências efetivamente descobertas/selecionadas na execução."""
        with self._connect() as con:
            con.execute(
                """
                UPDATE meta_execucoes_pipeline
                SET competencias_json = ?
                WHERE run_id = ?
                """,
                [json.dumps(competencias), run_id],
            )

    def update_run_progress(
        self,
        run_id: str,
        *,
        progresso_pct: int,
        etapa_atual: str,
        arquivos_processados: int | None = None,
    ) -> None:
        """Atualiza o progresso de uma execução em andamento."""
        pct = max(0, min(100, progresso_pct))
        with self._connect() as con:
            if arquivos_processados is not None:
                con.execute(
                    """
                    UPDATE meta_execucoes_pipeline
                    SET progresso_pct = ?, etapa_atual = ?, arquivos_processados = ?
                    WHERE run_id = ?
                    """,
                    [pct, etapa_atual, arquivos_processados, run_id],
                )
            else:
                con.execute(
                    """
                    UPDATE meta_execucoes_pipeline
                    SET progresso_pct = ?, etapa_atual = ?
                    WHERE run_id = ?
                    """,
                    [pct, etapa_atual, run_id],
                )

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        arquivos_processados: int = 0,
        resumo: dict[str, Any] | None = None,
        erro: str | None = None,
    ) -> None:
        """Finaliza uma execução com status ('concluido' ou 'erro'), resumo e eventual erro."""
        pct = 100 if status == "concluido" else None
        with self._connect() as con:
            if pct is not None:
                con.execute(
                    """
                    UPDATE meta_execucoes_pipeline
                    SET finalizado_em_utc = ?, status = ?, progresso_pct = ?,
                        arquivos_processados = ?, resumo_json = ?, erro = ?
                    WHERE run_id = ?
                    """,
                    [
                        utc_now(),
                        status,
                        pct,
                        arquivos_processados,
                        json.dumps(resumo or {}, ensure_ascii=False),
                        erro,
                        run_id,
                    ],
                )
            else:
                con.execute(
                    """
                    UPDATE meta_execucoes_pipeline
                    SET finalizado_em_utc = ?, status = ?,
                        arquivos_processados = ?, resumo_json = ?, erro = ?
                    WHERE run_id = ?
                    """,
                    [
                        utc_now(),
                        status,
                        arquivos_processados,
                        json.dumps(resumo or {}, ensure_ascii=False),
                        erro,
                        run_id,
                    ],
                )

    def get_status_summary(self) -> dict[str, Any]:
        """Retorna visão consolidada do catálogo para CLI e endpoint `/api/v1/status`."""
        if not self.db_path.exists():
            return {
                "catalog_initialized": False,
                "ultima_execucao": None,
                "arquivos_ativos": [],
                "fontes_auxiliares": [],
            }
        with self._connect() as con:
            last_run_row = con.execute(
                """
                SELECT run_id, etapa, uf, competencias_json, competencia_referencia,
                       iniciado_em_utc, finalizado_em_utc, status, progresso_pct,
                       etapa_atual, arquivos_processados, resumo_json, erro
                FROM meta_execucoes_pipeline
                ORDER BY iniciado_em_utc DESC
                LIMIT 1
                """
            ).fetchone()
            last_run = None
            if last_run_row:
                last_run = {
                    "run_id": last_run_row[0],
                    "etapa": last_run_row[1],
                    "uf": last_run_row[2],
                    "competencias": json.loads(last_run_row[3] or "[]"),
                    "competencia_referencia": last_run_row[4],
                    "iniciado_em_utc": last_run_row[5].isoformat() if last_run_row[5] else None,
                    "finalizado_em_utc": last_run_row[6].isoformat() if last_run_row[6] else None,
                    "status": last_run_row[7],
                    "progresso_pct": last_run_row[8],
                    "etapa_atual": last_run_row[9],
                    "arquivos_processados": last_run_row[10],
                    "resumo": json.loads(last_run_row[11] or "{}"),
                    "erro": last_run_row[12],
                }

            files_rows = con.execute(
                """
                SELECT tipo_arquivo, uf, competencia, nome_arquivo, tamanho_bytes,
                       sha256, coletado_em_utc, status, mensagem_erro
                FROM meta_ingestao_arquivos
                WHERE eh_versao_atual = TRUE
                ORDER BY competencia DESC, tipo_arquivo ASC
                """
            ).fetchall()
            arquivos = [
                {
                    "tipo_arquivo": r[0],
                    "uf": r[1],
                    "competencia": r[2],
                    "nome_arquivo": r[3],
                    "tamanho_bytes": r[4],
                    "sha256": r[5],
                    "coletado_em_utc": r[6].isoformat() if r[6] else None,
                    "status": r[7],
                    "mensagem_erro": r[8],
                }
                for r in files_rows
            ]

            con.execute(SCHEMA_DDL)
            for stmt in MIGRATIONS_DDL:
                con.execute(stmt)

            bronze_rows = con.execute(
                """
                SELECT tipo_arquivo, uf, competencia, arquivo_dbc_sha256, conversor_versao,
                       caminho_parquet, tamanho_parquet_bytes, parquet_sha256,
                       linhas_convertidas, colunas_convertidas, duracao_segundos,
                       convertido_em_utc, status, mensagem_erro
                FROM meta_conversao_bronze
                WHERE eh_versao_atual = TRUE
                ORDER BY competencia DESC, tipo_arquivo ASC
                """
            ).fetchall()
            conversoes_bronze = [
                {
                    "tipo_arquivo": r[0],
                    "uf": r[1],
                    "competencia": r[2],
                    "arquivo_dbc_sha256": r[3],
                    "conversor_versao": r[4],
                    "caminho_parquet": r[5],
                    "tamanho_parquet_bytes": r[6],
                    "parquet_sha256": r[7],
                    "linhas_convertidas": r[8],
                    "colunas_convertidas": r[9],
                    "duracao_segundos": r[10],
                    "convertido_em_utc": r[11].isoformat() if r[11] else None,
                    "status": r[12],
                    "mensagem_erro": r[13],
                }
                for r in bronze_rows
            ]

            silver_rows = con.execute(
                """
                SELECT entidade, uf, competencia, input_fingerprint_sha256, silver_regra_versao,
                       caminho_parquet, tamanho_parquet_bytes, parquet_sha256,
                       linhas_saida, colunas_saida, duplicatas_chave, duracao_segundos,
                       processado_em_utc, status, mensagem_erro
                FROM meta_transformacao_silver
                WHERE eh_versao_atual = TRUE
                ORDER BY competencia DESC, entidade ASC
                """
            ).fetchall()
            transformacoes_silver = [
                {
                    "entidade": r[0],
                    "uf": r[1],
                    "competencia": r[2],
                    "input_fingerprint_sha256": r[3],
                    "silver_regra_versao": r[4],
                    "caminho_parquet": r[5],
                    "tamanho_parquet_bytes": r[6],
                    "parquet_sha256": r[7],
                    "linhas_saida": r[8],
                    "colunas_saida": r[9],
                    "duplicatas_chave": r[10],
                    "duracao_segundos": r[11],
                    "processado_em_utc": r[12].isoformat() if r[12] else None,
                    "status": r[13],
                    "mensagem_erro": r[14],
                }
                for r in silver_rows
            ]

            gold_rows = con.execute(
                """
                SELECT entidade, uf, competencia_referencia, input_fingerprint_sha256,
                       gold_regra_versao, caminho_parquet, caminho_csv, tamanho_parquet_bytes,
                       parquet_sha256, linhas_saida, colunas_saida, duracao_segundos,
                       processado_em_utc, status, mensagem_erro
                FROM meta_transformacao_gold
                WHERE eh_versao_atual = TRUE
                ORDER BY competencia_referencia DESC, entidade ASC
                """
            ).fetchall()
            transformacoes_gold = [
                {
                    "entidade": r[0],
                    "uf": r[1],
                    "competencia_referencia": r[2],
                    "input_fingerprint_sha256": r[3],
                    "gold_regra_versao": r[4],
                    "caminho_parquet": r[5],
                    "caminho_csv": r[6],
                    "tamanho_parquet_bytes": r[7],
                    "parquet_sha256": r[8],
                    "linhas_saida": r[9],
                    "colunas_saida": r[10],
                    "duracao_segundos": r[11],
                    "processado_em_utc": r[12].isoformat() if r[12] else None,
                    "status": r[13],
                    "mensagem_erro": r[14],
                }
                for r in gold_rows
            ]

            aux_rows = con.execute(
                """
                SELECT fonte, obrigatoria, status, url_origem, caminho_local,
                       sha256, registros_carregados, atualizado_em_utc, aviso
                FROM meta_fontes_auxiliares
                ORDER BY fonte ASC
                """
            ).fetchall()
            auxiliares = [
                {
                    "fonte": r[0],
                    "obrigatoria": r[1],
                    "status": r[2],
                    "url_origem": r[3],
                    "caminho_local": r[4],
                    "sha256": r[5],
                    "registros_carregados": r[6],
                    "atualizado_em_utc": r[7].isoformat() if r[7] else None,
                    "aviso": r[8],
                }
                for r in aux_rows
            ]

            total_hist = con.execute("SELECT COUNT(*) FROM meta_ingestao_arquivos").fetchone()[0]
            total_bronze_hist = con.execute(
                "SELECT COUNT(*) FROM meta_conversao_bronze"
            ).fetchone()[0]
            total_silver_hist = con.execute(
                "SELECT COUNT(*) FROM meta_transformacao_silver"
            ).fetchone()[0]
            total_gold_hist = con.execute(
                "SELECT COUNT(*) FROM meta_transformacao_gold"
            ).fetchone()[0]

        erros_por_arquivo: list[dict[str, Any]] = []
        for item in arquivos:
            if item["status"] != "ok":
                erros_por_arquivo.append(
                    {
                        "camada": "raw",
                        "tipo_arquivo": item["tipo_arquivo"],
                        "competencia": item["competencia"],
                        "arquivo": item["nome_arquivo"],
                        "status": item["status"],
                        "erro": item["mensagem_erro"],
                    }
                )
        for item in conversoes_bronze:
            if item["status"] != "ok":
                erros_por_arquivo.append(
                    {
                        "camada": "bronze",
                        "tipo_arquivo": item["tipo_arquivo"],
                        "competencia": item["competencia"],
                        "arquivo": item["caminho_parquet"],
                        "status": item["status"],
                        "erro": item["mensagem_erro"],
                    }
                )
        for item in transformacoes_silver:
            if item["status"] != "ok":
                erros_por_arquivo.append(
                    {
                        "camada": "silver",
                        "tipo_arquivo": item["entidade"],
                        "competencia": item["competencia"],
                        "arquivo": item["caminho_parquet"],
                        "status": item["status"],
                        "erro": item["mensagem_erro"],
                    }
                )
        for item in transformacoes_gold:
            if item["status"] != "ok":
                erros_por_arquivo.append(
                    {
                        "camada": "gold",
                        "tipo_arquivo": item["entidade"],
                        "competencia": item["competencia_referencia"],
                        "arquivo": item["caminho_parquet"],
                        "status": item["status"],
                        "erro": item["mensagem_erro"],
                    }
                )

        return {
            "catalog_initialized": True,
            "ultima_execucao": last_run,
            "total_arquivos_historico": int(total_hist),
            "total_arquivos_ativos": len(arquivos),
            "total_bronze_historico": int(total_bronze_hist),
            "total_bronze_ativos": len(conversoes_bronze),
            "total_silver_historico": int(total_silver_hist),
            "total_silver_ativos": len(transformacoes_silver),
            "total_gold_historico": int(total_gold_hist),
            "total_gold_ativos": len(transformacoes_gold),
            "arquivos_ativos": arquivos,
            "conversoes_bronze_ativas": conversoes_bronze,
            "transformacoes_silver_ativas": transformacoes_silver,
            "transformacoes_gold_ativas": transformacoes_gold,
            "fontes_auxiliares": auxiliares,
            "erros_por_arquivo": erros_por_arquivo,
        }
