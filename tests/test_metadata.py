"""Testes do catálogo de metadados DuckDB (idempotência, versionamento e progresso)."""

from pathlib import Path

import duckdb

from datx_aih_fila.metadata import MetadataStore, compute_sha256


def test_ingestion_idempotency_and_reprocessing_versioning(tmp_path: Path) -> None:
    db_path = tmp_path / "catalog.duckdb"
    store = MetadataStore(db_path)
    store.initialize()
    # Segunda inicialização deve ser idempotente
    store.initialize()

    sample_file = tmp_path / "RJSP2610.dbc"
    sample_file.write_bytes(b"versao-1-datasus")
    sha_v1 = compute_sha256(sample_file)

    id1, changed1 = store.record_ingestion(
        tipo_arquivo="RJ",
        uf="SP",
        competencia="202610",
        nome_arquivo="RJSP2610.dbc",
        url_origem="ftp://ftp.datasus.gov.br/dissemin/publicos/SIHSUS/200801_/Dados/RJSP2610.dbc",
        caminho_local=sample_file,
        tamanho_bytes=sample_file.stat().st_size,
        sha256=sha_v1,
    )
    assert changed1 is True

    # Rodar novamente com o mesmo SHA-256 não pode duplicar registro
    id2, changed2 = store.record_ingestion(
        tipo_arquivo="RJ",
        uf="SP",
        competencia="202610",
        nome_arquivo="RJSP2610.dbc",
        url_origem="ftp://ftp.datasus.gov.br/dissemin/publicos/SIHSUS/200801_/Dados/RJSP2610.dbc",
        caminho_local=sample_file,
        tamanho_bytes=sample_file.stat().st_size,
        sha256=sha_v1,
    )
    assert changed2 is False
    assert id2 == id1

    # Se o DATASUS republicar o arquivo com hash diferente, cria nova versão ativa e desativa a v1
    sample_file.write_bytes(b"versao-2-reprocessada-datasus")
    sha_v2 = compute_sha256(sample_file)
    id3, changed3 = store.record_ingestion(
        tipo_arquivo="RJ",
        uf="SP",
        competencia="202610",
        nome_arquivo="RJSP2610.dbc",
        url_origem="ftp://ftp.datasus.gov.br/dissemin/publicos/SIHSUS/200801_/Dados/RJSP2610.dbc",
        caminho_local=sample_file,
        tamanho_bytes=sample_file.stat().st_size,
        sha256=sha_v2,
    )
    assert changed3 is True
    assert id3 != id1

    active = store.get_active_ingestion("RJ", "SP", "202610")
    assert active is not None
    assert active["arquivo_id"] == id3
    assert active["sha256"] == sha_v2

    with duckdb.connect(str(db_path)) as con:
        total, ativos = con.execute(
            "SELECT COUNT(*), SUM(CASE WHEN eh_versao_atual THEN 1 ELSE 0 END) "
            "FROM meta_ingestao_arquivos"
        ).fetchone()
    assert total == 2
    assert ativos == 1


def test_auxiliary_fallback_and_run_lifecycle_in_status(tmp_path: Path) -> None:
    store = MetadataStore(tmp_path / "catalog.duckdb")
    store.initialize()

    store.upsert_auxiliary_source(
        fonte="CNES_ST",
        obrigatoria=False,
        status="fallback_indisponivel",
        url_origem="ftp://ftp.datasus.gov.br/dissemin/publicos/CNES/200508_/Dados/ST/",
        registros_carregados=0,
        aviso="Timeout no FTP CNES; nomes de hospitais exibidos apenas por código CNES.",
    )

    run_id = store.start_run(
        etapa="run-all",
        uf="SP",
        competencia_referencia="2026-12",
        competencias=["202605", "202606", "202607", "202608", "202609", "202610"],
    )
    store.update_run_progress(
        run_id, progresso_pct=50, etapa_atual="stage", arquivos_processados=12
    )
    store.finish_run(
        run_id,
        status="concluido",
        arquivos_processados=18,
        resumo={"rejeitadas_unicas": 100},
    )

    summary = store.get_status_summary()
    assert summary["catalog_initialized"] is True
    assert summary["ultima_execucao"]["run_id"] == run_id
    assert summary["ultima_execucao"]["status"] == "concluido"
    assert summary["ultima_execucao"]["progresso_pct"] == 100
    assert summary["ultima_execucao"]["competencia_referencia"] == "2026-12"
    assert summary["ultima_execucao"]["arquivos_processados"] == 18
    assert len(summary["fontes_auxiliares"]) == 1
    assert summary["fontes_auxiliares"][0]["status"] == "fallback_indisponivel"
