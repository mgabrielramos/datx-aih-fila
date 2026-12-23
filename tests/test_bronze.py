"""Testes da Etapa 3: conversão Bronze versionada, idempotência, drift, isolamento e validações."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256
from datx_aih_fila.pipeline.bronze import (
    EXPECTED_COLUMNS,
    check_schema_drift,
    run_convert_bronze,
)


def _seed_ingestion(
    settings: Settings,
    store: MetadataStore,
    *,
    tipo: str,
    comp: str,
    payload: bytes,
) -> Path:
    filename = f"{tipo}{settings.uf}{comp[2:4]}{comp[4:6]}.dbc"
    dbc_path = settings.raw_dir / "dbc" / tipo / settings.uf / comp / filename
    dbc_path.parent.mkdir(parents=True, exist_ok=True)
    dbc_path.write_bytes(payload)
    sha = compute_sha256(dbc_path)
    store.record_ingestion(
        tipo_arquivo=tipo,
        uf=settings.uf,
        competencia=comp,
        nome_arquivo=filename,
        url_origem=f"ftp://ftp.datasus.gov.br/dissemin/publicos/SIHSUS/200801_/Dados/{filename}",
        caminho_local=dbc_path,
        tamanho_bytes=len(payload),
        sha256=sha,
    )
    return dbc_path


def _make_rj_table(*, extra_col: bool = False, duplicate_key: bool = False) -> pa.Table:
    data: dict[str, list[object]] = {}
    n_rows = 3 if duplicate_key else 2
    for col in EXPECTED_COLUMNS["RJ"]:
        if col in ("VAL_SH", "VAL_SP"):
            data[col] = [0.0] * n_rows
        elif col == "VAL_TOT":
            data[col] = [1000.0, 2500.5, 1000.0][:n_rows]
        elif col == "N_AIH":
            data[col] = ["3526100000001", "3526100000002", "3526100000001"][:n_rows]
        elif col == "CNES":
            data[col] = ["2755130", "2082454", "2755130"][:n_rows]
        elif col == "IDENT":
            data[col] = ["1", "1", "1"][:n_rows]
        elif col == "DT_INTER":
            data[col] = ["20261001", "20261005", "20261001"][:n_rows]
        elif col == "DT_SAIDA":
            data[col] = ["20261010", "20261012", "20261010"][:n_rows]
        elif col == "NASC":
            data[col] = ["19800101", "19900202", "19800101"][:n_rows]
        elif col == "CEP":
            data[col] = ["01001000", "01002000", "01001000"][:n_rows]
        elif col in ("SEQUENCIA", "IDADE", "MORTE", "DIAS_PERM", "QT_DIARIAS"):
            data[col] = list(range(1, n_rows + 1))
        elif col.startswith(("VAL_", "US_")):
            data[col] = [0.0] * n_rows
        elif col.startswith(("UTI_", "DIAR_", "RUBRICA", "TOT_", "NUM_FILHOS")):
            data[col] = [0] * n_rows
        else:
            data[col] = ["0"] * n_rows
    if extra_col:
        data["COLUNA_NOVA_TESTE"] = ["x"] * n_rows
    return pa.table(data)


def _make_rd_table() -> pa.Table:
    data: dict[str, list[object]] = {}
    for col in EXPECTED_COLUMNS["RD"]:
        if col == "N_AIH":
            data[col] = ["3526100000010", "3526100000011"]
        elif col == "CNES":
            data[col] = ["2755130", "2082454"]
        elif col == "IDENT":
            data[col] = ["1", "5"]
        elif col == "DT_INTER":
            data[col] = ["20261001", "20260901"]
        elif col == "DT_SAIDA":
            data[col] = ["20261005", "20261031"]
        elif col in ("VAL_TOT", "VAL_SH", "VAL_SP"):
            data[col] = [1500.0, 2200.0]
        elif col.startswith(("VAL_", "US_")):
            data[col] = [0.0, 0.0]
        elif col in ("SEQUENCIA", "IDADE", "MORTE", "DIAS_PERM", "QT_DIARIAS"):
            data[col] = [1, 2]
        elif col.startswith(("UTI_", "DIAR_", "RUBRICA", "TOT_", "NUM_FILHOS")):
            data[col] = [0, 0]
        else:
            data[col] = ["0", "0"]
    return pa.table(data)


def _make_er_table() -> pa.Table:
    return pa.table(
        {
            "SEQUENCIA": [1, 2, 3],
            "REMESSA": ["R1", "R1", "R1"],
            "CNES": ["2755130", "2755130", "2082454"],
            "AIH": ["3526100000001", "3526100000001", "3526100000002"],
            "ANO": ["2026", "2026", "2026"],
            "MES": ["10", "10", "10"],
            "DT_INTER": ["20261001", "20261001", "20261005"],
            "DT_SAIDA": ["20261010", "20261010", "20261012"],
            "MUN_MOV": ["355030", "355030", "355030"],
            "UF_ZI": ["350000", "350000", "350000"],
            "MUN_RES": ["355030", "355030", "355030"],
            "UF_RES": ["35", "35", "35"],
            "CO_ERRO": ["060055", "060072", "060055"],
        }
    )


def test_bronze_idempotency_non_destructive_versioning_and_pii_preservation(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="SP")
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    _seed_ingestion(settings, store, tipo="RJ", comp="202610", payload=b"rj-v1")
    _seed_ingestion(settings, store, tipo="RD", comp="202610", payload=b"rd-v1")
    _seed_ingestion(settings, store, tipo="ER", comp="202610", payload=b"er-v1")

    read_calls: list[str] = []

    def fake_reader(path: Path) -> pa.Table:
        read_calls.append(path.name)
        if path.name.startswith("RJ"):
            return _make_rj_table(extra_col=True)
        if path.name.startswith("RD"):
            return _make_rd_table()
        return _make_er_table()

    # 1ª execução: converte todos os 3 arquivos
    r1 = run_convert_bronze(
        settings,
        converter_version="test-conv-v1",
        dbc_reader=fake_reader,
        incluir_inventario_aux=False,
    )
    assert r1["status_execucao"] == "concluido"
    assert r1["totais"]["convertidos"] == 3
    assert r1["totais"]["inalterados_sha256"] == 0
    assert r1["totais"]["catalogo_bronze_total_registros"] == 3
    assert r1["totais"]["catalogo_bronze_ativos"] == 3
    assert len(read_calls) == 3

    rj_res = [f for f in r1["arquivos_bronze"] if f["tipo_arquivo"] == "RJ"][0]
    assert rj_res["colunas_novas"] == ["COLUNA_NOVA_TESTE"]
    assert rj_res["colunas_ausentes"] == []

    # Bronze preserva PII original (remoção ocorre apenas na Silver)
    rj_pq_v1 = Path(rj_res["caminho_parquet"])
    rj_schema = pq.read_schema(rj_pq_v1)
    assert "NASC" in rj_schema.names
    assert "CEP" in rj_schema.names

    # Validações da competência
    val = r1["validacoes_por_competencia"][0]
    assert val["rj_linhas"] == 2
    assert val["rd_linhas"] == 2
    assert val["er_linhas"] == 3
    assert val["rj_validacao"]["soma_val_tot"] == 3500.5
    assert val["rj_validacao"]["val_sh_zerado_pct"] == 100.0
    assert val["rj_validacao"]["val_sp_zerado_pct"] == 100.0
    assert val["rj_validacao"]["chave_candidata_unica"] is True
    assert val["er_validacao"]["er_naih_presentes_no_rj_pct"] == 100.0

    # 2ª execução idêntica: não reconverte, não duplica Parquet nem registro no catálogo
    r2 = run_convert_bronze(
        settings,
        converter_version="test-conv-v1",
        dbc_reader=fake_reader,
        incluir_inventario_aux=False,
    )
    assert r2["totais"]["convertidos"] == 0
    assert r2["totais"]["inalterados_sha256"] == 3
    assert r2["totais"]["catalogo_bronze_total_registros"] == 3
    assert r2["totais"]["catalogo_bronze_ativos"] == 3
    assert len(read_calls) == 3  # zero novas leituras do DBC

    # 3ª execução após mudança de hash no DBC (reprocessamento): gera novo Parquet, preserva antigo
    _seed_ingestion(settings, store, tipo="RJ", comp="202610", payload=b"rj-v2-reprocessado")
    r3 = run_convert_bronze(
        settings,
        converter_version="test-conv-v1",
        dbc_reader=fake_reader,
        incluir_inventario_aux=False,
    )
    assert r3["totais"]["convertidos"] == 1
    assert r3["totais"]["convertidos_nova_versao"] == 1
    assert r3["totais"]["inalterados_sha256"] == 2
    assert r3["totais"]["catalogo_bronze_total_registros"] == 4
    assert r3["totais"]["catalogo_bronze_ativos"] == 3

    rj_res_v2 = [f for f in r3["arquivos_bronze"] if f["tipo_arquivo"] == "RJ"][0]
    rj_pq_v2 = Path(rj_res_v2["caminho_parquet"])
    assert rj_pq_v2 != rj_pq_v1
    assert rj_pq_v1.exists()  # versão antiga mantida histórica em disco
    assert rj_pq_v2.exists()  # nova versão gravada separadamente

    # 4ª execução com nova versão do conversor: gera novas versões para os 3 arquivos
    r4 = run_convert_bronze(
        settings,
        converter_version="test-conv-v2",
        dbc_reader=fake_reader,
        incluir_inventario_aux=False,
    )
    assert r4["totais"]["convertidos_nova_versao"] == 3
    assert r4["totais"]["catalogo_bronze_total_registros"] == 7
    assert r4["totais"]["catalogo_bronze_ativos"] == 3


def test_bronze_fault_isolation_and_duplicate_key_reporting(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="SP")
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    _seed_ingestion(settings, store, tipo="RJ", comp="202610", payload=b"rj-dup")
    _seed_ingestion(settings, store, tipo="RD", comp="202610", payload=b"rd-corrupt")
    _seed_ingestion(settings, store, tipo="ER", comp="202610", payload=b"er-ok")

    def partial_fail_reader(path: Path) -> pa.Table:
        if path.name.startswith("RD"):
            raise RuntimeError("DBC corrompido simulado")
        if path.name.startswith("RJ"):
            return _make_rj_table(duplicate_key=True)
        return _make_er_table()

    res = run_convert_bronze(
        settings,
        converter_version="test-conv-v1",
        dbc_reader=partial_fail_reader,
        incluir_inventario_aux=False,
    )
    assert res["status_execucao"] == "concluido_com_erros"
    assert res["totais"]["convertidos"] == 2
    assert res["totais"]["com_erro"] == 1
    assert len(res["erros_por_arquivo"]) == 1
    assert res["erros_por_arquivo"][0]["tipo_arquivo"] == "RD"

    # RJ com duplicata na chave candidata é reportado claramente
    val = res["validacoes_por_competencia"][0]
    assert val["rj_validacao"]["chave_candidata_unica"] is False
    assert val["rj_validacao"]["chave_candidata_duplicatas_linhas"] == 1
    assert val["rj_validacao"]["chave_candidata_duplicatas_grupos"] == 1

    # Status mostra progresso, erro por arquivo e mantém os 2 sucessos intactos
    status = store.get_status_summary()
    assert status["ultima_execucao"]["status"] == "concluido_com_erros"
    assert len(status["erros_por_arquivo"]) == 1
    assert status["erros_por_arquivo"][0]["camada"] == "bronze"
    ok_bronze = [b for b in status["conversoes_bronze_ativas"] if b["status"] == "ok"]
    assert len(ok_bronze) == 2


def test_bronze_inventory_auxiliaries_and_schema_drift_helper(tmp_path: Path) -> None:
    ausentes, novas, obrig = check_schema_drift("ER", ["AIH", "CNES", "EXTRA"])
    assert "CO_ERRO" in obrig
    assert "EXTRA" in novas
    assert "CO_ERRO" in ausentes

    settings = Settings(project_root=tmp_path, uf="SP")
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    # Cria ZIPs sintéticos de SIGTAP e CNES
    sigtap_zip = settings.aux_dir / "sigtap" / "TabelaUnificada_202611_v1.zip"
    sigtap_zip.parent.mkdir(parents=True, exist_ok=True)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("tb_procedimento.txt", "0303010037PROC A\n0303010045PROC B\n")
        zf.writestr(
            "tb_procedimento_layout.txt",
            "Coluna,Tamanho,Inicio,Fim,Tipo\nCO_PROCEDIMENTO,10,1,10,VARCHAR2\n",
        )
    sigtap_zip.write_bytes(buf.getvalue())
    store.upsert_auxiliary_source(
        fonte="SIGTAP_UNIFICADA",
        obrigatoria=False,
        status="ok",
        caminho_local=sigtap_zip,
        sha256=compute_sha256(sigtap_zip),
        registros_carregados=2,
    )

    cnes_zip = settings.aux_dir / "cnes" / "cnes_estabelecimentos_csv.zip"
    cnes_zip.parent.mkdir(parents=True, exist_ok=True)
    buf2 = io.BytesIO()
    with zipfile.ZipFile(buf2, "w") as zf:
        zf.writestr(
            "cnes_estabelecimentos.csv",
            'CO_CNES;CO_UF;NO_FANTASIA\n"27";"35";"HOSP SP"\n"2082454";"33";"HOSP RJ"\n',
        )
    cnes_zip.write_bytes(buf2.getvalue())
    store.upsert_auxiliary_source(
        fonte="CNES_ESTABELECIMENTOS",
        obrigatoria=False,
        status="ok",
        caminho_local=cnes_zip,
        sha256=compute_sha256(cnes_zip),
        registros_carregados=1,
    )

    _seed_ingestion(settings, store, tipo="ER", comp="202610", payload=b"er-ok")
    res = run_convert_bronze(
        settings,
        converter_version="test-conv-v1",
        dbc_reader=lambda _: _make_er_table(),
        incluir_inventario_aux=True,
    )
    inv = res["inventario_auxiliares"]
    assert inv["SIGTAP_UNIFICADA"]["status"] == "ok"
    assert inv["SIGTAP_UNIFICADA"]["conteudo_util"][0]["linhas"] == 2
    assert inv["CNES_ESTABELECIMENTOS"]["status"] == "ok"
    assert inv["CNES_ESTABELECIMENTOS"]["linhas_total_br"] == 2
    assert inv["CNES_ESTABELECIMENTOS"]["linhas_uf_35_sp"] == 1
    assert "LPAD" in inv["CNES_ESTABELECIMENTOS"]["nota_qualidade"]
