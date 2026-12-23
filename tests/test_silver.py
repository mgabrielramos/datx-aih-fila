"""Testes da Etapa 4 (Silver): anti-PII, padronização, idempotência, enriquecimento e unicidade."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256
from datx_aih_fila.pipeline.bronze import EXPECTED_COLUMNS, run_convert_bronze
from datx_aih_fila.pipeline.dimensions import clean_tabwin_text, parse_cnv_exact_codes
from datx_aih_fila.pipeline.silver import (
    PROHIBITED_PII_COLUMNS,
    PiiPolicyViolationError,
    assert_no_prohibited_pii,
    run_stage_silver,
)


def _seed_dbc_ingestion(
    settings: Settings, store: MetadataStore, *, tipo: str, comp: str, payload: bytes
) -> None:
    filename = f"{tipo}{settings.uf}{comp[2:4]}{comp[4:6]}.dbc"
    dbc_path = settings.raw_dir / "dbc" / tipo / settings.uf / comp / filename
    dbc_path.parent.mkdir(parents=True, exist_ok=True)
    dbc_path.write_bytes(payload)
    store.record_ingestion(
        tipo_arquivo=tipo,
        uf=settings.uf,
        competencia=comp,
        nome_arquivo=filename,
        url_origem=f"ftp://ftp.datasus.gov.br/dissemin/publicos/SIHSUS/200801_/Dados/{filename}",
        caminho_local=dbc_path,
        tamanho_bytes=len(payload),
        sha256=compute_sha256(dbc_path),
    )


def _make_rj_fixture(*, duplicate_key: bool = False) -> pa.Table:
    n = 3 if duplicate_key else 2
    data: dict[str, list[object]] = {}
    for col in EXPECTED_COLUMNS["RJ"]:
        if col == "N_AIH":
            data[col] = ["3526100000001", "3526100000002", "3526100000001"][:n]
        elif col == "CNES":
            # CNES '0000027' testa match com LPAD no CSV ('27'); '9999999' testa sem match
            data[col] = ["0000027", "9999999", "0000027"][:n]
        elif col == "IDENT":
            data[col] = ["1", "1", "1"][:n]
        elif col == "DT_INTER":
            data[col] = ["20261001", "20261005", "20261001"][:n]
        elif col == "DT_SAIDA":
            data[col] = ["20261010", "20261012", "20261010"][:n]
        elif col == "PROC_REA":
            data[col] = ["0303010037", "0999999999", "0303010037"][:n]
        elif col == "PROC_SOLIC":
            data[col] = ["0303010037", "0999999999", "0303010037"][:n]
        elif col == "MUNIC_MOV":
            data[col] = ["355030", "359998", "355030"][:n]
        elif col == "VAL_TOT":
            data[col] = [1500.75, 0.0, 1500.75][:n]
        elif col in ("VAL_SH", "VAL_SP"):
            data[col] = [0.0] * n
        elif col == "ST_SITUAC":
            data[col] = ["1"] * n
        elif col == "ST_BLOQ":
            data[col] = ["2", "9", "2"][:n]  # '9' desconhecido -> flag_bloqueio_sem_match
        elif col == "ST_MOT_BLO":
            data[col] = ["69", "00", "69"][:n]
        elif col == "ANO_CMPT":
            data[col] = ["2026"] * n
        elif col == "MES_CMPT":
            data[col] = ["10"] * n
        elif col == "NASC":
            data[col] = ["19850510"] * n
        elif col == "CEP":
            data[col] = ["01001000"] * n
        elif col == "GESTOR_CPF":
            data[col] = ["12345678901"] * n
        elif col in ("SEQUENCIA", "IDADE", "MORTE", "DIAS_PERM", "QT_DIARIAS"):
            data[col] = list(range(1, n + 1))
        elif col.startswith(("VAL_", "US_")):
            data[col] = [0.0] * n
        elif col.startswith(("UTI_", "DIAR_", "RUBRICA", "TOT_", "NUM_FILHOS")):
            data[col] = [0] * n
        else:
            data[col] = ["0"] * n
    return pa.table(data)


def _make_rd_fixture() -> pa.Table:
    data: dict[str, list[object]] = {}
    for col in EXPECTED_COLUMNS["RD"]:
        if col == "N_AIH":
            data[col] = ["3526100000010", "3526100000011"]
        elif col == "CNES":
            data[col] = ["0000027", "0000027"]
        elif col == "IDENT":
            data[col] = ["1", "5"]
        elif col == "DT_INTER":
            data[col] = ["20261001", "20260901"]
        elif col == "DT_SAIDA":
            data[col] = ["20261005", "20261031"]
        elif col == "PROC_REA":
            data[col] = ["0303010037", "0303010037"]
        elif col == "MUNIC_MOV":
            data[col] = ["355030", "355030"]
        elif col in ("VAL_TOT", "VAL_SH", "VAL_SP"):
            data[col] = [2100.50, 3200.00]
        elif col == "ANO_CMPT":
            data[col] = ["2026", "2026"]
        elif col == "MES_CMPT":
            data[col] = ["10", "10"]
        elif col == "AUD_JUST":
            data[col] = ["TEXTO LIVRE SENSIVEL", "OUTRO TEXTO"]
        elif col in ("SEQUENCIA", "IDADE", "MORTE", "DIAS_PERM", "QT_DIARIAS"):
            data[col] = [1, 2]
        elif col.startswith(("VAL_", "US_")):
            data[col] = [0.0, 0.0]
        elif col.startswith(("UTI_", "DIAR_", "RUBRICA", "TOT_", "NUM_FILHOS")):
            data[col] = [0, 0]
        else:
            data[col] = ["0", "0"]
    return pa.table(data)


def _make_er_fixture() -> pa.Table:
    # 2 erros para AIH 1 (presente no RJ) + 1 órfão (não existe no RJ!)
    return pa.table(
        {
            "SEQUENCIA": [1, 2, 3],
            "REMESSA": ["R1", "R1", "R2"],
            "CNES": ["0000027", "0000027", "2079313"],
            "AIH": ["3526100000001", "3526100000001", "3526118372832"],
            "ANO": ["2026", "2026", "2026"],
            "MES": ["10", "10", "10"],
            "DT_INTER": ["20261001", "20261001", "20260623"],
            "DT_SAIDA": ["20261010", "20261010", "20260625"],
            "MUN_MOV": ["355030", "355030", "350840"],
            "UF_ZI": ["350000", "350000", "350840"],
            "MUN_RES": ["355030", "355030", "350840"],
            "UF_RES": ["35", "35", "35"],
            "CO_ERRO": ["060055", "060072", "010001"],
        }
    )


def _seed_auxiliaries(settings: Settings, store: MetadataStore) -> None:
    # 1. CNES CSV com CO_CNES = "27" (sem zeros à esquerda -> testa LPAD 7!)
    cnes_zip = settings.aux_dir / "cnes" / "cnes_estabelecimentos_csv.zip"
    cnes_zip.parent.mkdir(parents=True, exist_ok=True)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(
            "cnes_estabelecimentos.csv",
            (
                "CO_CNES;CO_UF;CO_IBGE;NO_RAZAO_SOCIAL;NO_FANTASIA;TP_GESTAO;"
                "DS_ESFERA_ADMINISTRATIVA\n"
                '"27";"35";"355030";"HOSP RAZAO LTDA";"HOSPITAL SANTA HELENA";"M";"MUNICIPAL"\n'
            ).encode("latin-1"),
        )
    cnes_zip.write_bytes(buf.getvalue())
    store.upsert_auxiliary_source(
        fonte="CNES_ESTABELECIMENTOS",
        obrigatoria=False,
        status="ok",
        caminho_local=cnes_zip,
        sha256=compute_sha256(cnes_zip),
        registros_carregados=1,
    )

    # 2. SIGTAP Tabela Unificada (largura fixa 336 chars)
    sigtap_zip = settings.aux_dir / "sigtap" / "TabelaUnificada_202611_v1.zip"
    sigtap_zip.parent.mkdir(parents=True, exist_ok=True)
    proc_line = (
        "0303010037"
        + "TRATAMENTO DE OUTRAS DOENCAS BACTERIANAS".ljust(250)
        + "2"
        + "I"
        + " " * 56
        + "06"
        + " " * 16
    )
    grp_line = "03" + "Procedimentos clinicos".ljust(100) + "202611"
    buf2 = io.BytesIO()
    with zipfile.ZipFile(buf2, "w") as zf:
        zf.writestr("tb_procedimento.txt", (proc_line + "\n").encode("latin-1"))
        zf.writestr("tb_grupo.txt", (grp_line + "\n").encode("latin-1"))
    sigtap_zip.write_bytes(buf2.getvalue())
    store.upsert_auxiliary_source(
        fonte="SIGTAP_UNIFICADA",
        obrigatoria=False,
        status="ok",
        caminho_local=sigtap_zip,
        sha256=compute_sha256(sigtap_zip),
        registros_carregados=2,
    )

    # 3. TAB_SIH.zip com CNVs de município e bloqueio (sem MOTERRO.dbf binário para testar fallback)
    tab_zip = settings.aux_dir / "sih_tab" / "TAB_SIH.zip"
    tab_zip.parent.mkdir(parents=True, exist_ok=True)
    buf3 = io.BytesIO()
    with zipfile.ZipFile(buf3, "w") as zf:
        zf.writestr(
            "CNV/SP_municip.cnv",
            (
                "2 6\n"
                "      1   MUNICIPIO IGNORADO - SP                           350000,359999\n"
                "      2  355030 SAO PAULO                                   355030\n"
            ).encode("latin-1"),
        )
        zf.writestr(
            "CNV/sitbloqueio.cnv",
            "2 1\n      1  AIH autorizada                                     0\n"
            "      2  Bloqueio AIH                                       2\n".encode("latin-1"),
        )
        zf.writestr(
            "CNV/motbloqueio.cnv",
            (
                "2 2\n"
                "      1  NÃO ESPECIFICADO                                   00-99\n"
                "      2  PARA AUDITORIA NO PRONTUÁRIO                       69\n"
            ).encode("latin-1"),
        )
    tab_zip.write_bytes(buf3.getvalue())
    store.upsert_auxiliary_source(
        fonte="SIH_TAB_AUX",
        obrigatoria=False,
        status="ok",
        caminho_local=tab_zip,
        sha256=compute_sha256(tab_zip),
        registros_carregados=3,
    )


def test_pii_guard_fails_explicitly_if_prohibited_column_reappears() -> None:
    assert_no_prohibited_pii(["conta_key", "n_aih", "cnes", "val_tot"])

    for forbidden in ("NASC", "cep", "SEXO", "RACA_COR", "GESTOR_CPF", "AUD_JUST", "MUN_RES"):
        with pytest.raises(PiiPolicyViolationError):
            assert_no_prohibited_pii(["conta_key", "n_aih", forbidden], context="test")


def test_clean_tabwin_text_and_cnv_exact_parser() -> None:
    assert clean_tabwin_text("PARA AUDITORIA NO PRONTU\xb5RIO") == "PARA AUDITORIA NO PRONTUÁRIO"
    assert clean_tabwin_text("INFORMA\x80\xe5ES INCOMPAT\xd6VEIS") == "INFORMAÇÕES INCOMPATÍVEIS"
    cnv = (
        "2 2\n"
        "      1  NAO ESPECIFICADO                                   00-99\n"
        "      2  DUPLICIDADE                                        01\n"
    )
    parsed = parse_cnv_exact_codes(cnv)
    assert parsed == {"01": "DUPLICIDADE"}  # range 00-99 ignorado (não chuta!)


def test_silver_end_to_end_idempotency_enrichment_pii_and_orphan(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="SP")
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    _seed_dbc_ingestion(settings, store, tipo="RJ", comp="202610", payload=b"rj-v1")
    _seed_dbc_ingestion(settings, store, tipo="RD", comp="202610", payload=b"rd-v1")
    _seed_dbc_ingestion(settings, store, tipo="ER", comp="202610", payload=b"er-v1")
    _seed_auxiliaries(settings, store)

    def reader(p: Path) -> pa.Table:
        if p.name.startswith("RJ"):
            return _make_rj_fixture()
        if p.name.startswith("RD"):
            return _make_rd_fixture()
        return _make_er_fixture()

    run_convert_bronze(settings, dbc_reader=reader, incluir_inventario_aux=False)

    # 1ª execução Silver
    s1 = run_stage_silver(settings, regra_versao="silver-test-v1")
    assert s1["status_execucao"] == "concluido"
    assert s1["totais"]["entidades_geradas"] == 3
    assert s1["totais"]["entidades_inalteradas"] == 0
    assert s1["totais"]["com_erro"] == 0

    # Verifica ausência absoluta de PII em todos os Parquets Silver gerados
    for part in s1["particoes_silver"]:
        pq_path = Path(part["caminho_parquet"])
        schema = pq.read_schema(pq_path)
        lower_cols = {name.lower() for name in schema.names}
        assert lower_cols.isdisjoint(PROHIBITED_PII_COLUMNS)

    # Verifica padronização de tipos (DATE, DECIMAL(14,2), códigos texto zero-padded)
    rj_part = [p for p in s1["particoes_silver"] if p["entidade"] == "stg_sih_rj"][0]
    rj_pq_v1 = Path(rj_part["caminho_parquet"])
    rj_schema = pq.read_schema(rj_pq_v1)
    assert pa.types.is_date(rj_schema.field("dt_saida").type)
    assert pa.types.is_decimal(rj_schema.field("val_tot").type)
    assert pa.types.is_string(rj_schema.field("cnes").type)
    assert pa.types.is_string(rj_schema.field("proc_rea").type)

    # Verifica qualidade, LPAD CNES, SIGTAP, Município, Bloqueio, ER LEFT JOIN e órfão
    q = s1["qualidade_por_competencia"][0]
    assert q["rj_linhas"] == 2  # denominador preservado!
    assert q["rd_linhas"] == 2
    assert q["er_linhas"] == 3
    assert q["rj_qualidade"]["cnes_cobertura_linhas_pct"] == 50.0
    assert q["rj_qualidade"]["cnes_sem_match_exemplos"] == [{"cnes": "9999999", "linhas": 1}]
    assert q["rj_qualidade"]["sigtap_cobertura_linhas_pct"] == 50.0
    assert q["rj_qualidade"]["sigtap_sem_match_exemplos"] == [
        {"proc_rea": "0999999999", "linhas": 1}
    ]
    assert q["rj_qualidade"]["municipio_cobertura_linhas_pct"] == 50.0
    assert q["rj_qualidade"]["bloqueio_cobertura_linhas_pct"] == 50.0
    assert q["rj_qualidade"]["val_tot_zero_pct"] == 50.0
    assert q["er_qualidade"]["orfaos_sem_rj_qtd"] == 1
    assert q["er_qualidade"]["orfaos_sem_rj_exemplos"][0]["n_aih"] == "3526118372832"

    # Confirma que linha sem match fica NULL (nunca inventa nome) + flag TRUE
    con = duckdb.connect()
    rows_rj = con.execute(
        "SELECT cnes, cnes_nome_fantasia, flag_cnes_sem_match, st_bloq, st_bloq_desc, "
        "flag_bloqueio_sem_match, er_qtd_erros, er_codigos_erro "
        "FROM read_parquet(?) ORDER BY n_aih",
        [str(rj_pq_v1)],
    ).fetchall()
    con.close()
    assert rows_rj[0] == (
        "0000027",
        "HOSPITAL SANTA HELENA",
        False,
        "2",
        "Bloqueio AIH",
        False,
        2,
        "060055|060072",
    )
    assert rows_rj[1] == ("9999999", None, True, "9", None, True, 0, None)

    # 2ª execução idêntica: zero novos Parquets e zero novos registros no catálogo
    total_before, active_before = store.count_silver_rows()
    s2 = run_stage_silver(settings, regra_versao="silver-test-v1")
    total_after, active_after = store.count_silver_rows()
    assert s2["totais"]["entidades_geradas"] == 0
    assert s2["totais"]["entidades_inalteradas"] == 3
    assert s2["totais"]["dimensoes_inalteradas"] == 5
    assert total_after == total_before
    assert active_after == active_before

    # 3ª execução mudando regra Silver: gera nova versão e mantém antiga preservada em disco
    s3 = run_stage_silver(settings, regra_versao="silver-test-v2")
    assert s3["totais"]["entidades_nova_versao"] == 3
    rj_pq_v2 = Path(
        [p for p in s3["particoes_silver"] if p["entidade"] == "stg_sih_rj"][0]["caminho_parquet"]
    )
    assert rj_pq_v2 != rj_pq_v1
    assert rj_pq_v1.exists()  # versão antiga preservada histórica!
    assert rj_pq_v2.exists()


def test_silver_reports_duplicate_key_error_without_silent_removal(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="SP")
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    _seed_dbc_ingestion(settings, store, tipo="RJ", comp="202610", payload=b"rj-dup")
    _seed_dbc_ingestion(settings, store, tipo="RD", comp="202610", payload=b"rd-ok")

    def reader(p: Path) -> pa.Table:
        return (
            _make_rj_fixture(duplicate_key=True) if p.name.startswith("RJ") else _make_rd_fixture()
        )

    run_convert_bronze(settings, dbc_reader=reader, incluir_inventario_aux=False)

    res = run_stage_silver(settings, regra_versao="silver-test-v1")
    assert res["status_execucao"] == "concluido_com_erros"
    assert res["totais"]["com_erro"] == 1
    assert res["erros_por_entidade"][0]["entidade"] == "stg_sih_rj"
    assert res["erros_por_entidade"][0]["status"] == "erro_duplicidade_chave"
    assert res["erros_por_entidade"][0]["duplicatas_chave"] == 1

    # RD continua gravada com sucesso apesar do erro isolado em RJ
    rd_part = [p for p in res["particoes_silver"] if p["entidade"] == "stg_sih_rd"][0]
    assert rd_part["status"] == "ok"
    assert rd_part["linhas_saida"] == 2
