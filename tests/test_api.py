"""Testes automatizados da API interna FastAPI somente leitura (Etapa 6)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import pytest
from fastapi.testclient import TestClient

from datx_aih_fila.api.app import create_app
from datx_aih_fila.config import Settings
from datx_aih_fila.pipeline.gold import PUBLIC_FORBIDDEN_IDENTIFIER_COLUMNS, run_gold_pipeline
from datx_aih_fila.pipeline.report import generate_methodological_report
from datx_aih_fila.pipeline.silver import PROHIBITED_PII_COLUMNS
from tests.test_gold import _build_synthetic_dataset, _write_silver_fixture


def _collect_all_keys(obj: Any) -> set[str]:
    keys: set[str] = set()
    if isinstance(obj, dict):
        for k, v in obj.items():
            keys.add(str(k).lower())
            keys.update(_collect_all_keys(v))
    elif isinstance(obj, list):
        for item in obj:
            keys.update(_collect_all_keys(item))
    return keys


@pytest.fixture()
def api_env(tmp_path: Path) -> tuple[Settings, TestClient]:
    settings = Settings(project_root=tmp_path, uf="SP", competencia_referencia="2026-12")
    rj_by_comp, rd_by_comp = _build_synthetic_dataset()
    _write_silver_fixture(settings, rj_by_comp, rd_by_comp)
    run_gold_pipeline(settings)
    generate_methodological_report(settings)
    client = TestClient(create_app(settings))
    return settings, client


def test_api_health_openapi_status_and_readonly(api_env: tuple[Settings, TestClient]) -> None:
    _settings, client = api_env

    res_health = client.get("/health")
    assert res_health.status_code == 200
    assert res_health.json()["status"] == "ok"
    assert res_health.json()["competencia_referencia"] == "2026-12"

    res_openapi = client.get("/openapi.json")
    assert res_openapi.status_code == 200
    paths = res_openapi.json()["paths"]
    for expected_path in (
        "/health",
        "/api/v1/status",
        "/api/v1/resumo",
        "/api/v1/resumo/competencias",
        "/api/v1/hospitais",
        "/api/v1/hospitais/{cnes}",
        "/api/v1/municipios",
        "/api/v1/procedimentos",
        "/api/v1/erros",
        "/api/v1/faixas-prazo",
        "/api/v1/fila",
        "/api/v1/filtros",
        "/api/v1/qualidade",
        "/api/v1/relatorio",
    ):
        assert expected_path in paths

    # API é estritamente somente leitura nesta etapa
    assert client.post("/api/v1/fila").status_code == 405

    res_status = client.get("/api/v1/status")
    assert res_status.status_code == 200
    status_body = res_status.json()
    assert status_body["total_gold_ativos"] == 10
    assert status_body["competencia_referencia_configurada"] == "2026-12"
    assert status_body["relatorio_metodologico"]["disponivel"] is True


def test_api_reconciliation_with_gold_marts_and_privacy(
    api_env: tuple[Settings, TestClient],
) -> None:
    settings, client = api_env
    con = duckdb.connect()

    # 1) Resumo geral e por competência fecham exatamente com mart_qualidade_cruzamento
    resumo = client.get("/api/v1/resumo").json()
    rec = resumo["reconciliacao_silver_gold"]
    vals = resumo["valores_separados_eventos_rj"]
    assert rec["silver_rj_linhas"] == 11
    assert rec["gold_fato_linhas"] == 11
    assert vals["val_tot_rejeitado"] == pytest.approx(27950.75)
    assert vals["val_tot_match_exato"] == pytest.approx(3500.00)
    assert vals["val_tot_sem_match_exato"] == pytest.approx(24450.75)

    # Confere contra Parquet público de competências
    comp_resp = client.get("/api/v1/resumo/competencias").json()
    comp_rows = con.execute(
        f"SELECT COUNT(*), SUM(qtd_rj_total), SUM(val_tot_rejeitado) "
        f"FROM read_parquet('{settings.public_outputs_dir / 'mart_resumo_competencia.parquet'}', "
        "hive_partitioning=false)"
    ).fetchone()
    assert comp_resp["total_items"] == int(comp_rows[0])
    assert sum(i["qtd_rj_total"] for i in comp_resp["items"]) == int(comp_rows[1])
    assert sum(i["val_tot_rejeitado"] for i in comp_resp["items"]) == pytest.approx(
        float(comp_rows[2])
    )

    # Filtro de competência específica (formato YYYY-MM e YYYYMM)
    comp_filtered = client.get("/api/v1/resumo/competencias", params={"competencia": "2026-06"})
    assert comp_filtered.status_code == 200
    assert comp_filtered.json()["total_items"] == 1
    assert comp_filtered.json()["items"][0]["competencia_rj_iso"] == "2026-06"

    # 2) Hospitais, municípios, procedimentos, erros e faixas fecham soma de RJ total == 11
    for endpoint in (
        "/api/v1/hospitais",
        "/api/v1/municipios",
        "/api/v1/procedimentos",
        "/api/v1/erros",
        "/api/v1/faixas-prazo",
    ):
        resp = client.get(endpoint)
        assert resp.status_code == 200
        body = resp.json()
        assert sum(i["qtd_rj_total"] for i in body["items"]) == 11
        assert sum(i["val_tot_rejeitado"] for i in body["items"]) == pytest.approx(27950.75)

    # 3) Detalhe agregado de hospital
    hosp_det = client.get("/api/v1/hospitais/2079313")
    assert hosp_det.status_code == 200
    hbody = hosp_det.json()
    assert hbody["hospital"]["cnes"] == "2079313"
    assert hbody["hospital"]["qtd_rj_total"] == 4
    assert hbody["fila_resumo"]["qtd_contas_fila"] == 3
    assert len(hbody["por_competencia"]) >= 1
    assert len(hbody["top_procedimentos"]) >= 1
    assert len(hbody["top_erros"]) >= 1

    # 4) Qualidade, filtros e relatório
    qual = client.get("/api/v1/qualidade").json()
    assert qual["qualidade_cruzamento"]["gold_fato_linhas"] == 11
    assert len(qual["amostra_anonimizada_match_revisado"]) == 1

    filtros = client.get("/api/v1/filtros").json()
    assert "2026-10" in filtros["competencias"]
    assert "critico_0_comp" in filtros["subfaixas_fila"]

    rel = client.get("/api/v1/relatorio").json()
    assert "Relatório Metodológico" in rel["conteudo_markdown"]
    assert len(rel["sha256"]) == 64

    # 5) Auditoria de privacidade: zero PII em TODOS os endpoints e zero n_aih nos agregados!
    pii_lower = {c.lower() for c in PROHIBITED_PII_COLUMNS}
    pub_id_lower = {c.lower() for c in PUBLIC_FORBIDDEN_IDENTIFIER_COLUMNS}
    for aggregated_endpoint in (
        "/api/v1/resumo",
        "/api/v1/resumo/competencias",
        "/api/v1/hospitais",
        "/api/v1/hospitais/2079313",
        "/api/v1/municipios",
        "/api/v1/procedimentos",
        "/api/v1/erros",
        "/api/v1/faixas-prazo",
        "/api/v1/qualidade",
        "/api/v1/filtros",
    ):
        payload = client.get(aggregated_endpoint).json()
        keys = _collect_all_keys(payload)
        assert keys.isdisjoint(pii_lower), f"PII encontrada em {aggregated_endpoint}"
        assert keys.isdisjoint(pub_id_lower), (
            f"Identificador individual encontrado em endpoint agregado {aggregated_endpoint}: "
            f"{keys & pub_id_lower}"
        )

    # Fila operacional pode ter n_aih/conta_key, mas ZERO PII de paciente
    fila_payload = client.get("/api/v1/fila").json()
    assert _collect_all_keys(fila_payload).isdisjoint(pii_lower)
    con.close()


def test_api_queue_filters_pagination_and_deterministic_sorting(
    api_env: tuple[Settings, TestClient],
) -> None:
    _settings, client = api_env

    # Paginação exaustiva sem sobreposição (7 itens -> páginas de 3 = 3 + 3 + 1)
    p1 = client.get("/api/v1/fila", params={"page": 1, "page_size": 3}).json()
    p2 = client.get("/api/v1/fila", params={"page": 2, "page_size": 3}).json()
    p3 = client.get("/api/v1/fila", params={"page": 3, "page_size": 3}).json()

    assert p1["pagination"]["total_items"] == 7
    assert p1["pagination"]["total_pages"] == 3
    assert p1["pagination"]["has_next"] is True
    assert p1["pagination"]["has_prev"] is False
    assert p3["pagination"]["has_next"] is False
    assert p3["pagination"]["has_prev"] is True

    all_ranks = [i["rank_prioridade"] for i in p1["items"] + p2["items"] + p3["items"]]
    assert all_ranks == [1, 2, 3, 4, 5, 6, 7]

    # Ordenação determinística por val_tot DESC (repetir 2x deve dar exatamente a mesma ordem)
    s1 = client.get("/api/v1/fila", params={"sort_by": "val_tot", "sort_dir": "desc"}).json()
    s2 = client.get("/api/v1/fila", params={"sort_by": "val_tot", "sort_dir": "desc"}).json()
    assert [i["conta_key"] for i in s1["items"]] == [i["conta_key"] for i in s2["items"]]
    vals = [i["val_tot"] for i in s1["items"]]
    assert vals == sorted(vals, reverse=True)

    # Filtros combinados: CNES, faixa_prazo, valor_min/max, erro, competencia, dentro_prazo, q
    f_cnes = client.get("/api/v1/fila", params={"cnes": "2079313"}).json()
    assert f_cnes["pagination"]["total_items"] == 3
    assert all(i["cnes"] == "2079313" for i in f_cnes["items"])

    f_faixa = client.get("/api/v1/fila", params={"faixa_prazo": "vencido_recente_1_comp"}).json()
    assert f_faixa["pagination"]["total_items"] == 4
    assert all(i["dentro_prazo_estimado"] is False for i in f_faixa["items"])

    f_val = client.get("/api/v1/fila", params={"valor_min": 1000, "valor_max": 5000}).json()
    assert all(1000 <= i["val_tot"] <= 5000 for i in f_val["items"])
    assert f_val["totais_filtrados"]["qtd_contas"] == f_val["pagination"]["total_items"]

    f_err = client.get("/api/v1/fila", params={"erro": "040009"}).json()
    assert f_err["pagination"]["total_items"] == 1
    assert f_err["items"][0]["status_match"] == "revisado_sem_exato"

    f_comp = client.get("/api/v1/fila", params={"competencia": "2026-10"}).json()
    assert f_comp["pagination"]["total_items"] == 1
    assert f_comp["items"][0]["competencia_rj_iso"] == "2026-10"

    f_no_040006 = client.get(
        "/api/v1/fila", params={"apenas_sem_alerta_rd_anterior": "true"}
    ).json()
    assert f_no_040006["pagination"]["total_items"] == 6
    assert all(i["flag_aprovada_em_rd_anterior"] is False for i in f_no_040006["items"])

    f_q = client.get("/api/v1/fila", params={"q": "BETA"}).json()
    assert f_q["pagination"]["total_items"] == 3


def test_api_error_responses_404_422_503(
    api_env: tuple[Settings, TestClient], tmp_path: Path
) -> None:
    _settings, client = api_env

    # 404 para hospital inexistente
    r404 = client.get("/api/v1/hospitais/9999999")
    assert r404.status_code == 404
    assert r404.json()["error"]["code"] == "hospital_nao_encontrado"

    # 422 para valor_min > valor_max
    r422_val = client.get("/api/v1/fila", params={"valor_min": 5000, "valor_max": 1000})
    assert r422_val.status_code == 422
    assert r422_val.json()["error"]["code"] == "faixa_valor_invalida"

    # 422 para competência inválida
    r422_comp = client.get("/api/v1/fila", params={"competencia": "2026-99"})
    assert r422_comp.status_code == 422
    assert r422_comp.json()["error"]["code"] == "competencia_invalida"

    # 422 para sort_by fora da whitelist (FastAPI Literal)
    r422_sort = client.get("/api/v1/fila", params={"sort_by": "DROP TABLE"})
    assert r422_sort.status_code == 422

    # 503 quando camada Gold ainda não foi gerada em um workspace vazio
    empty_dir = tmp_path / "empty_workspace"
    empty_dir.mkdir()
    empty_settings = Settings(project_root=empty_dir, uf="SP", competencia_referencia="2026-12")
    empty_client = TestClient(create_app(empty_settings))
    r503 = empty_client.get("/api/v1/fila")
    assert r503.status_code == 503
    assert r503.json()["error"]["code"] == "dados_indisponiveis"

    # 404 para relatório ainda não gerado
    r404_rep = empty_client.get("/api/v1/relatorio")
    assert r404_rep.status_code == 404
    assert r404_rep.json()["error"]["code"] == "relatorio_nao_encontrado"
