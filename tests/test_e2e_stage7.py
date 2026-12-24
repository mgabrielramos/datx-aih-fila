"""Testes ponta a ponta da Etapa 7: Web/PWA, exportações CSV/PDF e job de atualização."""

from __future__ import annotations

import csv
import io
import re
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from datx_aih_fila.api.app import create_app
from datx_aih_fila.api.export import build_queue_csv_bytes
from datx_aih_fila.config import Settings
from datx_aih_fila.pipeline.gold import run_gold_pipeline
from datx_aih_fila.pipeline.report import ReportPrivacyError, generate_methodological_report
from datx_aih_fila.pipeline.silver import PROHIBITED_PII_COLUMNS
from tests.test_gold import _build_synthetic_dataset, _write_silver_fixture


def _setup_populated_settings(tmp_path: Path) -> Settings:
    settings = Settings(project_root=tmp_path, uf="SP", competencia_referencia="2026-12")
    rj_by_comp, rd_by_comp = _build_synthetic_dataset()
    _write_silver_fixture(settings, rj_by_comp, rd_by_comp)
    run_gold_pipeline(settings)
    generate_methodological_report(settings)
    return settings


def test_pwa_shell_manifest_service_worker_and_static_assets(tmp_path: Path) -> None:
    settings = _setup_populated_settings(tmp_path)
    client = TestClient(create_app(settings))

    # 1. Raiz "/" serve HTML5 da PWA com navegação principal e botão "Atualizar dados"
    r_index = client.get("/")
    assert r_index.status_code == 200
    assert "text/html" in r_index.headers["content-type"]
    html = r_index.text
    for expected in (
        'rel="manifest" href="/manifest.webmanifest"',
        'id="btn-refresh-data"',
        'href="#resumo"',
        'href="#fila"',
        'href="#hospitais"',
        'href="#municipios"',
        'href="#procedimentos"',
        'href="#erros"',
        'href="#faixas"',
        'href="#qualidade"',
        'href="#relatorio"',
        "/static/styles.css",
        "/static/app.js",
    ):
        assert expected in html

    # 2. Manifest PWA válido com ícones 192, 512 e SVG
    r_manifest = client.get("/manifest.webmanifest")
    assert r_manifest.status_code == 200
    manifest = r_manifest.json()
    assert manifest["display"] == "standalone"
    assert manifest["theme_color"] == "#0F3D5E"
    icon_srcs = {icon["src"] for icon in manifest["icons"]}
    assert "/static/icon-192.png" in icon_srcs
    assert "/static/icon-512.png" in icon_srcs
    assert "/static/icon.svg" in icon_srcs

    # 3. Service Worker existe e garante que /api/* NUNCA é cacheado offline
    r_sw = client.get("/sw.js")
    assert r_sw.status_code == 200
    assert 'url.pathname.startsWith("/api/")' in r_sw.text

    # 4. Assets estáticos e ícones servidos com 200 OK
    for asset in (
        "/static/styles.css",
        "/static/app.js",
        "/static/icon.svg",
        "/static/icon-192.png",
        "/static/icon-512.png",
    ):
        resp = client.get(asset)
        assert resp.status_code == 200, asset
        assert len(resp.content) > 100


def test_export_csv_respects_filters_ordering_and_zero_pii(tmp_path: Path) -> None:
    settings = _setup_populated_settings(tmp_path)
    client = TestClient(create_app(settings))

    # Exportação completa da fila operacional (7 contas na fixture sintética)
    r_all = client.get("/api/v1/export/csv")
    assert r_all.status_code == 200
    assert "text/csv" in r_all.headers["content-type"]
    assert r_all.headers["x-competencia-referencia"] == "2026-12"
    assert r_all.headers["x-total-registros"] == "7"

    decoded = r_all.content.decode("utf-8-sig")
    rows = list(csv.DictReader(io.StringIO(decoded)))
    assert len(rows) == 7
    header_lower = {k.lower() for k in rows[0]}
    assert header_lower.isdisjoint({c.lower() for c in PROHIBITED_PII_COLUMNS})
    assert "competencia_referencia_iso" in header_lower
    assert all(r["competencia_referencia_iso"] == "2026-12" for r in rows)

    # Exportação filtrada por CNES + ordenação por val_tot DESC reconcilia com /api/v1/fila
    params = {"cnes": "2079313", "sort_by": "val_tot", "sort_dir": "desc"}
    api_items = client.get("/api/v1/fila", params=params).json()["items"]
    r_filt = client.get("/api/v1/export/csv", params=params)
    assert r_filt.status_code == 200
    filt_rows = list(csv.DictReader(io.StringIO(r_filt.content.decode("utf-8-sig"))))
    assert len(filt_rows) == len(api_items) == 3
    assert [r["n_aih"] for r in filt_rows] == [i["n_aih"] for i in api_items]

    # Guard de privacidade do CSV bloqueia PII injetada
    with pytest.raises(ReportPrivacyError):
        build_queue_csv_bytes([{"n_aih": "3526000000001", "nome": "PACIENTE TESTE"}])


def test_export_pdf_summary_report_and_hospital_without_n_aih_or_pii(tmp_path: Path) -> None:
    settings = _setup_populated_settings(tmp_path)
    client = TestClient(create_app(settings))

    for url in (
        "/api/v1/export/pdf?escopo=resumo",
        "/api/v1/export/pdf?escopo=relatorio",
        "/api/v1/export/pdf?cnes=2079313",
    ):
        resp = client.get(url)
        assert resp.status_code == 200, (url, resp.text)
        assert resp.headers["content-type"] == "application/pdf"
        assert resp.headers["x-competencia-referencia"] == "2026-12"
        assert resp.content.startswith(b"%PDF-")
        assert len(resp.content) > 1000
        # Nenhum n_aih sintético (13 dígitos) pode aparecer nos bytes públicos do PDF
        raw_latin = resp.content.decode("latin-1", errors="ignore")
        assert "3526000000001" not in raw_latin
        assert "3526000000008" not in raw_latin
        assert re.findall(r"352600000000\d", raw_latin) == []

    # CNES inexistente retorna 404 estruturado
    assert client.get("/api/v1/export/pdf?cnes=9999999").status_code == 404


def test_refresh_job_async_progress_concurrency_lock_and_error_recovery(tmp_path: Path) -> None:
    settings = _setup_populated_settings(tmp_path)
    gate = threading.Event()
    started = threading.Event()
    call_count = {"n": 0}

    def fake_runner(
        _cfg: Settings,
        *,
        competencias: list[str] | None = None,
        incluir_fetch: bool = True,
        force_check: bool = False,
        progress_callback: Any = None,
    ) -> dict[str, Any]:
        call_count["n"] += 1
        started.set()
        if progress_callback:
            progress_callback(
                {
                    "etapa_atual": "match",
                    "etapa_indice": 5,
                    "total_etapas": 6,
                    "percentual": 83,
                    "mensagem": "Processando Gold...",
                    "arquivos_processados": 18,
                    "etapas_concluidas": ["init", "fetch", "convert", "stage"],
                    "erros": [],
                }
            )
        gate.wait(timeout=5.0)
        return {
            "status_execucao": "concluido",
            "arquivos_processados": 28,
            "etapas_concluidas": ["init", "fetch", "convert", "stage", "match", "report"],
        }

    client = TestClient(create_app(settings, refresh_runner=fake_runner))

    # Estado inicial ocioso
    r_idle = client.get("/api/v1/jobs/refresh")
    assert r_idle.status_code == 200
    assert r_idle.json()["status"] == "ocioso"

    # Dispara 1º job -> 202 Accepted
    r_start = client.post("/api/v1/jobs/refresh", json={"incluir_fetch": True})
    assert r_start.status_code == 202
    job_id = r_start.json()["job_id"]
    assert job_id and r_start.json()["status"] == "executando"
    assert started.wait(timeout=3.0)

    # Disparo concorrente enquanto executa -> 409 Conflict (nunca duplica execução!)
    r_conflict = client.post("/api/v1/jobs/refresh", json={"incluir_fetch": True})
    assert r_conflict.status_code == 409
    assert r_conflict.json()["error"]["code"] == "atualizacao_em_andamento"
    assert r_conflict.json()["job"]["job_id"] == job_id
    assert call_count["n"] == 1

    # Progresso intermediário visível em /api/v1/status e /api/v1/jobs/refresh/{job_id}
    r_prog = client.get(f"/api/v1/jobs/refresh/{job_id}")
    assert r_prog.status_code == 200
    assert r_prog.json()["percentual"] == 83
    assert r_prog.json()["arquivos_processados"] == 18

    # Libera conclusão e aguarda status == "concluido"
    gate.set()
    deadline = time.monotonic() + 3.0
    final_job: dict[str, Any] = {}
    while time.monotonic() < deadline:
        final_job = client.get(f"/api/v1/jobs/refresh/{job_id}").json()
        if final_job["status"] == "concluido":
            break
        time.sleep(0.03)
    assert final_job["status"] == "concluido"
    assert final_job["percentual"] == 100
    assert final_job["arquivos_processados"] == 28

    # /api/v1/status reflete o job concluído
    status_body = client.get("/api/v1/status").json()
    assert status_body["job_atualizacao"]["job_id"] == job_id
    assert status_body["job_atualizacao"]["status"] == "concluido"

    # Job desconhecido -> 404
    assert client.get("/api/v1/jobs/refresh/nao-existe").status_code == 404


def test_refresh_job_error_state_and_lock_release(tmp_path: Path) -> None:
    settings = _setup_populated_settings(tmp_path)

    def failing_runner(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("Falha simulada no FTP DATASUS")

    client = TestClient(create_app(settings, refresh_runner=failing_runner))
    r_start = client.post("/api/v1/jobs/refresh")
    assert r_start.status_code == 202
    job_id = r_start.json()["job_id"]

    deadline = time.monotonic() + 3.0
    job: dict[str, Any] = {}
    while time.monotonic() < deadline:
        job = client.get(f"/api/v1/jobs/refresh/{job_id}").json()
        if job["status"] == "erro":
            break
        time.sleep(0.03)
    assert job["status"] == "erro"
    assert any("Falha simulada" in e["mensagem"] for e in job["erros"])

    # Trava foi liberada após erro: novo disparo é aceito (202)
    r_retry = client.post("/api/v1/jobs/refresh")
    assert r_retry.status_code == 202
