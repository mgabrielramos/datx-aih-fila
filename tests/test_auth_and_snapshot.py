"""Testes da autenticação por variável de ambiente, trava web-refresh e snapshot Render."""

from __future__ import annotations

import base64
import shutil
from pathlib import Path

from fastapi.testclient import TestClient

from datx_aih_fila.api.app import create_app
from datx_aih_fila.api.auth import SESSION_COOKIE_NAME
from datx_aih_fila.config import Settings
from datx_aih_fila.pipeline.gold import run_gold_pipeline
from datx_aih_fila.pipeline.report import generate_methodological_report
from datx_aih_fila.pipeline.snapshot import export_deploy_snapshot
from tests.test_gold import _build_synthetic_dataset, _write_silver_fixture


def _build_full_tmp_env(tmp_path: Path, **overrides: object) -> Settings:
    settings = Settings(
        project_root=tmp_path, uf="SP", competencia_referencia="2026-12", **overrides
    )
    rj_by_comp, rd_by_comp = _build_synthetic_dataset()
    _write_silver_fixture(settings, rj_by_comp, rd_by_comp)
    run_gold_pipeline(settings)
    generate_methodological_report(settings)
    return settings


def test_auth_fail_closed_when_password_empty(tmp_path: Path) -> None:
    settings = _build_full_tmp_env(
        tmp_path,
        auth_enabled=True,
        auth_username="admin",
        auth_password="",
    )
    client = TestClient(create_app(settings))

    # Rotas públicas sempre acessíveis (health check do Render + login + shell estático)
    assert client.get("/health").status_code == 200
    assert client.get("/login").status_code == 200
    assert client.get("/manifest.webmanifest").status_code == 200
    assert client.get("/sw.js").status_code == 200
    assert client.get("/static/styles.css").status_code == 200

    # Raiz redireciona para /login; API retorna 401
    r_root = client.get("/", follow_redirects=False)
    assert r_root.status_code == 302
    assert r_root.headers["location"] == "/login"
    assert client.get("/api/v1/resumo").status_code == 401

    # Login falha fechado com 503 quando DATX_AUTH_PASSWORD não foi definida
    r_login = client.post("/api/v1/auth/login", json={"username": "admin", "password": ""})
    assert r_login.status_code == 503
    assert r_login.json()["error"]["code"] == "auth_nao_configurada"


def test_auth_cookie_login_logout_basic_and_disabled_web_refresh(tmp_path: Path) -> None:
    settings = _build_full_tmp_env(
        tmp_path,
        auth_enabled=True,
        auth_username="gestor",
        auth_password="SenhaForte!2026",
        auth_secret_key="segredo-teste-hmac-fixo",
        allow_web_refresh=False,
    )
    client = TestClient(create_app(settings))

    # Sem autenticação -> 401 nas rotas protegidas e /docs
    assert client.get("/api/v1/resumo").status_code == 401
    assert client.get("/api/v1/fila").status_code == 401
    assert client.get("/docs").status_code == 401

    # Senha errada -> 401
    r_bad = client.post(
        "/api/v1/auth/login",
        json={"username": "gestor", "password": "errada"},
    )
    assert r_bad.status_code == 401
    assert r_bad.json()["error"]["code"] == "credenciais_invalidas"

    # Login válido -> cookie HttpOnly e acesso liberado
    r_ok = client.post(
        "/api/v1/auth/login",
        json={"username": "gestor", "password": "SenhaForte!2026"},
    )
    assert r_ok.status_code == 200
    assert r_ok.json()["authenticated"] is True
    assert SESSION_COOKIE_NAME in client.cookies

    assert client.get("/").status_code == 200
    assert client.get("/api/v1/resumo").status_code == 200
    assert client.get("/api/v1/fila").status_code == 200

    status = client.get("/api/v1/status").json()
    assert status["auth_enabled"] is True
    assert status["allow_web_refresh"] is False

    # Refresh via navegador bloqueado (403) quando allow_web_refresh=false
    r_ref = client.post("/api/v1/jobs/refresh")
    assert r_ref.status_code == 403
    assert r_ref.json()["error"]["code"] == "atualizacao_web_desabilitada"

    # Logout limpa sessão -> volta a retornar 401
    assert client.post("/api/v1/auth/logout").status_code == 200
    assert client.get("/api/v1/resumo").status_code == 401

    # HTTP Basic Auth funciona para chamadas programáticas (curl/n8n)
    b64 = base64.b64encode(b"gestor:SenhaForte!2026").decode("ascii")
    r_basic = client.get("/api/v1/resumo", headers={"Authorization": f"Basic {b64}"})
    assert r_basic.status_code == 200


def test_render_snapshot_mode_serves_all_endpoints_without_catalog_or_data_gold(
    tmp_path: Path,
) -> None:
    # 1. Gera Gold + Relatório + Snapshot em tmp_src
    src_root = tmp_path / "src_env"
    src_settings = _build_full_tmp_env(src_root)
    snap1 = export_deploy_snapshot(src_settings)
    assert snap1["status"] == "concluido"
    assert snap1["validacoes"]["zero_pii"] is True

    # 2ª execução do snapshot é idempotente por SHA-256
    snap2 = export_deploy_snapshot(src_settings)
    assert all(f["acao"] == "inalterado_sha256" for f in snap2["arquivos"])

    # 2. Simula container Render: copia APENAS outputs/public, reports e data/deploy_snapshot
    render_root = tmp_path / "render_container"
    shutil.copytree(src_root / "outputs" / "public", render_root / "outputs" / "public")
    shutil.copytree(src_root / "reports", render_root / "reports")
    shutil.copytree(
        src_root / "data" / "deploy_snapshot",
        render_root / "data" / "deploy_snapshot",
    )

    render_settings = Settings(
        project_root=render_root,
        uf="SP",
        competencia_referencia="2026-12",
        allow_web_refresh=False,
    )
    client = TestClient(create_app(render_settings))

    status = client.get("/api/v1/status").json()
    assert status["modo_snapshot_deploy"] is True
    assert status["total_gold_ativos"] == 10
    assert status["relatorio_metodologico"]["disponivel"] is True

    for url in (
        "/api/v1/resumo",
        "/api/v1/resumo/competencias",
        "/api/v1/hospitais",
        "/api/v1/hospitais/2079313",
        "/api/v1/municipios",
        "/api/v1/procedimentos",
        "/api/v1/erros",
        "/api/v1/faixas-prazo",
        "/api/v1/fila",
        "/api/v1/filtros",
        "/api/v1/qualidade",
        "/api/v1/relatorio",
        "/api/v1/export/csv",
        "/api/v1/export/pdf?escopo=resumo",
        "/api/v1/export/pdf?escopo=relatorio",
        "/api/v1/export/pdf?cnes=2079313",
    ):
        resp = client.get(url)
        assert resp.status_code == 200, (url, resp.status_code, resp.text)
