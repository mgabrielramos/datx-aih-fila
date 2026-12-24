"""Testes dos comandos base da CLI do datx-aih-fila."""

import json
from pathlib import Path

from typer.testing import CliRunner

from datx_aih_fila.cli import app

runner = CliRunner()


def test_cli_version() -> None:
    result = runner.invoke(app, ["version"])
    assert result.exit_code == 0
    payload = json.loads(result.stdout)
    assert payload["name"] == "datx-aih-fila"
    assert payload["version"] == "0.1.0"


def test_cli_config_default_and_override(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("DATX_PROJECT_ROOT", str(tmp_path))
    result = runner.invoke(app, ["config"])
    assert result.exit_code == 0
    payload = json.loads(result.stdout)
    assert payload["uf"] == "SP"
    assert payload["competencia_referencia"] == "2026-12"

    result_override = runner.invoke(
        app, ["config", "--uf", "RJ", "--competencia-referencia", "2027-01"]
    )
    assert result_override.exit_code == 0
    payload_override = json.loads(result_override.stdout)
    assert payload_override["uf"] == "RJ"
    assert payload_override["competencia_referencia"] == "2027-01"


def test_cli_init_and_status(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("DATX_PROJECT_ROOT", str(tmp_path))

    res_init = runner.invoke(app, ["init"])
    assert res_init.exit_code == 0
    init_payload = json.loads(res_init.stdout)
    assert init_payload["status"] == "initialized"
    assert init_payload["competencia_referencia"] == "2026-12"
    assert Path(init_payload["metadata_db_path"]).exists()

    res_status = runner.invoke(app, ["status"])
    assert res_status.exit_code == 0
    status_payload = json.loads(res_status.stdout)
    assert status_payload["catalog_initialized"] is True
    assert status_payload["competencia_referencia_configurada"] == "2026-12"
    assert status_payload["competencia_referencia_padrao"] == "2026-12"
    assert status_payload["total_arquivos_ativos"] == 0

    res_status_override = runner.invoke(app, ["status", "--competencia-referencia", "2027-01"])
    assert res_status_override.exit_code == 0
    override_payload = json.loads(res_status_override.stdout)
    assert override_payload["competencia_referencia_configurada"] == "2027-01"


def test_cli_fetch_help() -> None:
    res = runner.invoke(app, ["fetch", "--help"], env={"NO_COLOR": "1", "COLUMNS": "140"})
    assert res.exit_code == 0
    assert "--competencia-referencia" in res.stdout
    assert "--force-check" in res.stdout


def test_cli_convert_help() -> None:
    res = runner.invoke(app, ["convert", "--help"], env={"NO_COLOR": "1", "COLUMNS": "140"})
    assert res.exit_code == 0
    assert "--competencia-referencia" in res.stdout
    assert "--inventario-aux" in res.stdout


def test_cli_stage_help() -> None:
    res = runner.invoke(app, ["stage", "--help"], env={"NO_COLOR": "1", "COLUMNS": "140"})
    assert res.exit_code == 0
    assert "--competencia-referencia" in res.stdout
    assert "--competencias" in res.stdout


def test_cli_match_and_queue_help() -> None:
    for cmd in ("match", "queue"):
        res = runner.invoke(app, [cmd, "--help"], env={"NO_COLOR": "1", "COLUMNS": "140"})
        assert res.exit_code == 0
        assert "--competencia-referencia" in res.stdout
        assert "--competencias" in res.stdout


def test_cli_report_and_api_help() -> None:
    res_rep = runner.invoke(app, ["report", "--help"], env={"NO_COLOR": "1", "COLUMNS": "140"})
    assert res_rep.exit_code == 0
    assert "--competencia-referencia" in res_rep.stdout

    res_api = runner.invoke(app, ["api", "--help"], env={"NO_COLOR": "1", "COLUMNS": "140"})
    assert res_api.exit_code == 0
    assert "--host" in res_api.stdout
    assert "--port" in res_api.stdout


def test_cli_run_all_and_serve_help() -> None:
    res_all = runner.invoke(app, ["run-all", "--help"], env={"NO_COLOR": "1", "COLUMNS": "140"})
    assert res_all.exit_code == 0
    assert "--competencia-referencia" in res_all.stdout
    assert "--com-fetch" in res_all.stdout

    res_srv = runner.invoke(app, ["serve", "--help"], env={"NO_COLOR": "1", "COLUMNS": "140"})
    assert res_srv.exit_code == 0
    assert "--host" in res_srv.stdout
    assert "--port" in res_srv.stdout

