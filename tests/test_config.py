"""Testes da configuração tipada do pipeline."""

from pathlib import Path

import pytest

from datx_aih_fila.config import Settings


def test_default_settings_match_project_decisions(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path)
    assert settings.uf == "SP"
    assert settings.qtd_competencias == 6
    assert settings.competencia_referencia == "2026-12"
    assert settings.competencia_referencia_yyyymm == "202612"
    assert settings.incluir_er is True
    assert settings.incluir_auxiliares is True


def test_settings_normalizes_uf_and_competencia(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="sp", competencia_referencia="202701")
    assert settings.uf == "SP"
    assert settings.competencia_referencia == "2027-01"
    assert settings.competencia_referencia_yyyymm == "202701"


def test_settings_rejects_invalid_uf(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        Settings(project_root=tmp_path, uf="SAO")


def test_ensure_directories_creates_expected_tree(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path)
    settings.ensure_directories()
    assert settings.raw_dir.is_dir()
    assert settings.bronze_dir.is_dir()
    assert settings.silver_dir.is_dir()
    assert settings.gold_dir.is_dir()
    assert settings.aux_dir.is_dir()
    assert settings.metadata_dir.is_dir()
    assert settings.public_outputs_dir.is_dir()
    assert settings.operacional_outputs_dir.is_dir()
    assert settings.resolved_reports_dir.is_dir()
