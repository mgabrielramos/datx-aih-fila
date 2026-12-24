"""Testes automatizados do gerador de relatório metodológico reproduzível (Etapa 6)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from datx_aih_fila.config import Settings
from datx_aih_fila.pipeline.gold import run_gold_pipeline
from datx_aih_fila.pipeline.report import (
    REPORT_FILENAME,
    ReportPrivacyError,
    assert_report_has_no_n_aih_or_pii,
    generate_methodological_report,
)
from tests.test_gold import _build_synthetic_dataset, _write_silver_fixture


def test_report_generation_traceability_privacy_and_idempotency(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="SP", competencia_referencia="2026-12")
    rj_by_comp, rd_by_comp = _build_synthetic_dataset()
    _write_silver_fixture(settings, rj_by_comp, rd_by_comp)
    run_gold_pipeline(settings)

    # 1ª geração cria reports/relatorio-metodologico.md
    res1 = generate_methodological_report(settings)
    report_path = settings.resolved_reports_dir / REPORT_FILENAME
    assert report_path.exists()
    assert res1["status"] == "concluido"
    assert res1["acao"] == "gerado"
    assert res1["validacoes_privacidade"]["zero_pii"] is True
    assert res1["validacoes_privacidade"]["zero_n_aih_no_relatorio"] is True
    assert res1["reconciliacao_resumo"]["silver_rj_linhas"] == 11
    assert res1["reconciliacao_resumo"]["gold_fato_linhas"] == 11
    assert res1["reconciliacao_resumo"]["qtd_fila_operacional"] == 7

    md = report_path.read_text(encoding="utf-8")

    # Confirma rastreabilidade às tabelas Gold e conceitos obrigatórios
    for required_snippet in (
        "2026-12",
        "mart_qualidade_cruzamento",
        "mart_resumo_competencia",
        "mart_agregado_faixa_prazo",
        "mart_agregado_hospital",
        "mart_agregado_municipio",
        "mart_agregado_procedimento",
        "mart_agregado_erro",
        "mart_auditoria_match_revisado",
        "mart_fila_operacional",
        "gold_quality_summary.json",
        "conta_key",
        "Portaria SAES/MS nº 1.110",
        "calendário mais restritivo",
        "NÃO representam automaticamente perda de caixa",
        "teto MAC",
        "FAEC",
        "censura_total_0_comp",
        "vencido_recente_1_comp",
        "040006",
        "Republicação retroativa pelo DATASUS",
        "R$ 27.950,75",
        "R$ 24.450,75",
        "R$ 3.500,00",
        "R$ 1.000,00",
        "R$ 950,50",
    ):
        assert required_snippet in md, (
            f"Trecho obrigatório ausente no relatório: {required_snippet}"
        )

    # Nenhum número de AIH (13 dígitos) pode aparecer no relatório público
    assert re.findall(r"\b\d{13}\b", md) == []
    assert "3526000000001" not in md
    assert "3526000000008" not in md

    # 2ª execução com mesma Gold -> 100% idempotente (SHA-256 idêntico)
    res2 = generate_methodological_report(settings)
    assert res2["acao"] == "inalterado_sha256"
    assert res2["sha256"] == res1["sha256"]


def test_report_privacy_guard_rejects_leaked_n_aih() -> None:
    with pytest.raises(ReportPrivacyError):
        assert_report_has_no_n_aih_or_pii("Linha com vazamento da AIH 3526118372832 no texto.")
