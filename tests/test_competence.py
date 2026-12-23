"""Testes das regras de competência e prazo federal (Portaria SAES/MS nº 1.110/2021)."""

import pytest

from datx_aih_fila.competence import (
    add_months,
    competence_from_yyyymmdd,
    compute_reapresentacao_deadline,
    diff_months,
    format_competence,
    parse_competence,
)


def test_parse_and_format_competence() -> None:
    assert parse_competence("2026-12") == "202612"
    assert parse_competence("202612") == "202612"
    assert format_competence("202612") == "2026-12"
    assert format_competence("2026-05") == "2026-05"


@pytest.mark.parametrize("invalid", ["", "2026", "2026-13", "2026-00", "abcd-ef", "1980-01"])
def test_parse_competence_rejects_invalid_values(invalid: str) -> None:
    with pytest.raises(ValueError):
        parse_competence(invalid)


def test_competence_from_yyyymmdd() -> None:
    assert competence_from_yyyymmdd("20261031") == "202610"
    assert competence_from_yyyymmdd("20260501") == "202605"
    assert competence_from_yyyymmdd("20260230") is None
    assert competence_from_yyyymmdd("") is None
    assert competence_from_yyyymmdd(None) is None


def test_add_and_diff_months_across_years() -> None:
    assert add_months("202610", 5) == "202703"
    assert add_months("202601", -1) == "202512"
    assert diff_months("202703", "202612") == 3
    assert diff_months("202611", "202612") == -1


@pytest.mark.parametrize(
    ("comp_alta", "expected_limite", "expected_restantes", "expected_dentro", "expected_faixa"),
    [
        # Alta em 2026-05 -> 6 competências inclusivas: 05..10 -> vencida em 2026-12 (-2)
        ("2026-05", "202610", -2, False, "vencido"),
        # Alta em 2026-06 -> 6 competências inclusivas: 06..11 -> vencida em 2026-12 (-1)
        ("2026-06", "202611", -1, False, "vencido"),
        # Alta em 2026-07 -> 6 competências inclusivas: 07..12 -> limite 2026-12 (0 = última janela)
        ("2026-07", "202612", 0, True, "critico_0_comp"),
        # Alta em 2026-08 -> limite 2027-01 -> resta 1 competência em 2026-12
        ("2026-08", "202701", 1, True, "urgente_1_comp"),
        # Alta em 2026-09 -> limite 2027-02 -> restam 2 competências
        ("2026-09", "202702", 2, True, "atencao_2_3_comp"),
        # Alta em 2026-10 -> limite 2027-03 -> restam 3 competências
        ("2026-10", "202703", 3, True, "atencao_2_3_comp"),
        # Alta em 2026-11 -> limite 2027-04 -> restam 4 competências
        ("2026-11", "202704", 4, True, "folga_4_5_comp"),
    ],
)
def test_deadline_portaria_1110_reference_2026_12(
    comp_alta: str,
    expected_limite: str,
    expected_restantes: int,
    expected_dentro: bool,
    expected_faixa: str,
) -> None:
    info = compute_reapresentacao_deadline(comp_alta, "2026-12")
    assert info.competencia_limite == expected_limite
    assert info.competencias_restantes == expected_restantes
    assert info.dentro_prazo_estimado is expected_dentro
    assert info.faixa_prazo == expected_faixa
