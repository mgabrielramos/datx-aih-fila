"""Utilitários puros de competência mensal e prazos oficiais do SIH/SUS.

Referência normativa:
    Portaria SAES/MS nº 1.110, de 11 de novembro de 2021
    - Art. 1º, III e Art. 2º: apresentação inicial/retroativa em até 4 competências
      a contar do mês da alta (competência da alta + 3 meses subsequentes).
    - Art. 1º, IV e Art. 2º, § 1º: reapresentação de AIH rejeitada ou bloqueada em até
      6 competências / 6 meses a contar do mês da alta do paciente (competência da alta
      + 5 meses subsequentes, janela inclusiva).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date

_COMP_RE = re.compile(r"^(\d{4})-?(\d{2})$")
_DATE_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})$")

PRAZO_APRESENTACAO_COMPETENCIAS = 4
PRAZO_REAPRESENTACAO_COMPETENCIAS = 6


@dataclass(frozen=True)
class DeadlineInfo:
    """Resultado do cálculo de prazo federal estimado de reapresentação de AIH."""

    competencia_alta: str
    competencia_referencia: str
    competencia_limite: str
    competencias_restantes: int
    dentro_prazo_estimado: bool
    faixa_prazo: str


def parse_competence(value: str) -> str:
    """Valida e normaliza competência nos formatos 'YYYY-MM' ou 'YYYYMM' para 'YYYYMM'."""
    cleaned = value.strip()
    match = _COMP_RE.match(cleaned)
    if not match:
        raise ValueError(
            f"Competência inválida '{value}'. Use o formato YYYY-MM ou YYYYMM (ex.: 2026-12)."
        )
    year, month = int(match.group(1)), int(match.group(2))
    if not (1990 <= year <= 2100) or not (1 <= month <= 12):
        raise ValueError(f"Competência fora do intervalo válido: '{value}'.")
    return f"{year:04d}{month:02d}"


def format_competence(yyyymm: str) -> str:
    """Formata 'YYYYMM' para exibição legível 'YYYY-MM'."""
    norm = parse_competence(yyyymm)
    return f"{norm[:4]}-{norm[4:]}"


def competence_from_yyyymmdd(date_str: str | None) -> str | None:
    """Extrai competência 'YYYYMM' de uma data 'YYYYMMDD' do DATASUS; retorna None se inválida."""
    if not date_str:
        return None
    cleaned = str(date_str).strip()
    match = _DATE_RE.match(cleaned)
    if not match:
        return None
    year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
    try:
        date(year, month, day)
    except ValueError:
        return None
    return f"{year:04d}{month:02d}"


def add_months(yyyymm: str, months: int) -> str:
    """Soma (ou subtrai) meses a uma competência 'YYYYMM'."""
    norm = parse_competence(yyyymm)
    year, month = int(norm[:4]), int(norm[4:])
    total = (year * 12 + (month - 1)) + months
    new_year, new_month_zero = divmod(total, 12)
    return f"{new_year:04d}{new_month_zero + 1:02d}"


def diff_months(later_yyyymm: str, earlier_yyyymm: str) -> int:
    """Retorna a diferença em meses inteiros: later - earlier."""
    later = parse_competence(later_yyyymm)
    earlier = parse_competence(earlier_yyyymm)
    later_idx = int(later[:4]) * 12 + (int(later[4:]) - 1)
    earlier_idx = int(earlier[:4]) * 12 + (int(earlier[4:]) - 1)
    return later_idx - earlier_idx


def classify_deadline_bucket(competencias_restantes: int) -> str:
    """Classifica a urgência de reapresentação segundo competências restantes até o limite."""
    if competencias_restantes < 0:
        return "vencido"
    if competencias_restantes == 0:
        return "critico_0_comp"
    if competencias_restantes == 1:
        return "urgente_1_comp"
    if competencias_restantes <= 3:
        return "atencao_2_3_comp"
    return "folga_4_5_comp"


def compute_reapresentacao_deadline(
    competencia_alta: str,
    competencia_referencia: str,
) -> DeadlineInfo:
    """Calcula a competência-limite federal estimada pela Portaria SAES/MS nº 1.110/2021.

    A regra federal permite reapresentação de AIH rejeitada/bloqueada em até 6 competências
    a contar do mês da alta (`DT_SAIDA`). Na janela inclusiva (mês da alta = 1ª competência),
    a última competência aceita é `competencia_alta + 5 meses` (ex.: alta em 2026-07 ->
    limite em 2026-12; em referência 2026-12, restam 0 competências = última janela).
    """
    comp_alta = parse_competence(competencia_alta)
    comp_ref = parse_competence(competencia_referencia)
    comp_limite = add_months(comp_alta, PRAZO_REAPRESENTACAO_COMPETENCIAS - 1)
    restantes = diff_months(comp_limite, comp_ref)
    faixa = classify_deadline_bucket(restantes)
    return DeadlineInfo(
        competencia_alta=comp_alta,
        competencia_referencia=comp_ref,
        competencia_limite=comp_limite,
        competencias_restantes=restantes,
        dentro_prazo_estimado=restantes >= 0,
        faixa_prazo=faixa,
    )
