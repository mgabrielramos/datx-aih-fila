"""Exportação operacional em CSV e executiva/metodológica em PDF (Etapa 7).

Regras de privacidade e governança aplicadas em código:
- CSV operacional (`export_queue_csv`): respeita os mesmos filtros/ordenação de `/api/v1/fila`,
  inclui explicitamente `competencia_referencia_iso` e pode conter `n_aih`/`conta_key` apenas
  para uso operacional de faturamento hospitalar — NUNCA expõe PII de paciente.
- PDF público/agregado (`export_summary_pdf`): gerado via `fpdf2` sobre marts públicos/relatório;
  NUNCA pode conter `n_aih` (13 dígitos), `conta_key` ou PII de paciente (validado por barreira
  explícita antes de retornar os bytes).
"""

from __future__ import annotations

import csv
import io
import re
from pathlib import Path
from typing import Any

from fpdf import FPDF

from datx_aih_fila.pipeline.gold import AVISO_IMPACTO_FINANCEIRO, AVISO_PRAZO_FEDERAL
from datx_aih_fila.pipeline.report import (
    ReportPrivacyError,
    assert_report_has_no_n_aih_or_pii,
)
from datx_aih_fila.pipeline.silver import PROHIBITED_PII_COLUMNS

QUEUE_CSV_COLUMNS: tuple[str, ...] = (
    "rank_prioridade",
    "subfaixa_fila",
    "dentro_prazo_estimado",
    "competencias_restantes",
    "competencia_limite_iso",
    "competencia_referencia_iso",
    "flag_aprovada_em_rd_anterior",
    "n_aih",
    "conta_key",
    "cnes",
    "cnes_nome_fantasia",
    "cnes_esfera_desc",
    "munic_mov",
    "municipio_mov_nome",
    "ident",
    "proc_rea",
    "proc_rea_nome",
    "proc_rea_grupo_nome",
    "er_erro_principal_codigo",
    "er_erro_principal_desc",
    "er_qtd_erros",
    "st_bloq",
    "st_bloq_desc",
    "st_mot_blo",
    "st_mot_blo_desc",
    "competencia_rj_iso",
    "qtd_comp_rj_conta",
    "dt_inter",
    "dt_saida",
    "val_tot",
    "status_match",
    "aviso_prazo_federal",
)

DEJAVU_REGULAR = Path("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf")
DEJAVU_BOLD = Path("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf")


def _fmt_int(value: int | float | None) -> str:
    if value is None:
        return "0"
    return f"{int(round(float(value))):,}".replace(",", ".")


def _fmt_brl(value: float | int | None) -> str:
    if value is None:
        return "R$ 0,00"
    v = float(value)
    sign = "-" if v < 0 else ""
    formatted = f"{abs(v):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"{sign}R$ {formatted}"


def _fmt_pct(value: float | int | None) -> str:
    if value is None:
        return "0,00%"
    return f"{float(value):.2f}%".replace(".", ",")


def _sanitize_latin1(text: str) -> str:
    replacements = {
        "→": "->",
        "≠": "!=",
        "—": "-",
        "–": "-",
        "├": "|",
        "└": "`",
        "─": "-",
        "•": "-",
        "Δ": "Delta",
    }
    out = text
    for old, new in replacements.items():
        out = out.replace(old, new)
    return out.encode("latin-1", "replace").decode("latin-1")


def build_queue_csv_bytes(rows: list[dict[str, Any]]) -> bytes:
    """Serializa linhas da fila operacional filtrada para CSV UTF-8-SIG sem PII."""
    pii_lower = {c.lower() for c in PROHIBITED_PII_COLUMNS}
    forbidden_cols = {c.lower() for c in QUEUE_CSV_COLUMNS} & pii_lower
    if forbidden_cols:
        raise ReportPrivacyError(f"Colunas PII proibidas no CSV operacional: {forbidden_cols}")

    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(QUEUE_CSV_COLUMNS), extrasaction="ignore")
    writer.writeheader()
    for row in rows:
        row_keys = {k.lower() for k in row}
        leaked = row_keys & pii_lower
        if leaked:
            raise ReportPrivacyError(f"Vazamento de PII detectado em linha do CSV: {leaked}")
        writer.writerow({col: row.get(col, "") for col in QUEUE_CSV_COLUMNS})
    return buf.getvalue().encode("utf-8-sig")


class _DatxPDF(FPDF):
    """Template sóbrio e operacional de PDF institucional para o datx-aih-fila."""

    def __init__(self, *, title_line: str, subtitle_line: str) -> None:
        super().__init__(orientation="P", unit="mm", format="A4")
        self.title_line = title_line
        self.subtitle_line = subtitle_line
        self._unicode_font = False
        self.set_auto_page_break(auto=True, margin=16)
        self.set_margins(14, 14, 14)
        if DEJAVU_REGULAR.exists() and DEJAVU_BOLD.exists():
            self.add_font("DatxSans", "", str(DEJAVU_REGULAR))
            self.add_font("DatxSans", "B", str(DEJAVU_BOLD))
            self._unicode_font = True
            self.base_font = "DatxSans"
        else:
            self.base_font = "Helvetica"

    def clean(self, text: str) -> str:
        return text if self._unicode_font else _sanitize_latin1(text)

    def header(self) -> None:
        self.set_fill_color(15, 61, 94)  # #0F3D5E
        self.rect(0, 0, self.w, 18, "F")
        self.set_xy(14, 4.5)
        self.set_text_color(255, 255, 255)
        self.set_font(self.base_font, "B", 11)
        self.cell(0, 5, self.clean(self.title_line), new_x="LMARGIN", new_y="NEXT")
        self.set_x(14)
        self.set_font(self.base_font, "", 8)
        self.set_text_color(219, 234, 254)
        self.cell(0, 4.5, self.clean(self.subtitle_line), new_x="LMARGIN", new_y="NEXT")
        self.set_text_color(17, 24, 39)
        self.ln(5)

    def footer(self) -> None:
        self.set_y(-11)
        self.set_font(self.base_font, "", 7.5)
        self.set_text_color(100, 116, 139)
        footer_text = (
            f"datx-aih-fila | Saída pública/agregada sem PII e sem n_aih | "
            f"Página {self.page_no()}/{{nb}}"
        )
        self.cell(0, 5, self.clean(footer_text), align="C")

    def section_heading(self, text: str) -> None:
        self.ln(2.5)
        self.set_font(self.base_font, "B", 10.5)
        self.set_text_color(15, 61, 94)
        self.cell(0, 6.5, self.clean(text), new_x="LMARGIN", new_y="NEXT")
        self.set_draw_color(203, 213, 225)
        self.line(self.l_margin, self.get_y(), self.w - self.r_margin, self.get_y())
        self.ln(2)
        self.set_text_color(17, 24, 39)

    def callout_box(self, label: str, text: str) -> None:
        self.set_x(self.l_margin)
        self.set_fill_color(244, 246, 248)
        self.set_draw_color(203, 213, 225)
        full = f"{label}: {text}"
        self.set_font(self.base_font, "", 8)
        self.set_text_color(51, 65, 85)
        self.multi_cell(
            self.epw,
            4.5,
            self.clean(full),
            border=1,
            fill=True,
            padding=(2, 2.5),
            new_x="LMARGIN",
            new_y="NEXT",
        )
        self.ln(2)

    def simple_table(
        self,
        headers: list[str],
        rows: list[list[str]],
        col_widths: list[float],
        alignments: list[str] | None = None,
    ) -> None:
        aligns = alignments or ["L"] * len(headers)
        self.set_font(self.base_font, "B", 7.8)
        self.set_fill_color(241, 245, 249)
        self.set_text_color(15, 23, 42)
        self.set_draw_color(203, 213, 225)
        for h, w, a in zip(headers, col_widths, aligns, strict=True):
            self.cell(w, 6, self.clean(h), border=1, align=a, fill=True)
        self.ln()

        self.set_font(self.base_font, "", 7.6)
        self.set_text_color(30, 41, 59)
        for idx, row in enumerate(rows):
            if self.get_y() > 270:
                self.add_page()
                self.set_font(self.base_font, "B", 7.8)
                self.set_fill_color(241, 245, 249)
                for h, w, a in zip(headers, col_widths, aligns, strict=True):
                    self.cell(w, 6, self.clean(h), border=1, align=a, fill=True)
                self.ln()
                self.set_font(self.base_font, "", 7.6)
            fill = idx % 2 == 1
            self.set_fill_color(248, 250, 252)
            for cell_txt, w, a in zip(row, col_widths, aligns, strict=True):
                truncated = cell_txt if len(cell_txt) <= 52 else cell_txt[:49] + "..."
                self.cell(w, 5.5, self.clean(truncated), border=1, align=a, fill=fill)
            self.ln()
        self.ln(2)


def _assert_pdf_text_is_public_safe(chunks: list[str]) -> None:
    joined = "\n".join(chunks)
    assert_report_has_no_n_aih_or_pii(joined)
    if "conta_key" in joined.lower() and re.search(r"\d{13}\|\d{7}", joined):
        raise ReportPrivacyError("Possível vazamento de conta_key detectado no PDF público.")


def build_summary_pdf_bytes(
    *,
    resumo: dict[str, Any],
    top_hospitais: list[dict[str, Any]],
    top_erros: list[dict[str, Any]],
) -> bytes:
    """Gera PDF executivo agregado (sem PII, sem n_aih e sem conta_key)."""
    meta = resumo["meta"]
    uf = str(meta["uf"])
    comp_ref = str(meta["competencia_referencia"])
    ultima_rd = str(meta.get("ultima_comp_rd_observada") or "—")
    rec = resumo["reconciliacao_silver_gold"]
    vals = resumo["valores_separados_eventos_rj"]
    unicas = resumo["visao_contas_unicas_deduplicadas"]
    fila = resumo["fila_operacional_resumo"]
    coortes = resumo["coortes_por_competencia"]
    faixas = resumo["distribuicao_faixa_prazo"]

    audit_texts: list[str] = [
        uf,
        comp_ref,
        ultima_rd,
        AVISO_IMPACTO_FINANCEIRO,
        AVISO_PRAZO_FEDERAL,
    ]
    for h in top_hospitais:
        audit_texts.append(str(h.get("cnes", "")))
        audit_texts.append(str(h.get("cnes_nome_fantasia", "")))
    for e in top_erros:
        audit_texts.append(str(e.get("co_erro_principal", "")))
        audit_texts.append(str(e.get("co_erro_principal_desc", "")))
    _assert_pdf_text_is_public_safe(audit_texts)

    pdf = _DatxPDF(
        title_line=f"datx-aih-fila — Resumo Executivo ({uf})",
        subtitle_line=(
            f"Competência de referência: {comp_ref} | Último RD observado: {ultima_rd} | "
            f"Gold: {meta.get('gold_regra_versao') or 'gold-v1'}"
        ),
    )
    pdf.alias_nb_pages()
    pdf.add_page()

    pdf.callout_box("Interpretação financeira obrigatória", AVISO_IMPACTO_FINANCEIRO)
    pdf.callout_box("Prazo federal estimado", AVISO_PRAZO_FEDERAL)

    qtd_faixa_no_prazo = sum(
        int(f["qtd_sem_match_exato"]) for f in faixas if f["dentro_prazo_estimado"]
    )
    qtd_faixa_vencido = sum(
        int(f["qtd_sem_match_exato"]) for f in faixas if not f["dentro_prazo_estimado"]
    )
    fila_split_label = (
        f"{_fmt_int(fila['qtd_dentro_prazo'])} prazo / "
        f"{_fmt_int(fila['qtd_vencido_recente_1_comp'])} -1c"
    )

    pdf.section_heading("1. Quadro Financeiro Separado (Eventos RJ vs Contas Únicas)")
    pdf.simple_table(
        headers=["Conceito", "Qtd.", "Valor associado", "Escopo"],
        rows=[
            [
                "Valor associado rejeitado (Silver = Gold)",
                _fmt_int(rec["gold_fato_linhas"]),
                _fmt_brl(vals["val_tot_rejeitado"]),
                "Eventos RJ",
            ],
            [
                "Recuperado com match_exato posterior",
                _fmt_int(rec["match_exato"]),
                _fmt_brl(vals["val_tot_match_exato"]),
                "Métrica principal",
            ],
            [
                "Sem match_exato dentro do prazo federal",
                _fmt_int(qtd_faixa_no_prazo),
                _fmt_brl(vals["val_tot_sem_match_exato_no_prazo"]),
                f"Ref. {comp_ref} (>= 0)",
            ],
            [
                "Sem match_exato vencido no prazo federal",
                _fmt_int(qtd_faixa_vencido),
                _fmt_brl(vals["val_tot_sem_match_exato_vencido"]),
                f"Ref. {comp_ref} (< 0)",
            ],
            [
                "match_aih_cnes_revisado (isolado)",
                _fmt_int(rec["revisado_sem_exato"]),
                _fmt_brl(vals["val_tot_match_revisado_isolado"]),
                "Fora da métrica principal",
            ],
            [
                "conflito_cnes (isolado)",
                _fmt_int(rec["conflito_sem_exato_e_sem_revisado"]),
                _fmt_brl(vals["val_tot_conflito_cnes_isolado"]),
                "Nunca recuperado",
            ],
            [
                "Contas únicas rejeitadas (deduplicadas)",
                _fmt_int(unicas["contas_unicas_rj"]),
                _fmt_brl(unicas["val_tot_rejeitado_contas_unicas"]),
                "Contas únicas",
            ],
            [
                "Fila operacional ativa (no prazo + vencido -1)",
                _fmt_int(fila["qtd_contas_fila"]),
                _fmt_brl(fila["val_tot_fila"]),
                fila_split_label,
            ],
        ],
        col_widths=[74, 24, 42, 42],
        alignments=["L", "R", "R", "L"],
    )

    pdf.section_heading("2. Coortes por Competência RJ e Censura à Direita")
    pdf.simple_table(
        headers=[
            "Comp.",
            "Janela RD",
            "Total RJ",
            "Exato",
            "Taxa",
            "No prazo (R$)",
            "Vencido (R$)",
        ],
        rows=[
            [
                str(c["competencia_rj_iso"]),
                f"{int(c['competencias_futuras_observadas'])} comp.",
                _fmt_int(c["qtd_rj_total"]),
                _fmt_int(c["qtd_match_exato"]),
                _fmt_pct(c["taxa_recuperacao_exata_pct"]),
                _fmt_brl(c["val_tot_sem_match_exato_no_prazo"]),
                _fmt_brl(c["val_tot_sem_match_exato_vencido"]),
            ]
            for c in coortes
        ],
        col_widths=[20, 20, 22, 20, 18, 41, 41],
        alignments=["C", "C", "R", "R", "R", "R", "R"],
    )

    pdf.section_heading("3. Top 10 Hospitais (Sem match_exato no Prazo Federal Estimado)")
    pdf.simple_table(
        headers=["CNES", "Hospital", "Município", "RJ", "Fila prazo (R$)"],
        rows=[
            [
                str(h["cnes"]),
                str(h["cnes_nome_fantasia"]),
                str(h.get("municipio_mov_nome") or "—"),
                _fmt_int(h["qtd_rj_total"]),
                _fmt_brl(h["val_contas_unicas_fila_no_prazo"]),
            ]
            for h in top_hospitais[:10]
        ],
        col_widths=[18, 72, 34, 18, 40],
        alignments=["C", "L", "L", "R", "R"],
    )

    pdf.section_heading("4. Top 10 Códigos de Erro Principal (ER / MOTERRO)")
    pdf.simple_table(
        headers=["Código", "Descrição (MOTERRO)", "RJ", "Taxa exata", "No prazo (R$)"],
        rows=[
            [
                str(e["co_erro_principal"]),
                str(e["co_erro_principal_desc"]),
                _fmt_int(e["qtd_rj_total"]),
                _fmt_pct(e["taxa_recuperacao_exata_pct"]),
                _fmt_brl(e["val_tot_sem_match_exato_no_prazo"]),
            ]
            for e in top_erros[:10]
        ],
        col_widths=[18, 86, 18, 20, 40],
        alignments=["C", "L", "R", "R", "R"],
    )

    return bytes(pdf.output())


def build_hospital_pdf_bytes(detail: dict[str, Any]) -> bytes:
    """Gera ficha executiva agregada em PDF para um hospital específico (zero n_aih/PII)."""
    meta = detail["meta"]
    hosp = detail["hospital"]
    fila = detail["fila_resumo"]
    comp_ref = str(meta["competencia_referencia"])
    ultima_rd = str(meta.get("ultima_comp_rd_observada") or "—")

    audit_texts = [
        str(hosp["cnes"]),
        str(hosp["cnes_nome_fantasia"]),
        str(hosp.get("municipio_mov_nome") or ""),
        *[str(p.get("proc_rea_nome") or "") for p in detail.get("top_procedimentos", [])],
        *[str(e.get("co_erro_principal_desc") or "") for e in detail.get("top_erros", [])],
    ]
    _assert_pdf_text_is_public_safe(audit_texts)

    pdf = _DatxPDF(
        title_line=f"datx-aih-fila — Ficha Hospitalar CNES {hosp['cnes']}",
        subtitle_line=(
            f"{hosp['cnes_nome_fantasia']} | Ref.: {comp_ref} | Último RD: {ultima_rd}"
        ),
    )
    pdf.alias_nb_pages()
    pdf.add_page()

    pdf.callout_box("Interpretação financeira", AVISO_IMPACTO_FINANCEIRO)
    pdf.section_heading("1. Resumo do Estabelecimento")
    pdf.simple_table(
        headers=["Indicador", "Quantidade", "Valor associado"],
        rows=[
            [
                "Total de eventos RJ na janela",
                _fmt_int(hosp["qtd_rj_total"]),
                _fmt_brl(hosp["val_tot_rejeitado"]),
            ],
            [
                "Match exato posterior (métrica principal)",
                _fmt_int(hosp["qtd_match_exato"]),
                _fmt_brl(hosp["val_tot_match_exato"]),
            ],
            [
                "Sem match_exato dentro do prazo federal",
                _fmt_int(hosp["qtd_sem_match_exato_no_prazo"]),
                _fmt_brl(hosp["val_tot_sem_match_exato_no_prazo"]),
            ],
            [
                "Sem match_exato vencido no prazo federal",
                _fmt_int(hosp["qtd_sem_match_exato_vencido"]),
                _fmt_brl(hosp["val_tot_sem_match_exato_vencido"]),
            ],
            [
                "Fila operacional ativa (contas únicas)",
                _fmt_int(fila["qtd_contas_fila"]),
                _fmt_brl(fila["val_tot_fila"]),
            ],
        ],
        col_widths=[96, 36, 50],
        alignments=["L", "R", "R"],
    )

    if detail.get("top_procedimentos"):
        pdf.section_heading("2. Principais Procedimentos sem match_exato no Prazo")
        pdf.simple_table(
            headers=["SIGTAP", "Procedimento", "RJ", "No prazo (R$)"],
            rows=[
                [
                    str(p["proc_rea"]),
                    str(p["proc_rea_nome"]),
                    _fmt_int(p["qtd_rj_total"]),
                    _fmt_brl(p["val_tot_sem_match_exato_no_prazo"]),
                ]
                for p in detail["top_procedimentos"][:10]
            ],
            col_widths=[24, 96, 20, 42],
            alignments=["C", "L", "R", "R"],
        )

    if detail.get("top_erros"):
        pdf.section_heading("3. Principais Erros (ER / MOTERRO)")
        pdf.simple_table(
            headers=["Código", "Descrição", "RJ", "No prazo (R$)"],
            rows=[
                [
                    str(e["co_erro_principal"]),
                    str(e["co_erro_principal_desc"]),
                    _fmt_int(e["qtd_rj_total"]),
                    _fmt_brl(e["val_tot_sem_match_exato_no_prazo"]),
                ]
                for e in detail["top_erros"][:10]
            ],
            col_widths=[22, 98, 20, 42],
            alignments=["C", "L", "R", "R"],
        )

    return bytes(pdf.output())


def build_report_pdf_bytes(report_payload: dict[str, Any]) -> bytes:
    """Converte o relatório metodológico Markdown (sem PII/n_aih) para PDF legível."""
    markdown_text = str(report_payload["conteudo_markdown"])
    assert_report_has_no_n_aih_or_pii(markdown_text)

    meta = report_payload["meta"]
    pdf = _DatxPDF(
        title_line=f"datx-aih-fila — Relatório Metodológico ({meta['uf']})",
        subtitle_line=(
            f"Competência de referência: {meta['competencia_referencia']} | "
            f"SHA-256: {report_payload['sha256_resumido']}"
        ),
    )
    pdf.alias_nb_pages()
    pdf.add_page()

    for raw_line in markdown_text.splitlines():
        line = raw_line.strip()
        if not line or line == "---":
            pdf.ln(1.8)
            continue
        plain = re.sub(r"[`*]", "", line)
        pdf.set_x(pdf.l_margin)
        if line.startswith("# "):
            pdf.set_font(pdf.base_font, "B", 12)
            pdf.set_text_color(15, 61, 94)
            pdf.multi_cell(
                pdf.epw, 6, pdf.clean(plain[2:].strip()), new_x="LMARGIN", new_y="NEXT"
            )
            pdf.ln(1.5)
        elif line.startswith("## "):
            pdf.section_heading(plain[3:].strip())
        elif line.startswith("### "):
            pdf.set_font(pdf.base_font, "B", 9.2)
            pdf.set_text_color(30, 41, 59)
            pdf.multi_cell(
                pdf.epw, 5.2, pdf.clean(plain[4:].strip()), new_x="LMARGIN", new_y="NEXT"
            )
            pdf.ln(0.8)
        elif line.startswith("> "):
            pdf.callout_box("Nota", plain[2:].strip())
        elif line.startswith("|"):
            if set(line.replace("|", "").replace(":", "").replace("-", "").strip()) == set():
                continue
            pdf.set_font(pdf.base_font, "", 7.2)
            pdf.set_text_color(30, 41, 59)
            cells = [c.strip() for c in plain.strip("|").split("|")]
            pdf.multi_cell(
                pdf.epw,
                4.2,
                pdf.clean(" | ".join(cells)),
                new_x="LMARGIN",
                new_y="NEXT",
            )
        else:
            pdf.set_font(pdf.base_font, "", 8.2)
            pdf.set_text_color(30, 41, 59)
            pdf.multi_cell(pdf.epw, 4.6, pdf.clean(plain), new_x="LMARGIN", new_y="NEXT")

    return bytes(pdf.output())
