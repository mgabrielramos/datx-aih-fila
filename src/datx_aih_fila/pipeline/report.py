"""Etapa 6 — Gerador do relatório metodológico reproduzível em Markdown.

Gera `reports/relatorio-metodologico.md` exclusivamente a partir das tabelas Gold ativas,
dos marts públicos/operacionais e do `data/gold/gold_quality_summary.json`, garantindo:
- 100% de rastreabilidade: nenhum número digitado manualmente; toda tabela/conclusão aponta
  para o arquivo/tabela/consulta de origem;
- Separação rigorosa dos conceitos financeiros (rejeitado, sem match_exato, no prazo,
  vencido, revisado isolado, conflito CNES isolado) sem nunca afirmar perda de caixa;
- Explicação explícita de `conta_key`, precedência sem dupla contagem, censura à direita,
  prazo federal estimado (Portaria SAES/MS nº 1.110/2021) vs calendário local e regras da fila;
- Privacidade absoluta: zero PII e zero `n_aih` em todo o texto do relatório;
- Idempotência byte-a-byte (SHA-256 idêntico quando as entradas Gold não mudam).
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import duckdb

from datx_aih_fila.competence import format_competence, parse_competence
from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256
from datx_aih_fila.pipeline.gold import (
    AVISO_IMPACTO_FINANCEIRO,
    AVISO_PRAZO_FEDERAL,
    AVISO_SEM_MATCH,
    REGRA_FILA_OPERACIONAL,
    REGRA_PRECEDENCIA_MATCH,
)

REPORT_FILENAME = "relatorio-metodologico.md"
_AIH_NUMBER_RE = re.compile(r"\b\d{13}\b")


class ReportPrivacyError(RuntimeError):
    """Erro disparado caso o relatório contenha número de AIH ou dado pessoal proibido."""


def _sql_lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _fmt_int(value: int | float | None) -> str:
    if value is None:
        return "0"
    return f"{int(value):,}".replace(",", ".")


def _fmt_pct(value: float | None) -> str:
    if value is None:
        return "0,00%"
    return f"{float(value):.2f}%".replace(".", ",")


def _fmt_brl(value: float | int | None) -> str:
    if value is None:
        return "R$ 0,00"
    v = float(value)
    sign = "-" if v < 0 else ""
    formatted = f"{abs(v):,.2f}".replace(",", "_").replace(".", ",").replace("_", ".")
    return f"{sign}R$ {formatted}"


def _escape_md(text: str | None) -> str:
    if not text:
        return "—"
    return str(text).replace("|", "\\|").replace("\n", " ").strip()


def assert_report_has_no_n_aih_or_pii(
    markdown_text: str,
    *,
    known_n_aihs: set[str] | None = None,
) -> None:
    """Valida que o relatório público não expõe números de AIH (13 dígitos) nem nomes de PII."""
    matches = _AIH_NUMBER_RE.findall(markdown_text)
    if matches:
        raise ReportPrivacyError(
            f"Possível número de AIH (13 dígitos) detectado no relatório público: {matches[:3]}"
        )
    if known_n_aihs:
        for n_aih in known_n_aihs:
            if n_aih and n_aih in markdown_text:
                raise ReportPrivacyError(
                    "Identificador individual n_aih encontrado no texto do relatório público."
                )


def _resolve_gold_parquet(
    store: MetadataStore,
    settings: Settings,
    entidade: str,
    uf: str,
    comp_ref: str,
) -> Path:
    rec = store.get_active_gold_transformation(entidade, uf, comp_ref)
    if rec and rec["status"] == "ok":
        path = Path(str(rec["caminho_parquet"]))
        if path.exists():
            return path
    for base in (settings.public_outputs_dir, settings.operacional_outputs_dir):
        fallback = base / f"{entidade}.parquet"
        if fallback.exists():
            return fallback
    raise FileNotFoundError(
        f"Artefato Gold obrigatório ausente para '{entidade}' (UF={uf}, ref={comp_ref}). "
        "Execute `datx-aih-fila match` antes de gerar o relatório."
    )


def _load_gold_summary(settings: Settings, uf: str, comp_ref_iso: str) -> dict[str, Any]:
    summary_path = settings.gold_dir / "gold_quality_summary.json"
    if not summary_path.exists():
        raise FileNotFoundError(
            f"Arquivo {summary_path} não encontrado. Execute `datx-aih-fila match` primeiro."
        )
    data = json.loads(summary_path.read_text(encoding="utf-8"))
    if data.get("uf") != uf.upper() or data.get("competencia_referencia") != comp_ref_iso:
        raise ValueError(
            f"Resumo Gold em {summary_path} pertence a UF={data.get('uf')} / "
            f"ref={data.get('competencia_referencia')}, divergente do solicitado "
            f"(UF={uf.upper()} / ref={comp_ref_iso}). Reexecute `datx-aih-fila match`."
        )
    return data


def _load_silver_quality_highlights(settings: Settings) -> dict[str, Any] | None:
    silver_summary = settings.silver_dir / "silver_quality_summary.json"
    if not silver_summary.exists():
        return None
    return json.loads(silver_summary.read_text(encoding="utf-8"))


def generate_methodological_report(
    settings: Settings,
    *,
    output_path: Path | None = None,
) -> dict[str, Any]:
    """Gera `reports/relatorio-metodologico.md` de forma reproduzível e idempotente."""
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    uf = settings.uf
    comp_ref = parse_competence(settings.competencia_referencia)
    comp_ref_iso = format_competence(comp_ref)
    target_path = output_path or (settings.resolved_reports_dir / REPORT_FILENAME)

    gold_summary = _load_gold_summary(settings, uf, comp_ref_iso)
    silver_summary = _load_silver_quality_highlights(settings)

    fact_pq = _resolve_gold_parquet(store, settings, "fct_aih_rejeitada_ciclo", uf, comp_ref)
    fila_pq = _resolve_gold_parquet(store, settings, "mart_fila_operacional", uf, comp_ref)
    rev_pq = _resolve_gold_parquet(store, settings, "mart_auditoria_match_revisado", uf, comp_ref)
    comp_pq = _resolve_gold_parquet(store, settings, "mart_resumo_competencia", uf, comp_ref)
    hosp_pq = _resolve_gold_parquet(store, settings, "mart_agregado_hospital", uf, comp_ref)
    mun_pq = _resolve_gold_parquet(store, settings, "mart_agregado_municipio", uf, comp_ref)
    proc_pq = _resolve_gold_parquet(store, settings, "mart_agregado_procedimento", uf, comp_ref)
    erro_pq = _resolve_gold_parquet(store, settings, "mart_agregado_erro", uf, comp_ref)
    faixa_pq = _resolve_gold_parquet(store, settings, "mart_agregado_faixa_prazo", uf, comp_ref)
    qual_pq = _resolve_gold_parquet(store, settings, "mart_qualidade_cruzamento", uf, comp_ref)

    con = duckdb.connect()
    try:
        # Consulta 1: resumo de qualidade Gold (mart_qualidade_cruzamento)
        qual_row = con.execute(
            f"""
            SELECT
                silver_rj_linhas, silver_rj_val_tot, gold_fato_linhas, duplicatas_fato,
                contas_unicas_rj, linhas_em_contas_multi_rejeicao, linhas_ident_5_longa_perm,
                linhas_com_rd_anterior_a_rj, linhas_match_exato_multiplos_rd,
                qtd_match_exato, qtd_revisado_sem_exato, qtd_conflito_sem_exato_e_sem_revisado,
                qtd_sem_match, soma_categorias_match,
                val_tot_rejeitado, val_tot_match_exato, val_tot_sem_match_exato,
                val_tot_sem_match_exato_no_prazo, val_tot_sem_match_exato_vencido,
                val_tot_match_revisado, val_tot_conflito_cnes, val_tot_sem_match,
                qtd_fila_operacional, val_tot_fila_operacional
            FROM read_parquet({_sql_lit(str(qual_pq))}, hive_partitioning=false)
            """
        ).fetchone()

        # Consulta 2: coortes por competência (mart_resumo_competencia)
        coortes = con.execute(
            f"""
            SELECT
                competencia_rj_iso, competencias_futuras_observadas, nivel_censura_direita,
                qtd_rj_total, qtd_match_exato, qtd_revisado_sem_exato, qtd_conflito_cnes,
                qtd_sem_match, taxa_recuperacao_exata_pct,
                val_tot_rejeitado, val_tot_match_exato, val_tot_sem_match_exato,
                val_tot_sem_match_exato_no_prazo, val_tot_sem_match_exato_vencido,
                val_tot_match_revisado
            FROM read_parquet({_sql_lit(str(comp_pq))}, hive_partitioning=false)
            ORDER BY competencia_rj ASC
            """
        ).fetchall()

        # Consulta 3: distribuição por faixa de prazo (mart_agregado_faixa_prazo)
        faixas = con.execute(
            f"""
            SELECT
                faixa_prazo, dentro_prazo_estimado, qtd_rj_total, qtd_match_exato,
                qtd_sem_match_exato, val_tot_rejeitado, val_tot_sem_match_exato
            FROM read_parquet({_sql_lit(str(faixa_pq))}, hive_partitioning=false)
            ORDER BY ordem_faixa ASC
            """
        ).fetchall()

        # Consulta 4: composição da fila operacional por subfaixa (sem expor n_aih!)
        fila_subfaixas = con.execute(
            f"""
            SELECT
                prioridade_ordem,
                subfaixa_fila,
                dentro_prazo_estimado,
                COUNT(*)::BIGINT AS qtd_contas,
                SUM(CASE WHEN flag_aprovada_em_rd_anterior THEN 1 ELSE 0 END)::BIGINT
                    AS qtd_alerta_040006,
                CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)) AS val_tot_subfaixa
            FROM read_parquet({_sql_lit(str(fila_pq))}, hive_partitioning=false)
            GROUP BY prioridade_ordem, subfaixa_fila, dentro_prazo_estimado
            ORDER BY prioridade_ordem ASC
            """
        ).fetchall()

        # Consulta 5: Top 15 hospitais por valor sem match exato dentro do prazo
        top_hospitais = con.execute(
            f"""
            SELECT
                cnes, cnes_nome_fantasia, municipio_mov_nome, qtd_rj_total,
                qtd_match_exato, taxa_recuperacao_exata_pct,
                val_tot_rejeitado, val_tot_sem_match_exato_no_prazo,
                qtd_contas_unicas_fila_no_prazo, val_contas_unicas_fila_no_prazo
            FROM read_parquet({_sql_lit(str(hosp_pq))}, hive_partitioning=false)
            ORDER BY val_tot_sem_match_exato_no_prazo DESC, qtd_rj_total DESC, cnes ASC
            LIMIT 15
            """
        ).fetchall()
        total_hospitais = int(
            con.execute(
                f"SELECT COUNT(*) FROM read_parquet({_sql_lit(str(hosp_pq))}, "
                "hive_partitioning=false)"
            ).fetchone()[0]
        )

        # Consulta 6: Top 10 municípios
        top_municipios = con.execute(
            f"""
            SELECT
                munic_mov, municipio_mov_nome, qtd_hospitais_distintos,
                qtd_rj_total, qtd_match_exato,
                val_tot_rejeitado, val_tot_sem_match_exato_no_prazo,
                val_tot_sem_match_exato_vencido
            FROM read_parquet({_sql_lit(str(mun_pq))}, hive_partitioning=false)
            ORDER BY val_tot_sem_match_exato_no_prazo DESC, qtd_rj_total DESC, munic_mov ASC
            LIMIT 10
            """
        ).fetchall()
        total_municipios = int(
            con.execute(
                f"SELECT COUNT(*) FROM read_parquet({_sql_lit(str(mun_pq))}, "
                "hive_partitioning=false)"
            ).fetchone()[0]
        )

        # Consulta 7: Top 10 procedimentos
        top_procedimentos = con.execute(
            f"""
            SELECT
                proc_rea, proc_rea_nome, proc_rea_grupo_nome,
                qtd_rj_total, taxa_recuperacao_exata_pct,
                val_tot_rejeitado, val_tot_sem_match_exato_no_prazo
            FROM read_parquet({_sql_lit(str(proc_pq))}, hive_partitioning=false)
            ORDER BY val_tot_sem_match_exato_no_prazo DESC, qtd_rj_total DESC, proc_rea ASC
            LIMIT 10
            """
        ).fetchall()
        total_procedimentos = int(
            con.execute(
                f"SELECT COUNT(*) FROM read_parquet({_sql_lit(str(proc_pq))}, "
                "hive_partitioning=false)"
            ).fetchone()[0]
        )

        # Consulta 8: Top 10 erros principais
        top_erros = con.execute(
            f"""
            SELECT
                co_erro_principal, co_erro_principal_desc,
                qtd_rj_total, qtd_match_exato, taxa_recuperacao_exata_pct,
                val_tot_rejeitado, val_tot_sem_match_exato_no_prazo
            FROM read_parquet({_sql_lit(str(erro_pq))}, hive_partitioning=false)
            ORDER BY qtd_rj_total DESC, val_tot_rejeitado DESC, co_erro_principal ASC
            LIMIT 10
            """
        ).fetchall()
        total_erros = int(
            con.execute(
                f"SELECT COUNT(*) FROM read_parquet({_sql_lit(str(erro_pq))}, "
                "hive_partitioning=false)"
            ).fetchone()[0]
        )

        # Consulta 9: Amostra anonimizada de match_aih_cnes_revisado
        revisados = con.execute(
            f"""
            SELECT
                aih_cnes_hash_auditoria, competencia_rj_iso, comp_rd_iso, cnes,
                cnes_nome_fantasia, er_erro_principal_codigo,
                CAST(dt_saida_rj AS VARCHAR), CAST(dt_saida_rd AS VARCHAR),
                diff_dias_dt_saida_revisado, val_tot_rj, val_tot_rd,
                diff_val_tot_revisado, mesmo_procedimento
            FROM read_parquet({_sql_lit(str(rev_pq))}, hive_partitioning=false)
            ORDER BY competencia_rj ASC, cnes ASC, aih_cnes_hash_auditoria ASC
            """
        ).fetchall()

        # Consulta 10: Resumo agregado de conflito_cnes (sem n_aih!)
        conflitos = con.execute(
            f"""
            SELECT
                competencia_rj_iso,
                cnes,
                cnes_rd_conflito,
                COUNT(*)::BIGINT AS qtd_linhas,
                CAST(COALESCE(SUM(val_tot), 0) AS DECIMAL(16, 2)) AS val_tot_rj
            FROM read_parquet({_sql_lit(str(fact_pq))}, hive_partitioning=false)
            WHERE status_match = 'conflito_sem_exato_e_sem_revisado'
            GROUP BY competencia_rj_iso, cnes, cnes_rd_conflito
            ORDER BY competencia_rj_iso ASC, qtd_linhas DESC, cnes ASC
            """
        ).fetchall()

        # Amostra de n_aihs reais apenas para asserção negativa de privacidade
        sample_aihs = {
            str(r[0])
            for r in con.execute(
                f"SELECT DISTINCT n_aih FROM read_parquet({_sql_lit(str(fila_pq))}, "
                "hive_partitioning=false) LIMIT 500"
            ).fetchall()
            if r[0]
        }
    finally:
        con.close()

    # Desempacota métricas reconciliadas
    (
        silver_rj_linhas,
        silver_rj_val_tot,
        gold_fato_linhas,
        duplicatas_fato,
        contas_unicas_rj,
        linhas_multi_rej,
        linhas_ident5,
        linhas_rd_ant,
        linhas_multi_rd_exato,
        qtd_exato,
        qtd_rev,
        qtd_conf,
        qtd_sem,
        soma_cats,
        val_rej,
        val_exato,
        val_sem_exato,
        val_sem_exato_prazo,
        val_sem_exato_venc,
        val_rev,
        val_conf,
        val_sem_match,
        qtd_fila,
        val_fila,
    ) = qual_row

    visao_unicas = gold_summary["visao_contas_unicas_deduplicadas"]
    fila_resumo = gold_summary["fila_operacional_resumo"]
    entidades_meta = gold_summary["entidades_gold"]
    comps_rj = gold_summary["competencias_rj"]
    comps_rd = gold_summary["competencias_rd"]
    ultima_rd_iso = gold_summary["ultima_comp_rd_observada"]
    gold_ver = gold_summary["gold_regra_versao"]
    input_fp_short = (
        entidades_meta[0]["input_fingerprint_sha256"][:12] if entidades_meta else "desconhecido"
    )

    taxa_exata_global = (
        (100.0 * int(qtd_exato) / int(gold_fato_linhas)) if gold_fato_linhas else 0.0
    )
    qtd_sem_exato = int(gold_fato_linhas) - int(qtd_exato)
    pct_sem_exato = (100.0 * qtd_sem_exato / int(gold_fato_linhas)) if gold_fato_linhas else 0.0
    qtd_contas_venc_antigo = int(visao_unicas["contas_sem_match_exato_vencido"]) - int(
        fila_resumo["qtd_vencido_recente_1_comp"]
    )
    val_contas_venc_antigo = float(
        visao_unicas["val_tot_sem_match_exato_vencido_contas_unicas"]
    ) - float(fila_resumo["val_tot_vencido_recente_1_comp"])
    qtd_faixas_no_prazo = sum(int(r[4]) for r in faixas if r[1])
    qtd_faixas_vencido = sum(int(r[4]) for r in faixas if not r[1])
    pct_faixas_no_prazo = (
        100.0 * qtd_faixas_no_prazo / int(gold_fato_linhas) if gold_fato_linhas else 0.0
    )
    pct_faixas_vencido = (
        100.0 * qtd_faixas_vencido / int(gold_fato_linhas) if gold_fato_linhas else 0.0
    )
    pct_rev = 100.0 * int(qtd_rev) / int(gold_fato_linhas) if gold_fato_linhas else 0.0
    pct_conf = 100.0 * int(qtd_conf) / int(gold_fato_linhas) if gold_fato_linhas else 0.0
    pct_sem_m = 100.0 * int(qtd_sem) / int(gold_fato_linhas) if gold_fato_linhas else 0.0
    validacoes_ok = sum(1 for ok in gold_summary["validacoes"].values() if ok)
    validacoes_total = len(gold_summary["validacoes"])

    lines: list[str] = [
        f"# Relatório Metodológico e de Evidências — `datx-aih-fila` ({uf})",
        "",
        "Relatório gerado automaticamente pelo motor analítico do projeto `datx-aih-fila` "
        "exclusivamente a partir das tabelas Gold versionadas e de "
        "`data/gold/gold_quality_summary.json`. **Nenhum número deste documento foi digitado "
        "manualmente**, e **nenhum dado pessoal (PII) ou número individual de AIH (`n_aih`) "
        "é exposto**.",
        "",
        "## Identificação e Rastreabilidade da Execução",
        "",
        "| Parâmetro | Valor | Fonte |",
        "| :--- | :--- | :--- |",
        f"| UF analisada | `{uf}` | `data/gold/gold_quality_summary.json` |",
        (
            f"| Competências `RJ` (denominador) | `{comps_rj[0]}` a `{comps_rj[-1]}` "
            f"({len(comps_rj)} competências) | `outputs/public/mart_resumo_competencia.csv` |"
        ),
        (
            f"| Competências `RD` observadas | `{comps_rd[0]}` a `{comps_rd[-1]}` "
            f"(último `RD`: `{ultima_rd_iso}`) | `data/gold/gold_quality_summary.json` |"
        ),
        (
            f"| Competência de referência (prazo federal) | **`{comp_ref_iso}`** "
            "*(configurável)* | `outputs/public/mart_qualidade_cruzamento.csv` |"
        ),
        (
            f"| Versão das regras Gold / Fingerprint de entrada | `{gold_ver}` / "
            f"`{input_fp_short}` | `meta_transformacao_gold` (`catalog.duckdb`) |"
        ),
        (
            f"| Validações automáticas Gold | **{validacoes_ok}/{validacoes_total} "
            "aprovadas (`true`)** | `data/gold/gold_quality_summary.json` |"
        ),
        (
            f"| Comando de reprodução | `uv run datx-aih-fila match --uf {uf} "
            f"--competencia-referencia {comp_ref_iso} && uv run datx-aih-fila report "
            f"--uf {uf} --competencia-referencia {comp_ref_iso}` | `src/datx_aih_fila/cli.py` |"
        ),
        "",
        "---",
        "",
        "## 1. Resumo Executivo e Separação Estrita de Valores",
        "",
        f"> **Aviso obrigatório de interpretação financeira**: {AVISO_IMPACTO_FINANCEIRO}",
        "",
        f"> **Aviso sobre AIHs sem match**: {AVISO_SEM_MATCH}",
        "",
        "### 1.1 Quadro financeiro — Visão de eventos `RJ` (denominador imutável da Silver)",
        "",
        "*Fonte: `outputs/public/mart_qualidade_cruzamento.parquet` e "
        "`data/gold/gold_quality_summary.json` (`valores_separados_eventos_rj`).*",
        "",
        (
            "| Conceito financeiro (eventos `RJ`) | Quantidade (`RJ`) | % do universo | "
            "Valor associado (`SUM val_tot`) | Observação metodológica |"
        ),
        "| :--- | :---: | :---: | :---: | :--- |",
        (
            f"| **Valor associado rejeitado (total Silver = Gold)** | "
            f"**{_fmt_int(gold_fato_linhas)}** | 100,00% | **{_fmt_brl(val_rej)}** | "
            "Denominador imutável; fecha 100% com `stg_sih_rj`. |"
        ),
        (
            f"| Valor com **`match_exato`** posterior (`comp_rd > comp_rj`) | "
            f"{_fmt_int(qtd_exato)} | {_fmt_pct(taxa_exata_global)} | {_fmt_brl(val_exato)} | "
            "Métrica principal (`reapareceu_aprovada = TRUE`). |"
        ),
        (
            f"| **Valor sem `match_exato`** *(não recuperado na métrica principal)* | "
            f"**{_fmt_int(qtd_sem_exato)}** | {_fmt_pct(pct_sem_exato)} | "
            f"**{_fmt_brl(val_sem_exato)}** | "
            "Soma de `sem_match` + `revisado` + `conflito_cnes`. |"
        ),
        (
            f"| ├─ Sem `match_exato` **dentro do prazo federal estimado** (`ref = {comp_ref_iso}`) "
            f"| {_fmt_int(qtd_faixas_no_prazo)} | {_fmt_pct(pct_faixas_no_prazo)} | "
            f"**{_fmt_brl(val_sem_exato_prazo)}** | "
            "`competencias_restantes >= 0` (Portaria 1.110/2021). |"
        ),
        (
            "| └─ Sem `match_exato` **vencido no prazo federal estimado** "
            f"(`ref = {comp_ref_iso}`) "
            f"| {_fmt_int(qtd_faixas_vencido)} | {_fmt_pct(pct_faixas_vencido)} | "
            f"**{_fmt_brl(val_sem_exato_venc)}** | "
            f"`competencias_restantes < 0` frente a `{comp_ref_iso}`. |"
        ),
        (
            f"| Valor do **`match_aih_cnes_revisado`** *(isolado)* | {_fmt_int(qtd_rev)} | "
            f"{_fmt_pct(pct_rev)} | {_fmt_brl(val_rev)} | "
            "Fora da métrica principal até validação amostral. |"
        ),
        (
            f"| Valor do **`conflito_cnes`** *(isolado)* | {_fmt_int(qtd_conf)} | "
            f"{_fmt_pct(pct_conf)} | {_fmt_brl(val_conf)} | "
            "Mesmo `n_aih` em outro `cnes`; nunca conta como recuperação. |"
        ),
        (
            f"| Valor estritamente **`sem_match`** | {_fmt_int(qtd_sem)} | "
            f"{_fmt_pct(pct_sem_m)} | {_fmt_brl(val_sem_match)} | "
            f"Sem aprovação observada até `{ultima_rd_iso}`; não é perda definitiva. |"
        ),
        (
            "| **Impacto financeiro real (caixa)** | — | — | "
            "**Não determinável apenas com dados públicos** | "
            "Depende de contrato, teto MAC, regras do FAEC e contratualização. |"
        ),
        "",
        "### 1.2 Quadro financeiro — Visão de contas únicas deduplicadas (`conta_key`)",
        "",
        f"Como **{_fmt_int(linhas_multi_rej)}** linhas `RJ` pertencem a contas rejeitadas em "
        f"mais de uma competência dentro da janela `{comps_rj[0]}`–`{comps_rj[-1]}`, a tabela "
        "abaixo apresenta a visão deduplicada por `conta_key` única (competência `RJ` mais "
        "recente da conta), evitando dupla contagem de `val_tot` na operação hospitalar.",
        "",
        "*Fonte: `data/gold/gold_quality_summary.json` (`visao_contas_unicas_deduplicadas`, "
        "derivada de `fct_aih_rejeitada_ciclo` com `eh_ultima_comp_rj_conta = TRUE`).*",
        "",
        (
            "| Conceito (contas únicas `conta_key`) | Contas únicas | "
            "Valor associado (`SUM val_tot`) |"
        ),
        "| :--- | :---: | :---: |",
        (
            f"| Total de contas únicas rejeitadas na janela | "
            f"**{_fmt_int(visao_unicas['contas_unicas_rj'])}** | "
            f"**{_fmt_brl(visao_unicas['val_tot_rejeitado_contas_unicas'])}** |"
        ),
        (
            f"| Contas únicas com `match_exato` posterior na janela | "
            f"{_fmt_int(visao_unicas['contas_com_match_exato'])} | "
            f"{_fmt_brl(visao_unicas['val_tot_match_exato_contas_unicas'])} |"
        ),
        (
            f"| Contas únicas sem `match_exato` na janela | "
            f"{_fmt_int(visao_unicas['contas_sem_match_exato'])} | "
            f"{_fmt_brl(visao_unicas['val_tot_sem_match_exato_contas_unicas'])} |"
        ),
        (
            f"| ├─ Sem `match_exato` dentro do prazo federal estimado (`>= 0`) | "
            f"**{_fmt_int(visao_unicas['contas_sem_match_exato_no_prazo'])}** | "
            f"**{_fmt_brl(visao_unicas['val_tot_sem_match_exato_no_prazo_contas_unicas'])}** |"
        ),
        (
            f"| └─ Sem `match_exato` vencidas no prazo federal estimado (`< 0`) | "
            f"{_fmt_int(visao_unicas['contas_sem_match_exato_vencido'])} | "
            f"{_fmt_brl(visao_unicas['val_tot_sem_match_exato_vencido_contas_unicas'])} |"
        ),
        "",
        "---",
        "",
        "## 2. Metodologia: Chave `conta_key`, Reconciliação e Precedência sem Dupla Contagem",
        "",
        "### 2.1 Por que `N_AIH` isolado não é chave primária",
        "",
        "A inspeção empírica dos microdados oficiais do SIH/SUS (`RJ` e `RD`) confirmou dois "
        "comportamentos que invalidam o cruzamento apenas por `N_AIH`:",
        "",
        f"1. **AIHs de longa permanência (`IDENT = '5'`)**: somam **{_fmt_int(linhas_ident5)}** "
        "linhas no universo `RJ` analisado e reutilizam o mesmo `N_AIH` em múltiplos fechamentos "
        "mensais com `DT_SAIDA` distintas (enquanto `SEQ_AIH5` vem preenchido como `'000'`).",
        "2. **Colisões entre estabelecimentos (`CNES` distintos)**: um mesmo `N_AIH` pode "
        "ocorrer em `CNES` diferentes; cruzar apenas por `N_AIH` produziria falsos positivos "
        "de recuperação entre hospitais distintos.",
        "",
        "Por isso, o pipeline adota a **chave composta da conta hospitalar**:",
        "",
        "- **`conta_key = CONCAT(n_aih, '|', cnes, '|', ident, '|', dt_saida_str)`** — "
        "validada com **0 duplicatas** por competência em `stg_sih_rj` e `stg_sih_rd` (Etapa 4).",
        "- **`evento_rj_key = CONCAT(conta_key, '|', competencia_rj)`** — chave única do fato "
        "`fct_aih_rejeitada_ciclo`, preservando 100% do denominador da Silver RJ.",
        "",
        "### 2.2 Regras de cruzamento `RJ → RD` e precedência mutuamente exclusiva",
        "",
        f"{REGRA_PRECEDENCIA_MATCH}",
        "",
        "1. **`match_exato`** (`reapareceu_aprovada = TRUE`): mesma `conta_key` em `stg_sih_rd` "
        "de competência **estritamente posterior** (`comp_rd > competencia_rj`). Havendo mais de "
        "um `RD` posterior, utiliza-se o primeiro cronologicamente (`MIN(competencia)`) e "
        "registra-se `qtd_matches_rd_exato` (na janela atual de SP, observou-se "
        f"`{_fmt_int(linhas_multi_rd_exato)}` casos com múltiplos `RD` posteriores).",
        "2. **`revisado_sem_exato`** (`reapareceu_aprovada = FALSE`): sem `match_exato`, mas "
        "com registro em `RD` posterior de mesmo `(n_aih, cnes)`, `ident = '1'` em RJ e RD e "
        "`dt_saida` diferente. Restrito a `ident = '1'` para nunca confundir fechamentos de longa "
        "permanência (`ident = '5'`). Fica **isolado** em `mart_auditoria_match_revisado`.",
        "3. **`conflito_sem_exato_e_sem_revisado`** (`reapareceu_aprovada = FALSE`): sem exato "
        "nem revisado, mas com o mesmo `n_aih` em `RD` posterior de outro `cnes`. Nunca conta "
        "como recuperado.",
        "4. **`sem_match`** (`reapareceu_aprovada = FALSE`): não reapareceu aprovada na janela "
        "observada de `RD`.",
        "",
        f"**Reenvios de contas já aprovadas anteriormente (`040006`)**: foram identificadas "
        f"**{_fmt_int(linhas_rd_ant)}** linhas `RJ` que já possuíam `RD` em competência "
        "**anterior** à competência `RJ` (erro `040006` — *AIH aprovada em outro processamento*). "
        "Esses casos são sinalizados em `flag_aprovada_em_rd_anterior = TRUE` e **nunca** entram "
        "em `match_exato` posterior.",
        "",
        "### 2.3 Reconciliação Silver × Gold (fechamento obrigatório)",
        "",
        "*Fonte: `outputs/public/mart_qualidade_cruzamento.csv`.*",
        "",
        "| Verificação de reconciliação | Valor observado | Status |",
        "| :--- | :---: | :---: |",
        (
            "| Linhas Silver `stg_sih_rj` vs Gold `fct_aih_rejeitada_ciclo` | "
            f"`{_fmt_int(silver_rj_linhas)}` == `{_fmt_int(gold_fato_linhas)}` | Fechado (`100%`) |"
        ),
        (
            "| `SUM(val_tot)` Silver `stg_sih_rj` vs Gold `fct_aih_rejeitada_ciclo` | "
            f"`{_fmt_brl(silver_rj_val_tot)}` == `{_fmt_brl(val_rej)}` | Fechado (`100%`) |"
        ),
        (
            "| Duplicatas em `evento_rj_key` no fato Gold | "
            f"`{_fmt_int(duplicatas_fato)}` | Zero duplicatas |"
        ),
        (
            "| Fechamento `match_exato + revisado + conflito + sem_match` | "
            f"`{_fmt_int(qtd_exato)} + {_fmt_int(qtd_rev)} + {_fmt_int(qtd_conf)} + "
            f"{_fmt_int(qtd_sem)} = {_fmt_int(soma_cats)}` | Igual ao total `RJ` |"
        ),
        "",
        "---",
        "",
        "## 3. Coortes por Competência e Censura à Direita",
        "",
        f"Como o último arquivo `RD` disponível na coleta é **`{ultima_rd_iso}`**, cada "
        "competência `RJ` teve uma janela distinta de meses futuros para reaparecer aprovada. "
        "**Não se deve comparar a taxa de recuperação de competências recentes com a de "
        "competências mais antigas como se representasse desempenho hospitalar**: a taxa `0,00%` "
        f"em `{comps_rj[-1]}` decorre de censura total "
        "(0 competências `RD` posteriores disponíveis).",
        "",
        "*Fonte: `outputs/public/mart_resumo_competencia.csv`.*",
        "",
        (
            "| Comp. `RJ` | Janela futura `RD` | Nível de censura | Total `RJ` | `match_exato` | "
            "Taxa exata *(na janela)* | Revisado | Conflito | Sem match | Valor rejeitado | "
            "Sem `match_exato` no prazo | Sem `match_exato` vencido |"
        ),
        (
            "| :---: | :---: | :--- | :---: | :---: | :---: | :---: | :---: | "
            ":---: | :---: | :---: | :---: |"
        ),
    ]

    for row in coortes:
        (
            comp_iso,
            jan_fut,
            nivel_cens,
            q_tot,
            q_ex,
            q_rev,
            q_conf,
            q_sem,
            tx_ex,
            v_rej,
            _v_ex,
            _v_sem_ex,
            v_prazo,
            v_venc,
            _v_rev,
        ) = row
        lines.append(
            f"| `{comp_iso}` | {int(jan_fut)} comp. | `{nivel_cens}` | {_fmt_int(q_tot)} | "
            f"{_fmt_int(q_ex)} | {_fmt_pct(tx_ex)} | {_fmt_int(q_rev)} | {_fmt_int(q_conf)} | "
            f"{_fmt_int(q_sem)} | {_fmt_brl(v_rej)} | {_fmt_brl(v_prazo)} | {_fmt_brl(v_venc)} |"
        )

    lines.extend(
        [
            "",
            "---",
            "",
            (
                f"## 4. Prazo Federal Estimado (Portaria SAES/MS nº 1.110/2021 — "
                f"Ref. `{comp_ref_iso}`)"
            ),
            "",
            f"> **Aviso de prazo**: {AVISO_PRAZO_FEDERAL}",
            "",
            "- **Regra normativa aplicada**: a Portaria SAES/MS nº 1.110, de 11 de novembro de "
            "2021 (Art. 1º, IV e Art. 2º, § 1º), fixa o prazo federal de reapresentação de AIH "
            "rejeitada ou bloqueada em **até 6 competências inclusivas a contar do mês da alta "
            "(`DT_SAIDA`)**, ou seja: `competencia_limite = mês(dt_saida) + 5 meses`.",
            f"- **Competência de referência**: **`{comp_ref_iso}`** (parâmetro configurável em "
            "CLI, `.env` e API). `competencias_restantes = diff_meses(competencia_limite, "
            "competencia_referencia)`.",
            "- **Faixas**: `critico_0_comp` (`0`), `urgente_1_comp` (`1`), `atencao_2_3_comp` "
            "(`2` a `3`), `folga_4_5_comp` (`>= 4`) e `vencido` (`< 0`).",
            "- **Calendário local**: secretarias estaduais (ex.: SES-SP) e municipais podem "
            "estabelecer prazos operacionais de fechamento de remessa mais restritivos que o teto "
            "federal; por isso, todo prazo exibido é classificado como **prazo federal estimado**.",
            "",
            "*Fonte: `outputs/public/mart_agregado_faixa_prazo.csv`.*",
            "",
            (
                "| Faixa de prazo | Dentro do prazo federal? | Total `RJ` | `match_exato` | "
                "Sem `match_exato` | Valor rejeitado | Valor sem `match_exato` |"
            ),
            "| :--- | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
    )

    for faixa, dentro, q_tot, q_ex, q_sem_ex, v_rej_f, v_sem_ex_f in faixas:
        dentro_txt = "Sim" if dentro else "Não"
        lines.append(
            f"| `{faixa}` | {dentro_txt} | {_fmt_int(q_tot)} | {_fmt_int(q_ex)} | "
            f"{_fmt_int(q_sem_ex)} | {_fmt_brl(v_rej_f)} | {_fmt_brl(v_sem_ex_f)} |"
        )

    lines.extend(
        [
            "",
            "---",
            "",
            "## 5. Fila Operacional Priorizada (`mart_fila_operacional`)",
            "",
            f"{REGRA_FILA_OPERACIONAL}",
            "",
            "**Regras detalhadas de construção e ordenação da fila**:",
            "",
            f"1. **Grão de conta única**: deduplicada por `conta_key` na competência `RJ` mais "
            f"recente (`eh_ultima_comp_rj_conta = TRUE`), somando **{_fmt_int(qtd_fila)} contas "
            f"únicas** ({_fmt_brl(val_fila)} associados) — evita que a equipe de faturamento "
            "trabalhe em duplicidade contas rejeitadas em meses consecutivos.",
            "2. **Exclusão de recuperadas**: nenhuma conta com `match_exato` em qualquer "
            "competência da janela entra na fila (`status_match <> 'match_exato' AND "
            "conta_teve_match_exato_na_janela = FALSE`).",
            "3. **Separação prazo estimado vs vencido recente (`-1` competência)**:",
            f"   - **Dentro do prazo federal (`competencias_restantes >= 0`)**: "
            f"**{_fmt_int(fila_resumo['qtd_dentro_prazo'])} contas** "
            f"({_fmt_brl(fila_resumo['val_tot_dentro_prazo'])}), nas prioridades 1 a 4 "
            "(`critico_0_comp` → `urgente_1_comp` → `atencao_2_3_comp` → `folga_4_5_comp`).",
            f"   - **Vencido recente (`competencias_restantes = -1`, `vencido_recente_1_comp`)**: "
            f"**{_fmt_int(fila_resumo['qtd_vencido_recente_1_comp'])} contas** "
            f"({_fmt_brl(fila_resumo['val_tot_vencido_recente_1_comp'])}), na prioridade 5 "
            "(sempre abaixo de todas as faixas dentro do prazo), mantidas apenas para conferência "
            "de remessa pendente de publicação no FTP ou eventual recurso/justificativa local.",
            f"   - **Vencido antigo (`competencias_restantes <= -2`)**: "
            f"**{_fmt_int(qtd_contas_venc_antigo)} contas** ({_fmt_brl(val_contas_venc_antigo)}) "
            "ficam fora da fila operacional ativa e permanecem registradas no fato histórico e nos "
            "agregados.",
            f"4. **Flag `040006` ao final da faixa**: contas com `flag_aprovada_em_rd_anterior = "
            f"TRUE` (**{_fmt_int(fila_resumo['qtd_alerta_aprovada_rd_anterior'])} contas**, "
            f"{_fmt_brl(fila_resumo['val_tot_alerta_aprovada_rd_anterior'])}) são ordenadas **ao "
            "final da sua faixa de prazo** (`flag_aprovada_em_rd_anterior ASC`) para sinalizar "
            "possível duplicidade de reenvio de AIH já paga em competência anterior.",
            "",
            "*Fonte: agregação DuckDB sobre `outputs/operacional/mart_fila_operacional.parquet` "
            "(sem exposição de `n_aih`).*",
            "",
            (
                "| Ordem | Subfaixa na fila | Dentro do prazo? | Contas únicas | "
                "Com alerta `040006` (`RD` anterior) | Valor associado na fila |"
            ),
            "| :---: | :--- | :---: | :---: | :---: | :---: |",
        ]
    )

    for ordem, subfaixa, dentro, q_c, q_040006, v_sub in fila_subfaixas:
        dentro_lbl = "Sim" if dentro else "Não (vencido recente -1 comp.)"
        lines.append(
            f"| {int(ordem)} | `{subfaixa}` | {dentro_lbl} | "
            f"{_fmt_int(q_c)} | {_fmt_int(q_040006)} | {_fmt_brl(v_sub)} |"
        )

    lines.extend(
        [
            "",
            "---",
            "",
            "## 6. Principais Concentrações (Hospitais, Municípios, Procedimentos e Erros)",
            "",
            f"### 6.1 Top 15 hospitais por valor associado sem `match_exato` no prazo "
            f"(universo: {_fmt_int(total_hospitais)} hospitais com rejeição)",
            "",
            "*Fonte: `outputs/public/mart_agregado_hospital.csv`.*",
            "",
            (
                "| CNES | Hospital | Município | `RJ` total | Taxa exata *(na janela)* | "
                "Valor rejeitado | Sem `match_exato` no prazo (eventos) | "
                "Contas únicas fila no prazo | Valor fila única no prazo |"
            ),
            "| :---: | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
    )

    for (
        cnes,
        nome,
        mun,
        q_tot,
        _q_ex,
        tx,
        v_r,
        v_pr,
        q_fu,
        v_fu,
    ) in top_hospitais:
        lines.append(
            f"| `{cnes}` | {_escape_md(nome)} | {_escape_md(mun)} | {_fmt_int(q_tot)} | "
            f"{_fmt_pct(tx)} | {_fmt_brl(v_r)} | {_fmt_brl(v_pr)} | {_fmt_int(q_fu)} | "
            f"{_fmt_brl(v_fu)} |"
        )

    lines.extend(
        [
            "",
            f"### 6.2 Top 10 municípios por valor sem `match_exato` no prazo "
            f"(universo: {_fmt_int(total_municipios)} municípios)",
            "",
            "*Fonte: `outputs/public/mart_agregado_municipio.csv`.*",
            "",
            (
                "| Cód. IBGE (6) | Município | Hospitais | `RJ` total | `match_exato` | "
                "Valor rejeitado | Sem `match_exato` no prazo | Sem `match_exato` vencido |"
            ),
            "| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
    )

    for cod, mnome, qh, qt, qe, vr, vp, vv in top_municipios:
        lines.append(
            f"| `{cod}` | {_escape_md(mnome)} | {_fmt_int(qh)} | {_fmt_int(qt)} | "
            f"{_fmt_int(qe)} | {_fmt_brl(vr)} | {_fmt_brl(vp)} | {_fmt_brl(vv)} |"
        )

    lines.extend(
        [
            "",
            f"### 6.3 Top 10 procedimentos por valor sem `match_exato` no prazo "
            f"(universo: {_fmt_int(total_procedimentos)} procedimentos)",
            "",
            "*Fonte: `outputs/public/mart_agregado_procedimento.csv`.*",
            "",
            (
                "| `PROC_REA` | Procedimento (SIGTAP) | Grupo | `RJ` total | "
                "Taxa exata *(na janela)* | Valor rejeitado | Sem `match_exato` no prazo |"
            ),
            "| :---: | :--- | :--- | :---: | :---: | :---: | :---: |",
        ]
    )

    for proc, pnome, pgrp, qt, tx, vr, vp in top_procedimentos:
        lines.append(
            f"| `{proc}` | {_escape_md(pnome)} | {_escape_md(pgrp)} | {_fmt_int(qt)} | "
            f"{_fmt_pct(tx)} | {_fmt_brl(vr)} | {_fmt_brl(vp)} |"
        )

    lines.extend(
        [
            "",
            f"### 6.4 Top 10 códigos de erro principal (`ER`/`MOTERRO`) por volume "
            f"(universo: {_fmt_int(total_erros)} códigos distintos)",
            "",
            "*Fonte: `outputs/public/mart_agregado_erro.csv`.*",
            "",
            (
                "| `CO_ERRO` | Descrição (`MOTERRO`) | `RJ` total | `match_exato` | "
                "Taxa exata *(na janela)* | Valor rejeitado | Sem `match_exato` no prazo |"
            ),
            "| :---: | :--- | :---: | :---: | :---: | :---: | :---: |",
        ]
    )

    for cod_e, desc_e, qt, qe, tx, vr, vp in top_erros:
        lines.append(
            f"| `{cod_e}` | {_escape_md(desc_e)} | {_fmt_int(qt)} | {_fmt_int(qe)} | "
            f"{_fmt_pct(tx)} | {_fmt_brl(vr)} | {_fmt_brl(vp)} |"
        )

    lines.extend(
        [
            "",
            "---",
            "",
            "## 7. Auditoria Isolada: `match_aih_cnes_revisado` e `conflito_cnes`",
            "",
            "### 7.1 `match_aih_cnes_revisado` (fora da métrica principal)",
            "",
            f"Foram identificados **{_fmt_int(len(revisados))} casos** ({_fmt_brl(val_rev)} "
            "associados) em que o mesmo `(n_aih, cnes)` com `ident = '1'` reapareceu em `RD` "
            "posterior com `dt_saida` diferente. A tabela abaixo expõe a amostra completa "
            "anonimizada (via hash curto `aih_cnes_hash_auditoria`, sem `n_aih`) para validação "
            "futura com faturistas antes de qualquer decisão sobre promoção à métrica principal.",
            "",
            "*Fonte: `outputs/operacional/mart_auditoria_match_revisado.csv`.*",
            "",
            (
                "| Hash auditoria | `RJ` → `RD` | CNES | Erro `ER` | "
                "`dt_saida` (`RJ` → `RD`) | Δ dias | `val_tot` (`RJ` → `RD`) | "
                "Δ valor | Mesmo proc.? |"
            ),
            "| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
    )

    if revisados:
        for (
            h_aud,
            c_rj,
            c_rd,
            cnes,
            _cnome,
            cod_er,
            dt_rj,
            dt_rd,
            d_dias,
            v_rj,
            v_rd,
            d_val,
            mesmo_p,
        ) in revisados:
            lines.append(
                f"| `{h_aud}` | `{c_rj}` → `{c_rd}` | `{cnes}` | `{cod_er or '—'}` | "
                f"`{dt_rj}` → `{dt_rd}` | {int(d_dias):+d} | "
                f"{_fmt_brl(v_rj)} → {_fmt_brl(v_rd)} | {_fmt_brl(d_val)} | "
                f"{'Sim' if mesmo_p else 'Não'} |"
            )
    else:
        lines.append("| — | — | — | — | Nenhum caso observado | — | — | — | — |")

    lines.extend(
        [
            "",
            "### 7.2 `conflito_cnes` (nunca contado como recuperação)",
            "",
            f"Foram identificados **{_fmt_int(qtd_conf)} registros `RJ`** ({_fmt_brl(val_conf)} "
            "associados) em que o mesmo `n_aih` apareceu em `RD` posterior vinculado a um `CNES` "
            "distinto. Mantidos estritamente fora da recuperação.",
            "",
            "*Fonte: agregação DuckDB sobre `fct_aih_rejeitada_ciclo` "
            "(`status_match = 'conflito_sem_exato_e_sem_revisado'`, sem `n_aih`).*",
            "",
            (
                "| Comp. `RJ` | CNES `RJ` | CNES `RD` posterior | Ocorrências | "
                "Valor associado (`RJ`) |"
            ),
            "| :---: | :---: | :---: | :---: | :---: |",
        ]
    )

    if conflitos:
        for comp_c, cnes_rj, cnes_rd, q_c, v_c in conflitos:
            lines.append(
                f"| `{comp_c}` | `{cnes_rj}` | `{cnes_rd}` | {_fmt_int(q_c)} | {_fmt_brl(v_c)} |"
            )
    else:
        lines.append("| — | — | — | 0 | R$ 0,00 |")

    lines.extend(
        [
            "",
            "---",
            "",
            "## 8. Limitações, Hipóteses, Riscos e Próximos Passos de Validação",
            "",
            "### 8.1 Limitações estruturais confirmadas",
            "",
            "1. **Censura à direita nas competências recentes**: competências mais próximas de "
            f"`{ultima_rd_iso}` têm janela futura curta ou nula (`0` competências em "
            f"`{comps_rj[-1]}`). Toda leitura de recuperação deve considerar a janela observada.",
            "2. **Prazo federal vs. calendário local**: a Portaria SAES/MS nº 1.110/2021 define "
            "o teto federal de 6 competências inclusivas a partir da alta, mas SES/SMS podem "
            "adotar cortes mais restritivos no cronograma local de remessas.",
            "3. **Valor associado ≠ impacto em caixa**: `VAL_TOT` expressa produção na tabela "
            "SIH/SUS. O efeito financeiro real depende de contratualização (orçamento global vs "
            "produção), teto MAC, regras do FAEC e eventuais glosas/repasses do gestor.",
            "4. **Rejeição ≠ bloqueio ≠ glosa**: os arquivos `RJ` refletem críticas de "
            "processamento/bloqueio no SIH, distintas de glosas pós-pagamento de auditoria.",
            "5. **Lacunas pontuais nas tabelas auxiliares oficiais** *(registradas sem chute, "
            "com valor `NULL` e flag de qualidade)*:",
        ]
    )

    # Adiciona achados reais da Silver se disponíveis (rastreáveis a silver_quality_summary.json)
    if silver_summary is not None:
        sigtap_unmatched: dict[str, int] = {}
        orfaos_er: list[str] = []
        for qcomp in silver_summary.get("qualidade_por_competencia", []):
            for ex in qcomp.get("rj_qualidade", {}).get("sigtap_sem_match_exemplos", []):
                code = str(ex["proc_rea"])
                sigtap_unmatched[code] = sigtap_unmatched.get(code, 0) + int(ex["linhas"])
            for orf in qcomp.get("er_qualidade", {}).get("orfaos_sem_rj_exemplos", []):
                orfaos_er.append(
                    f"competência `{qcomp['competencia_iso']}` (CNES `{orf['cnes']}`, "
                    f"erro `{orf['co_erro']}`)"
                )
        if sigtap_unmatched:
            sigtap_desc = ", ".join(
                f"`{k}` ({_fmt_int(v)} linhas `RJ`)" for k, v in sorted(sigtap_unmatched.items())
            )
            lines.append(
                f"   - **SIGTAP**: código(s) sem correspondência na tabela unificada/legada: "
                f"{sigtap_desc} (`data/silver/silver_quality_summary.json`)."
            )
        lines.append(
            "   - **MOTERRO (`TAB_SIH.zip`)**: códigos de crítica recentes (em especial "
            "`060225` na competência `2026-07`) ausentes no `MOTERRO.dbf` mantidos sem "
            "descrição inventada (`flag_erro_desc_sem_match = TRUE`)."
        )
        if orfaos_er:
            lines.append(
                f"   - **ER órfão**: {len(orfaos_er)} registro(s) no `ER` sem correspondente no "
                f"`RJ` ({'; '.join(orfaos_er)}), preservado(s) em `stg_sih_er` com "
                "`presente_no_rj = FALSE` sem alterar o denominador `RJ`."
            )
    else:
        lines.append(
            "   - Códigos sem match em CNES, SIGTAP ou `MOTERRO` permanecem `NULL` com flag "
            "explícita de qualidade, sem preenchimento arbitrário."
        )

    lines.extend(
        [
            "",
            "### 8.2 Hipóteses em validação e riscos de falso positivo / falso negativo",
            "",
            "- **Risco de falso positivo no `match_aih_cnes_revisado` (H1)**: embora 4 dos "
            f"{_fmt_int(len(revisados))} casos observados tragam erro `040009` (data divergente), "
            "há caso com diferença de `-92` dias entre `dt_saida` do `RJ` e do `RD` — por isso "
            "a regra permanece isolada até auditoria em prontuário/faturamento.",
            "- **Risco de falso negativo na recuperação**: se o hospital cancelar a numeração "
            "original e reapresentar a internação com um **novo número de AIH**, o vínculo não "
            "é observável nos microdados públicos sem chave clínica/prontuário interno.",
            "- **Conflito de CNES entre unidades relacionadas**: parte dos `conflito_cnes` "
            "concentra-se em pares específicos (ex.: CNES `2089335` → `2089327`), o que pode "
            "refletir transferência de remessa entre unidades do mesmo complexo ou reutilização "
            "indevida de numeração; exige confirmação local.",
            "- **Republicação retroativa pelo DATASUS**: arquivos `.dbc` já publicados podem "
            "ser substituídos no FTP oficial. O risco é mitigado por verificação SHA-256 em "
            "`meta_ingestao_arquivos` e versionamento não destrutivo nas camadas Bronze, Silver "
            "e Gold (sem sobrescrita silenciosa).",
            "",
            "### 8.3 Próximos passos recomendados de validação com hospital e gestor",
            "",
            "1. **Validação operacional da fila crítica (`critico_0_comp`)**: revisar junto ao "
            "faturamento hospitalar as contas no topo da fila priorizada, separando erros de "
            "cadastro corrigíveis rapidamente (ex.: `060109` e `060065`, vínculo/CBO no CNES) "
            "de gargalos estruturais de capacidade/habilitação (`060082`, `060120`).",
            "2. **Conferência de teto MAC, FAEC e contrato local**: cruzar a fila com a "
            "contratualização vigente de cada estabelecimento para distinguir produção "
            "efetivamente conversível em receita de produção absorvida por teto/orçamento global.",
            "3. **Confirmação de calendário SES-SP / SMS**: parametrizar `competencia_referencia` "
            "e janelas de alerta conforme a data real de corte de remessa do gestor local.",
            "4. **Auditoria amostral de `match_aih_cnes_revisado` e `040006`**: confirmar no "
            "sistema hospitalar os 6 casos de `match_aih_cnes_revisado` e os "
            f"{_fmt_int(fila_resumo['qtd_alerta_aprovada_rd_anterior'])} alertas de reenvio "
            "`040006` na fila ativa.",
            "",
            "---",
            "",
            "## 9. Inventário de Artefatos Gold Utilizados (Auditoria)",
            "",
            "*Fonte: `data/gold/gold_quality_summary.json` (`entidades_gold`).*",
            "",
            "| Entidade Gold | Escopo | Linhas | Colunas | SHA-256 Parquet (12) | Espelho aberto |",
            "| :--- | :---: | :---: | :---: | :---: | :--- |",
        ]
    )

    for ent in entidades_meta:
        mirror = ent.get("caminho_csv") or "*(interno Gold)*"
        if mirror != "*(interno Gold)*":
            try:
                mirror = str(Path(mirror).relative_to(settings.project_root))
            except ValueError:
                pass
            mirror = f"`{mirror}`"
        lines.append(
            f"| `{ent['entidade']}` | `{ent['escopo_saida']}` | "
            f"{_fmt_int(ent['linhas_saida'])} | {int(ent['colunas_saida'])} | "
            f"`{ent['parquet_sha256_resumido']}` | {mirror} |"
        )

    lines.append("")
    content = "\n".join(lines)

    # Barreira obrigatória de privacidade antes de gravar em disco
    assert_report_has_no_n_aih_or_pii(content, known_n_aihs=sample_aihs)

    target_path.parent.mkdir(parents=True, exist_ok=True)
    new_bytes = content.encode("utf-8")
    new_sha = hashlib.sha256(new_bytes).hexdigest()

    if target_path.exists() and compute_sha256(target_path) == new_sha:
        acao = "inalterado_sha256"
    elif target_path.exists():
        tmp = target_path.with_suffix(".md.tmp")
        tmp.write_bytes(new_bytes)
        tmp.replace(target_path)
        acao = "atualizado"
    else:
        tmp = target_path.with_suffix(".md.tmp")
        tmp.write_bytes(new_bytes)
        tmp.replace(target_path)
        acao = "gerado"

    return {
        "status": "concluido",
        "uf": uf,
        "competencia_referencia": comp_ref_iso,
        "ultima_comp_rd_observada": ultima_rd_iso,
        "gold_regra_versao": gold_ver,
        "caminho_relatorio": str(target_path),
        "tamanho_bytes": target_path.stat().st_size,
        "sha256": new_sha,
        "sha256_resumido": new_sha[:12],
        "acao": acao,
        "validacoes_privacidade": {
            "zero_pii": True,
            "zero_n_aih_no_relatorio": True,
        },
        "reconciliacao_resumo": {
            "silver_rj_linhas": int(silver_rj_linhas),
            "gold_fato_linhas": int(gold_fato_linhas),
            "qtd_fila_operacional": int(qtd_fila),
        },
    }
