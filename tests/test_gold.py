"""Testes automatizados da Etapa 5 — Camada Gold (ciclo RJ->RD, prazos, fila e agregações)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from datx_aih_fila.competence import compute_reapresentacao_deadline, format_competence
from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256
from datx_aih_fila.pipeline.gold import (
    GoldValidationError,
    assert_no_public_identifiers,
    run_gold_pipeline,
)
from datx_aih_fila.pipeline.silver import assert_no_prohibited_pii


def _make_rj_row(
    *,
    comp: str,
    n_aih: str,
    cnes: str,
    ident: str,
    dt_saida: date,
    val_tot: str,
    proc_rea: str = "0301010072",
    co_erro: str = "060082",
    co_erro_desc: str = "QUANTIDADE DE DIÁRIAS SUPERIOR A CAPACIDADE INSTALADA",
    cnes_nome: str = "HOSPITAL TESTE",
    munic_mov: str = "355030",
    munic_nome: str = "São Paulo",
) -> dict[str, Any]:
    dt_str = dt_saida.strftime("%Y%m%d")
    comp_alta = dt_saida.strftime("%Y%m")
    conta_key = f"{n_aih}|{cnes}|{ident}|{dt_str}"
    return {
        "conta_key": conta_key,
        "uf": "SP",
        "competencia": comp,
        "competencia_iso": format_competence(comp),
        "ano_cmpt": int(comp[:4]),
        "mes_cmpt": int(comp[4:]),
        "n_aih": n_aih,
        "cnes": cnes,
        "cnes_nome_fantasia": cnes_nome,
        "cnes_razao_social": cnes_nome,
        "cnes_esfera_desc": "MUNICIPAL",
        "cnes_fonte": "CNES_ESTABELECIMENTOS",
        "flag_cnes_sem_match": False,
        "cgc_hosp": "00000000000100",
        "cnpj_mant": "00000000000100",
        "ident": ident,
        "seq_aih5": "000",
        "dt_inter": dt_saida,
        "dt_saida": dt_saida,
        "dt_saida_str": dt_str,
        "competencia_alta": comp_alta,
        "proc_solic": proc_rea,
        "proc_rea": proc_rea,
        "proc_rea_nome": "TRATAMENTO CLINICO TESTE",
        "proc_rea_grupo_codigo": "03",
        "proc_rea_grupo_nome": "Procedimentos clínicos",
        "proc_rea_fonte": "SIGTAP_UNIFICADA",
        "flag_proc_sem_match": False,
        "diag_princ": "J189",
        "espec": "03",
        "car_int": "02",
        "cobranca": "12",
        "complex": "02",
        "financ": "06",
        "faec_tp": None,
        "fonte_orc": "01",
        "regct": "0000",
        "nat_jur": "1031",
        "gestao": "1",
        "munic_mov": munic_mov,
        "municipio_mov_nome": munic_nome,
        "flag_municipio_sem_match": False,
        "uf_zi": "355030",
        "dias_perm": 3,
        "qt_diarias": 3,
        "uti_mes_to": 0,
        "uti_int_to": 0,
        "marca_uti": "00",
        "diar_acom": 0,
        "indicador_obito": False,
        "val_tot": Decimal(val_tot),
        "val_sh": Decimal("0.00"),
        "val_sp": Decimal("0.00"),
        "val_uti": Decimal("0.00"),
        "st_situac": "0",
        "st_bloq": "0",
        "st_bloq_desc": "AIH não bloqueada",
        "st_mot_blo": "00",
        "st_mot_blo_desc": None,
        "flag_bloqueio_sem_match": False,
        "er_qtd_erros": 1,
        "er_codigos_erro": co_erro,
        "er_erro_principal_codigo": co_erro,
        "er_erro_principal_desc": co_erro_desc,
        "flag_er_sem_match": False,
        "flag_erro_desc_sem_match": False,
        "gestor_tp": "1",
        "gestor_cod": "00000",
        "gestor_dt": None,
        "sequencia": 1,
        "remessa": f"HM35503001N{comp}.DTS",
        "bronze_parquet_sha256": "abc123",
        "silver_regra_versao": "silver-v1",
    }


def _make_rd_row(
    *,
    comp: str,
    n_aih: str,
    cnes: str,
    ident: str,
    dt_saida: date,
    val_tot: str,
    proc_rea: str = "0301010072",
    cnes_nome: str = "HOSPITAL TESTE",
    sequencia: int = 1,
) -> dict[str, Any]:
    dt_str = dt_saida.strftime("%Y%m%d")
    conta_key = f"{n_aih}|{cnes}|{ident}|{dt_str}"
    return {
        "conta_key": conta_key,
        "uf": "SP",
        "competencia": comp,
        "competencia_iso": format_competence(comp),
        "n_aih": n_aih,
        "cnes": cnes,
        "cnes_nome_fantasia": cnes_nome,
        "ident": ident,
        "dt_saida": dt_saida,
        "dt_saida_str": dt_str,
        "proc_rea": proc_rea,
        "val_tot": Decimal(val_tot),
        "sequencia": sequencia,
        "remessa": f"HE35503001N{comp}.DTS",
    }


def _write_silver_fixture(
    settings: Settings,
    rj_by_comp: dict[str, list[dict[str, Any]]],
    rd_by_comp: dict[str, list[dict[str, Any]]],
) -> MetadataStore:
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    for comp, rows in rj_by_comp.items():
        path = settings.silver_dir / "stg_sih_rj" / "uf=SP" / f"competencia={comp}" / "data.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(rows)
        pq.write_table(table, path)
        sha = compute_sha256(path)
        store.record_silver_transformation(
            entidade="stg_sih_rj",
            uf="SP",
            competencia=comp,
            input_fingerprint_sha256=sha,
            silver_regra_versao="silver-v1",
            caminho_parquet=path,
            tamanho_parquet_bytes=path.stat().st_size,
            parquet_sha256=sha,
            linhas_saida=len(rows),
            colunas_saida=len(table.column_names),
            duplicatas_chave=0,
            duracao_segundos=0.01,
            status="ok",
        )

    for comp, rows in rd_by_comp.items():
        path = settings.silver_dir / "stg_sih_rd" / "uf=SP" / f"competencia={comp}" / "data.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(rows)
        pq.write_table(table, path)
        sha = compute_sha256(path)
        store.record_silver_transformation(
            entidade="stg_sih_rd",
            uf="SP",
            competencia=comp,
            input_fingerprint_sha256=sha,
            silver_regra_versao="silver-v1",
            caminho_parquet=path,
            tamanho_parquet_bytes=path.stat().st_size,
            parquet_sha256=sha,
            linhas_saida=len(rows),
            colunas_saida=len(table.column_names),
            duplicatas_chave=0,
            duracao_segundos=0.01,
            status="ok",
        )

    return store


def _build_synthetic_dataset() -> tuple[
    dict[str, list[dict[str, Any]]],
    dict[str, list[dict[str, Any]]],
]:
    rj_by_comp: dict[str, list[dict[str, Any]]] = {
        "202605": [
            # 1) match_exato com 2 RDs posteriores (202606 e 202608) -> pega 202606, qtd=2
            _make_rj_row(
                comp="202605",
                n_aih="3526000000001",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 5, 10),
                val_tot="1500.00",
            ),
            # 2) precedência: tem match_exato em 202607 E conflito_cnes em 202608 -> match_exato
            _make_rj_row(
                comp="202605",
                n_aih="3526000000002",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 5, 12),
                val_tot="2000.00",
            ),
            # 3) vencido antigo (dt_saida 2026-05 -> limite 2026-10 -> rest=-2 em ref 2026-12):
            #    sem match -> fica no fato, FORA da fila operacional
            _make_rj_row(
                comp="202605",
                n_aih="3526000000003",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 5, 20),
                val_tot="800.00",
            ),
        ],
        "202606": [
            # 4) match_aih_cnes_revisado (ident='1', dt_saida dif, RD posterior 202608):
            #    FORA da métrica principal (reapareceu_aprovada=False); vencido recente (-1) -> fila
            _make_rj_row(
                comp="202606",
                n_aih="3526000000004",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 6, 10),
                val_tot="1000.00",
                co_erro="040009",
                co_erro_desc="AIH REAPRESENTADA C/ DATA DIFERENTE",
            ),
            # 5) ident='5' longa permanência com outro dt_saida em RD 202607 -> NÃO vira revisado!
            _make_rj_row(
                comp="202606",
                n_aih="3526000000005",
                cnes="2077434",
                ident="5",
                dt_saida=date(2026, 6, 30),
                val_tot="3200.00",
            ),
            # 6) conflito_cnes: mesmo n_aih em RD 202608 com outro CNES -> nunca recuperado
            _make_rj_row(
                comp="202606",
                n_aih="3526000000006",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 6, 18),
                val_tot="950.50",
            ),
            # 7) RD na MESMA competência (202606) -> NÃO pode contar como match_exato posterior!
            _make_rj_row(
                comp="202606",
                n_aih="3526000000007",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 6, 20),
                val_tot="400.00",
            ),
        ],
        "202607": [
            # 8) Conta multi-rejeição (202607 e 202608) - crítico 0 comp (ref 2026-12)
            _make_rj_row(
                comp="202607",
                n_aih="3526000000008",
                cnes="2079313",
                ident="1",
                dt_saida=date(2026, 7, 15),
                val_tot="5000.00",
                cnes_nome="HOSPITAL BETA",
            ),
            # 9) RD ANTERIOR à RJ (aprovada em 202605, rejeitada por 040006 em 202607):
            #    NÃO pode contar como match_exato posterior, mas marca flag_aprovada_em_rd_anterior
            _make_rj_row(
                comp="202607",
                n_aih="3526000000009",
                cnes="2079313",
                ident="1",
                dt_saida=date(2026, 7, 5),
                val_tot="600.00",
                co_erro="040006",
                co_erro_desc="AIH APROVADA EM OUTRO PROCESSAMENTO",
                cnes_nome="HOSPITAL BETA",
            ),
        ],
        "202608": [
            # 10) 2ª rejeição da mesma conta 3526000000008 -> 2 linhas no fato, 1 na fila
            _make_rj_row(
                comp="202608",
                n_aih="3526000000008",
                cnes="2079313",
                ident="1",
                dt_saida=date(2026, 7, 15),
                val_tot="5000.00",
                cnes_nome="HOSPITAL BETA",
            ),
        ],
        "202610": [
            # 11) Censura total à direita (0 competências RD futuras após 202610), no prazo (rest=3)
            _make_rj_row(
                comp="202610",
                n_aih="3526000000010",
                cnes="2079313",
                ident="1",
                dt_saida=date(2026, 10, 5),
                val_tot="7500.25",
                cnes_nome="HOSPITAL BETA",
            ),
        ],
    }

    rd_by_comp: dict[str, list[dict[str, Any]]] = {
        "202605": [
            # RD anterior para caso 9 (040006)
            _make_rd_row(
                comp="202605",
                n_aih="3526000000009",
                cnes="2079313",
                ident="1",
                dt_saida=date(2026, 7, 5),
                val_tot="600.00",
            ),
        ],
        "202606": [
            # 1º RD posterior para caso 1
            _make_rd_row(
                comp="202606",
                n_aih="3526000000001",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 5, 10),
                val_tot="1500.00",
            ),
            # RD na mesma competência para caso 7 (não deve contar!)
            _make_rd_row(
                comp="202606",
                n_aih="3526000000007",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 6, 20),
                val_tot="400.00",
            ),
        ],
        "202607": [
            # match_exato para caso 2 (precedência)
            _make_rd_row(
                comp="202607",
                n_aih="3526000000002",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 5, 12),
                val_tot="2000.00",
            ),
            # ident='5' fechamento diferente para caso 5 (NÃO deve virar revisado!)
            _make_rd_row(
                comp="202607",
                n_aih="3526000000005",
                cnes="2077434",
                ident="5",
                dt_saida=date(2026, 7, 31),
                val_tot="3200.00",
            ),
        ],
        "202608": [
            # 2º RD posterior para caso 1 (deve registrar qtd_matches_rd_exato=2 e manter 202606)
            _make_rd_row(
                comp="202608",
                n_aih="3526000000001",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 5, 10),
                val_tot="1600.00",
            ),
            # conflito_cnes também no caso 2 (testa precedência: match_exato vence sem dupla-contar)
            _make_rd_row(
                comp="202608",
                n_aih="3526000000002",
                cnes="9999999",
                ident="1",
                dt_saida=date(2026, 5, 12),
                val_tot="2000.00",
            ),
            # match_aih_cnes_revisado para caso 4 (ident='1', dt_saida 5 dias depois, +R$ 50)
            _make_rd_row(
                comp="202608",
                n_aih="3526000000004",
                cnes="2077434",
                ident="1",
                dt_saida=date(2026, 6, 15),
                val_tot="1050.00",
            ),
            # conflito_cnes para caso 6 (outro CNES)
            _make_rd_row(
                comp="202608",
                n_aih="3526000000006",
                cnes="2079313",
                ident="1",
                dt_saida=date(2026, 6, 18),
                val_tot="950.50",
            ),
        ],
        "202610": [
            # RD de outra AIH apenas para fixar última competência RD observada = 202610
            _make_rd_row(
                comp="202610",
                n_aih="3526999999999",
                cnes="2079313",
                ident="1",
                dt_saida=date(2026, 10, 1),
                val_tot="100.00",
            ),
        ],
    }
    return rj_by_comp, rd_by_comp


def test_gold_rules_precedence_deadlines_queue_and_privacy(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="SP", competencia_referencia="2026-12")
    rj_by_comp, rd_by_comp = _build_synthetic_dataset()
    _write_silver_fixture(settings, rj_by_comp, rd_by_comp)

    summary = run_gold_pipeline(settings)
    assert summary["status_execucao"] == "concluido"
    assert all(summary["validacoes"].values())

    rec = summary["reconciliacao_silver_gold"]
    assert rec["silver_rj_linhas"] == 11
    assert rec["gold_fato_linhas"] == 11
    assert rec["contas_unicas_rj"] == 10
    assert rec["match_exato"] == 2
    assert rec["revisado_sem_exato"] == 1
    assert rec["conflito_sem_exato_e_sem_revisado"] == 1
    assert rec["sem_match"] == 7
    assert rec["soma_categorias"] == 11
    assert rec["match_exato_multiplos_rd"] == 1
    assert rec["linhas_com_rd_anterior_a_rj_040006"] == 1

    # Confirma separação financeira exata
    vals = summary["valores_separados_eventos_rj"]
    assert vals["val_tot_rejeitado"] == pytest.approx(27950.75)
    assert vals["val_tot_match_exato"] == pytest.approx(3500.00)
    assert vals["val_tot_sem_match_exato"] == pytest.approx(24450.75)
    assert vals["val_tot_match_revisado_isolado"] == pytest.approx(1000.00)
    assert vals["val_tot_conflito_cnes_isolado"] == pytest.approx(950.50)
    assert vals["val_tot_sem_match_exato_no_prazo"] + vals[
        "val_tot_sem_match_exato_vencido"
    ] == pytest.approx(vals["val_tot_sem_match_exato"])

    # Inspeciona detalhes linha a linha no fato
    fact_path = Path(
        next(
            e["caminho_parquet"]
            for e in summary["entidades_gold"]
            if e["entidade"] == "fct_aih_rejeitada_ciclo"
        )
    )
    con = duckdb.connect()
    rows = {
        (r[0], r[1]): r
        for r in con.execute(
            f"""
            SELECT n_aih, competencia_rj, status_match, reapareceu_aprovada,
                   qtd_matches_rd_exato, comp_primeiro_rd_exato, meses_ate_aprovacao,
                   flag_match_revisado, diff_dias_dt_saida_revisado, diff_val_tot_revisado,
                   flag_conflito_cnes, flag_aprovada_em_rd_anterior,
                   competencia_limite, competencias_restantes, faixa_prazo,
                   competencias_futuras_observadas
            FROM read_parquet('{fact_path}')
            """
        ).fetchall()
    }

    # Caso 1: múltiplos RD posteriores -> escolhe primeiro (202606) e qtd=2
    c1 = rows[("3526000000001", "202605")]
    assert c1[2] == "match_exato"
    assert c1[3] is True
    assert c1[4] == 2
    assert c1[5] == "202606"
    assert c1[6] == 1
    assert c1[15] == 5

    # Caso 2: precedência match_exato sobre conflito_cnes
    c2 = rows[("3526000000002", "202605")]
    assert c2[2] == "match_exato"
    assert c2[3] is True
    assert c2[10] is True  # conflito também registrado em flag, mas sem dupla contagem

    # Caso 4: match_aih_cnes_revisado isolado fora da métrica principal
    c4 = rows[("3526000000004", "202606")]
    assert c4[2] == "revisado_sem_exato"
    assert c4[3] is False
    assert c4[7] is True
    assert c4[8] == 5
    assert float(c4[9]) == pytest.approx(50.00)

    # Caso 5: ident='5' longa permanência NÃO vira revisado
    c5 = rows[("3526000000005", "202606")]
    assert c5[2] == "sem_match"
    assert c5[7] is False

    # Caso 6: conflito_cnes nunca recuperado
    c6 = rows[("3526000000006", "202606")]
    assert c6[2] == "conflito_sem_exato_e_sem_revisado"
    assert c6[3] is False
    assert c6[10] is True

    # Caso 7: RD na mesma competência NÃO conta como match posterior
    c7 = rows[("3526000000007", "202606")]
    assert c7[2] == "sem_match"
    assert c7[3] is False

    # Caso 9: RD anterior (040006) NÃO conta como match posterior
    c9 = rows[("3526000000009", "202607")]
    assert c9[2] == "sem_match"
    assert c9[3] is False
    assert c9[11] is True

    # Caso 11: prazo e censura total em 202610 conferem com competence.py
    c11 = rows[("3526000000010", "202610")]
    expected_dl = compute_reapresentacao_deadline("202610", "202612")
    assert c11[12] == expected_dl.competencia_limite
    assert c11[13] == expected_dl.competencias_restantes
    assert c11[14] == expected_dl.faixa_prazo
    assert c11[15] == 0

    # Verifica fila operacional:
    # - exclui match_exato (casos 1, 2)
    # - exclui vencido antigo <= -2 (caso 3)
    # - deduplica conta multi-rejeição (caso 8/10 -> 1 linha só!)
    # - inclui no prazo (casos 8, 9, 11) + vencido recente -1 (casos 4, 5, 6, 7) => 7 contas
    queue_path = settings.operacional_outputs_dir / "mart_fila_operacional.parquet"
    queue_rows = con.execute(
        f"""
        SELECT n_aih, subfaixa_fila, competencias_restantes, status_match,
               flag_aprovada_em_rd_anterior, rank_prioridade
        FROM read_parquet('{queue_path}')
        ORDER BY rank_prioridade ASC
        """
    ).fetchall()
    queue_aihs = [r[0] for r in queue_rows]
    assert len(queue_rows) == 7
    assert "3526000000001" not in queue_aihs
    assert "3526000000002" not in queue_aihs
    assert "3526000000003" not in queue_aihs  # vencido antigo (-2) fora da fila!
    assert queue_aihs.count("3526000000008") == 1  # deduplicada na fila!
    # 1º da fila: critico_0_comp (sem RD anterior) antes de 040006 e vencido recente
    assert queue_rows[0][0] == "3526000000008"
    assert queue_rows[0][1] == "critico_0_comp"
    assert queue_rows[1][0] == "3526000000009"  # critico_0_comp com alerta RD anterior vem depois
    assert queue_rows[2][0] == "3526000000010"  # atencao_2_3_comp antes dos vencidos recentes
    assert all(r[1] == "vencido_recente_1_comp" for r in queue_rows[3:])

    # Verifica auditoria anonimizada de revisado
    assert len(summary["amostra_anonimizada_match_revisado"]) == 1
    rev_item = summary["amostra_anonimizada_match_revisado"][0]
    assert rev_item["diff_dias_dt_saida"] == 5
    assert rev_item["diff_val_tot"] == pytest.approx(50.00)
    assert len(rev_item["aih_cnes_hash_auditoria"]) == 16

    # Auditoria estrita anti-PII em TODOS os Parquets Gold e anti-identificador em outputs/public
    for pq_file in sorted(settings.gold_dir.rglob("*.parquet")):
        assert_no_prohibited_pii(list(pq.read_schema(pq_file).names), context=str(pq_file))
    public_pqs = sorted(settings.public_outputs_dir.glob("*.parquet"))
    assert len(public_pqs) == 7
    for pq_file in public_pqs:
        cols = list(pq.read_schema(pq_file).names)
        assert_no_prohibited_pii(cols, context=str(pq_file))
        assert_no_public_identifiers(cols, context=str(pq_file))
    con.close()


def test_gold_idempotency_and_non_destructive_versioning(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="SP", competencia_referencia="2026-12")
    rj_by_comp, rd_by_comp = _build_synthetic_dataset()
    _write_silver_fixture(settings, rj_by_comp, rd_by_comp)

    # 1ª execução gera todas as 10 entidades
    run1 = run_gold_pipeline(settings)
    assert run1["totais"]["entidades_geradas"] == 10
    assert run1["totais"]["entidades_inalteradas"] == 0
    assert run1["totais"]["catalogo_gold_total_registros"] == 10
    assert run1["totais"]["catalogo_gold_ativos"] == 10
    v1_paths = {e["entidade"]: Path(e["caminho_parquet"]) for e in run1["entidades_gold"]}

    # 2ª execução idêntica -> 100% inalterada, sem duplicar arquivo nem linha no catálogo
    run2 = run_gold_pipeline(settings)
    assert run2["totais"]["entidades_geradas"] == 0
    assert run2["totais"]["entidades_nova_versao"] == 0
    assert run2["totais"]["entidades_inalteradas"] == 10
    assert run2["totais"]["catalogo_gold_total_registros"] == 10
    assert run2["totais"]["catalogo_gold_ativos"] == 10

    # Nova versão de regra gera novos arquivos preservando v1 histórico em disco
    run_v2 = run_gold_pipeline(settings, gold_regra_versao="gold-v2")
    assert run_v2["totais"]["entidades_nova_versao"] == 10
    assert run_v2["totais"]["catalogo_gold_total_registros"] == 20
    assert run_v2["totais"]["catalogo_gold_ativos"] == 10
    for ent, old_path in v1_paths.items():
        assert old_path.exists(), f"Versão anterior v1 de {ent} não pode ser apagada!"


def test_public_identifier_guard_blocks_n_aih() -> None:
    with pytest.raises(GoldValidationError, match="n_aih"):
        assert_no_public_identifiers(["uf", "cnes", "n_aih", "val_tot_rejeitado"])
