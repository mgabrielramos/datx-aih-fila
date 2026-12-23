"""Carregadores resilientes de dimensões auxiliares para a camada Silver.

Fontes oficiais processadas (com fallback gracioso caso indisponíveis):
    - CNES: `cnes_estabelecimentos_csv.zip` (primário, com LPAD(CO_CNES, 7, '0'))
            + `TAB_SIH.zip` (`DBF/TCNES{UF}.dbf`, `DBF/TCNESBR.dbf` como fallback secundário).
    - SIGTAP: `TabelaUnificada_*.zip` (`tb_procedimento.txt` + `tb_grupo.txt` como primário)
              + `TAB_SIH.zip` (`DBF/TB_SIGTAP.dbf` como fallback para códigos históricos).
    - MOTERRO: `TAB_SIH.zip` (`DBF/MOTERRO.dbf`) para descrições de `CO_ERRO` (ER) e `0077`.
    - Municípios e Bloqueios: `TAB_SIH.zip` (`CNV/{UF}_municip.cnv`, `CNV/BR_municip.cnv`,
      `CNV/sitbloqueio.cnv`, `CNV/motbloqueio.cnv`).
"""

from __future__ import annotations

import csv
import hashlib
import io
import os
import re
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import datasuspy
import pyarrow as pa
import pyarrow.parquet as pq

from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256

# Mapa determinístico para corrigir caracteres CP850 (DOS) misturados em registros legados do TabWin
_CP850_MOJIBAKE_FIX: dict[str, str] = {
    "\x80": "Ç",
    "\x82": "É",
    "\x87": "ç",
    "\x90": "É",
    "\xa0": "á",
    "\xa1": "í",
    "\xa2": "ó",
    "\xa3": "ú",
    "\xa7": "º",
    "\xb5": "Á",
    "\xb6": "Â",
    "\xb7": "À",
    "\xc6": "ã",
    "\xc7": "Ã",
    "\xd2": "Ê",
    "\xd6": "Í",
    "\xe0": "Ó",
    "\xe2": "Ô",
    "\xe3": "Ò",
    "\xe4": "õ",
    "\xe5": "Õ",
    "\xe9": "Ú",
}
_CP850_FIX_RE = re.compile("|".join(re.escape(k) for k in _CP850_MOJIBAKE_FIX))
_CNV_LINE_RE = re.compile(r"^\s*\d+\s+(.+?)\s{2,}([0-9A-Za-z,\-]+)\s*$")
_MUNIC_PREFIX_RE = re.compile(r"^\d{6}\s+")


@dataclass(frozen=True)
class DimensionArtifact:
    """Metadados de uma dimensão Silver materializada em Parquet versionado."""

    entidade: str
    caminho_parquet: Path
    parquet_sha256: str
    input_fingerprint_sha256: str
    linhas: int
    colunas: int
    acao: str
    fontes_utilizadas: list[str]
    avisos: list[str]


def clean_tabwin_text(text: str | None) -> str | None:
    """Normaliza espaços e corrige caracteres CP850 legados em descrições do TabWin."""
    if text is None:
        return None
    cleaned = text.strip()
    if not cleaned:
        return None
    # Só aplica mapa CP850 se detectar marcadores típicos de mojibake DOS
    if any(ch in cleaned for ch in ("\x80", "\xb5", "\xe5", "\xd6", "\xe0", "\xd2", "\xa7")):
        cleaned = _CP850_FIX_RE.sub(lambda m: _CP850_MOJIBAKE_FIX[m.group(0)], cleaned)
        cleaned = cleaned.replace("ÇAO", "ÇÃO").replace("ÇO", "ÃO")
    cleaned = " ".join(cleaned.split())
    return cleaned or None


def normalize_digits_code(value: str | None, width: int) -> str | None:
    """Normaliza código numérico como texto com zeros à esquerda (`LPAD`), sem converter a int."""
    if value is None:
        return None
    cleaned = str(value).strip().strip('"')
    if not cleaned:
        return None
    if cleaned.isdigit():
        return cleaned.zfill(width)
    return cleaned


def _read_dbf_from_zip(zf: zipfile.ZipFile, member_name: str) -> pa.Table:
    raw = zf.read(member_name)
    with tempfile.NamedTemporaryFile(suffix=".dbf", delete=False) as tmp:
        tmp.write(raw)
        tmp_path = Path(tmp.name)
    try:
        return datasuspy.read_dbc(str(tmp_path), clean_names=False, trim_ws=True, encoding="latin1")
    finally:
        tmp_path.unlink(missing_ok=True)


def parse_cnv_exact_codes(cnv_text: str, *, strip_munic_prefix: bool = False) -> dict[str, str]:
    """Interpreta arquivo `.CNV` do TabWin retornando apenas códigos exatos (ignora ranges).

    Ranges como `00-99` (bucket 'NÃO ESPECIFICADO' do TabWin) são ignorados propositalmente
    para evitar mapear códigos desconhecidos com descrições falsas.
    """
    mapping: dict[str, str] = {}
    lines = cnv_text.splitlines()
    for line in lines[1:]:
        match = _CNV_LINE_RE.match(line)
        if not match:
            continue
        label_raw, codes_part = match.group(1).strip(), match.group(2).strip()
        label = clean_tabwin_text(label_raw)
        if not label:
            continue
        if strip_munic_prefix:
            label = _MUNIC_PREFIX_RE.sub("", label).strip()
        for token in codes_part.split(","):
            code = token.strip()
            if not code or "-" in code:
                continue
            mapping[code] = label
    return mapping


def _compute_fingerprint(parts: list[str]) -> str:
    digest = hashlib.sha256()
    for part in parts:
        digest.update(part.encode("utf-8"))
        digest.update(b"|")
    return digest.hexdigest()


def _write_versioned_dimension(
    *,
    settings: Settings,
    store: MetadataStore,
    entidade: str,
    input_fp: str,
    regra_versao: str,
    build_table_fn: Any,
    fontes_utilizadas: list[str],
    avisos: list[str],
) -> DimensionArtifact:
    slug = re.sub(r"[^A-Za-z0-9]+", "_", regra_versao).strip("_").lower()
    target_path = settings.silver_dir / "dims" / entidade / f"data__{input_fp[:12]}__{slug}.parquet"
    active = store.get_active_silver_transformation(entidade, settings.uf, "ALL")
    if (
        active is not None
        and active["status"] == "ok"
        and active["input_fingerprint_sha256"] == input_fp
        and active["silver_regra_versao"] == regra_versao
        and Path(str(active["caminho_parquet"])) == target_path
        and target_path.exists()
    ):
        local_sha = compute_sha256(target_path)
        if local_sha == active["parquet_sha256"]:
            return DimensionArtifact(
                entidade=entidade,
                caminho_parquet=target_path,
                parquet_sha256=local_sha,
                input_fingerprint_sha256=input_fp,
                linhas=int(active["linhas_saida"]),
                colunas=int(active["colunas_saida"]),
                acao="inalterado_sha256",
                fontes_utilizadas=fontes_utilizadas,
                avisos=avisos,
            )

    table: pa.Table = build_table_fn()
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(".parquet.tmp")
    try:
        pq.write_table(table, tmp_path, compression="zstd")
        pq_sha = compute_sha256(tmp_path)
        pq_size = tmp_path.stat().st_size
        os.replace(tmp_path, target_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)

    had_prev = active is not None and active["status"] == "ok"
    store.record_silver_transformation(
        entidade=entidade,
        uf=settings.uf,
        competencia="ALL",
        input_fingerprint_sha256=input_fp,
        silver_regra_versao=regra_versao,
        caminho_parquet=target_path,
        tamanho_parquet_bytes=pq_size,
        parquet_sha256=pq_sha,
        linhas_saida=int(table.num_rows),
        colunas_saida=int(table.num_columns),
        duplicatas_chave=0,
        duracao_segundos=0.0,
        status="ok",
    )
    return DimensionArtifact(
        entidade=entidade,
        caminho_parquet=target_path,
        parquet_sha256=pq_sha,
        input_fingerprint_sha256=input_fp,
        linhas=int(table.num_rows),
        colunas=int(table.num_columns),
        acao="gerado_nova_versao" if had_prev else "gerado",
        fontes_utilizadas=fontes_utilizadas,
        avisos=avisos,
    )


def _get_aux_path_and_sha(store: MetadataStore, fonte: str) -> tuple[Path | None, str]:
    meta = store.get_auxiliary_source(fonte)
    if meta and meta["status"] == "ok" and meta["caminho_local"]:
        path = Path(str(meta["caminho_local"]))
        if path.exists():
            return path, str(meta["sha256"] or "")
    return None, "AUSENTE"


def build_dim_cnes(
    settings: Settings, store: MetadataStore, regra_versao: str
) -> DimensionArtifact:
    """Constrói `dim_cnes` com `LPAD(CO_CNES, 7, '0')` (OpenDataSUS primário + TAB_SIH fallback)."""
    cnes_path, cnes_sha = _get_aux_path_and_sha(store, "CNES_ESTABELECIMENTOS")
    tab_path, tab_sha = _get_aux_path_and_sha(store, "SIH_TAB_AUX")
    fontes: list[str] = []
    avisos: list[str] = []
    if cnes_path:
        fontes.append("CNES_ESTABELECIMENTOS")
    else:
        avisos.append(
            "CNES_ESTABELECIMENTOS indisponível; usando fallback TAB_SIH/TCNES se houver."
        )
    if tab_path:
        fontes.append("SIH_TAB_AUX")
    if not fontes:
        avisos.append("Nenhuma fonte CNES disponível; dim_cnes vazia (nomes ficarão nulos).")

    input_fp = _compute_fingerprint(["dim_cnes", regra_versao, settings.uf, cnes_sha, tab_sha])

    def _build() -> pa.Table:
        records: dict[str, dict[str, str | None]] = {}

        # 1. Primário: CNES OpenDataSUS CSV (com LPAD 7 dígitos obrigatório)
        if cnes_path is not None:
            try:
                with zipfile.ZipFile(cnes_path, "r") as zf:
                    csv_members = [n for n in zf.namelist() if n.lower().endswith(".csv")]
                    member = csv_members[0] if csv_members else zf.namelist()[0]
                    with zf.open(member) as raw_fh:
                        text_fh = io.TextIOWrapper(raw_fh, encoding="latin-1", errors="replace")
                        reader = csv.DictReader(text_fh, delimiter=";")
                        for row in reader:
                            cnes_code = normalize_digits_code(row.get("CO_CNES"), 7)
                            if not cnes_code:
                                continue
                            fantasia = clean_tabwin_text(row.get("NO_FANTASIA"))
                            razao = clean_tabwin_text(row.get("NO_RAZAO_SOCIAL"))
                            nome_efetivo = fantasia or razao
                            if not nome_efetivo:
                                continue
                            records[cnes_code] = {
                                "cnes": cnes_code,
                                "cnes_nome_fantasia": nome_efetivo,
                                "cnes_razao_social": razao,
                                "cnes_uf_codigo": normalize_digits_code(row.get("CO_UF"), 2),
                                "cnes_municipio_codigo": normalize_digits_code(
                                    row.get("CO_IBGE"), 6
                                ),
                                "cnes_tp_gestao": clean_tabwin_text(row.get("TP_GESTAO")),
                                "cnes_esfera_desc": clean_tabwin_text(
                                    row.get("DS_ESFERA_ADMINISTRATIVA")
                                ),
                                "cnes_fonte": "CNES_ESTABELECIMENTOS",
                            }
            except Exception as exc:
                avisos.append(f"Falha ao ler CNES_ESTABELECIMENTOS ({type(exc).__name__}: {exc}).")

        # 2. Secundário (fallback para CNES históricos ausentes do CSV atual): TAB_SIH/TCNES*.dbf
        if tab_path is not None:
            try:
                with zipfile.ZipFile(tab_path, "r") as zf:
                    names_ci = {n.lower(): n for n in zf.namelist()}
                    for candidate in (f"dbf/tcnes{settings.uf.lower()}.dbf", "dbf/tcnesbr.dbf"):
                        actual = names_ci.get(candidate)
                        if not actual:
                            continue
                        tbl = _read_dbf_from_zip(zf, actual)
                        for item in tbl.to_pylist():
                            cnes_code = normalize_digits_code(item.get("CNES"), 7)
                            nome = clean_tabwin_text(item.get("NOMEFANT"))
                            if cnes_code and nome and cnes_code not in records:
                                records[cnes_code] = {
                                    "cnes": cnes_code,
                                    "cnes_nome_fantasia": nome,
                                    "cnes_razao_social": None,
                                    "cnes_uf_codigo": None,
                                    "cnes_municipio_codigo": None,
                                    "cnes_tp_gestao": None,
                                    "cnes_esfera_desc": None,
                                    "cnes_fonte": "TAB_SIH_TCNES",
                                }
            except Exception as exc:
                avisos.append(f"Falha ao ler TAB_SIH/TCNES ({type(exc).__name__}: {exc}).")

        ordered = [records[k] for k in sorted(records.keys())]
        schema = pa.schema(
            [
                ("cnes", pa.string()),
                ("cnes_nome_fantasia", pa.string()),
                ("cnes_razao_social", pa.string()),
                ("cnes_uf_codigo", pa.string()),
                ("cnes_municipio_codigo", pa.string()),
                ("cnes_tp_gestao", pa.string()),
                ("cnes_esfera_desc", pa.string()),
                ("cnes_fonte", pa.string()),
            ]
        )
        if not ordered:
            return pa.Table.from_pylist([], schema=schema)
        return pa.Table.from_pylist(ordered, schema=schema)

    return _write_versioned_dimension(
        settings=settings,
        store=store,
        entidade="dim_cnes",
        input_fp=input_fp,
        regra_versao=regra_versao,
        build_table_fn=_build,
        fontes_utilizadas=fontes,
        avisos=avisos,
    )


def build_dim_sigtap(
    settings: Settings, store: MetadataStore, regra_versao: str
) -> DimensionArtifact:
    """Constrói `dim_sigtap` (SIGTAP Tabela Unificada primário + TAB_SIH/TB_SIGTAP fallback)."""
    sigtap_path, sigtap_sha = _get_aux_path_and_sha(store, "SIGTAP_UNIFICADA")
    tab_path, tab_sha = _get_aux_path_and_sha(store, "SIH_TAB_AUX")
    fontes: list[str] = []
    avisos: list[str] = []
    if sigtap_path:
        fontes.append("SIGTAP_UNIFICADA")
    else:
        avisos.append("SIGTAP_UNIFICADA indisponível; usando fallback TAB_SIH/TB_SIGTAP se houver.")
    if tab_path:
        fontes.append("SIH_TAB_AUX")
    if not fontes:
        avisos.append("Nenhuma fonte SIGTAP disponível; dim_sigtap vazia.")

    input_fp = _compute_fingerprint(["dim_sigtap", regra_versao, sigtap_sha, tab_sha])

    def _build() -> pa.Table:
        grupos: dict[str, str] = {}
        records: dict[str, dict[str, str | None]] = {}

        # 1. Primário: SIGTAP Tabela Unificada (tb_grupo.txt + tb_procedimento.txt)
        if sigtap_path is not None:
            try:
                with zipfile.ZipFile(sigtap_path, "r") as zf:
                    names_ci = {n.lower(): n for n in zf.namelist()}
                    if actual_grp := names_ci.get("tb_grupo.txt"):
                        for line in (
                            zf.read(actual_grp).decode("latin-1", errors="replace").splitlines()
                        ):
                            if len(line) >= 10:
                                cod = line[0:2].strip()
                                nome = clean_tabwin_text(line[2:102])
                                if cod and nome:
                                    grupos[cod] = nome

                    if actual_proc := names_ci.get("tb_procedimento.txt"):
                        for line in (
                            zf.read(actual_proc).decode("latin-1", errors="replace").splitlines()
                        ):
                            if len(line) < 260:
                                continue
                            proc_cod = normalize_digits_code(line[0:10], 10)
                            proc_nome = clean_tabwin_text(line[10:260])
                            if not proc_cod or not proc_nome:
                                continue
                            grp_cod = proc_cod[:2]
                            records[proc_cod] = {
                                "proc_codigo": proc_cod,
                                "proc_nome": proc_nome,
                                "proc_grupo_codigo": grp_cod,
                                "proc_grupo_nome": grupos.get(grp_cod),
                                "proc_complexidade_sigtap": line[260:261].strip() or None,
                                "proc_financiamento_sigtap": (
                                    line[318:320].strip() if len(line) >= 320 else None
                                )
                                or None,
                                "proc_fonte": "SIGTAP_UNIFICADA",
                            }
            except Exception as exc:
                avisos.append(f"Falha ao ler SIGTAP_UNIFICADA ({type(exc).__name__}: {exc}).")

        # 2. Secundário: TAB_SIH/TB_SIGTAP.dbf para procedimentos históricos
        if tab_path is not None:
            try:
                with zipfile.ZipFile(tab_path, "r") as zf:
                    names_ci = {n.lower(): n for n in zf.namelist()}
                    if actual := names_ci.get("dbf/tb_sigtap.dbf"):
                        tbl = _read_dbf_from_zip(zf, actual)
                        for item in tbl.to_pylist():
                            proc_cod = normalize_digits_code(item.get("CHAVE"), 10)
                            proc_nome = clean_tabwin_text(item.get("DS_REGRA"))
                            if proc_cod and proc_nome and proc_cod not in records:
                                grp_cod = proc_cod[:2]
                                records[proc_cod] = {
                                    "proc_codigo": proc_cod,
                                    "proc_nome": proc_nome,
                                    "proc_grupo_codigo": grp_cod,
                                    "proc_grupo_nome": grupos.get(grp_cod),
                                    "proc_complexidade_sigtap": None,
                                    "proc_financiamento_sigtap": None,
                                    "proc_fonte": "TAB_SIH_SIGTAP",
                                }
            except Exception as exc:
                avisos.append(f"Falha ao ler TAB_SIH/TB_SIGTAP ({type(exc).__name__}: {exc}).")

        ordered = [records[k] for k in sorted(records.keys())]
        schema = pa.schema(
            [
                ("proc_codigo", pa.string()),
                ("proc_nome", pa.string()),
                ("proc_grupo_codigo", pa.string()),
                ("proc_grupo_nome", pa.string()),
                ("proc_complexidade_sigtap", pa.string()),
                ("proc_financiamento_sigtap", pa.string()),
                ("proc_fonte", pa.string()),
            ]
        )
        if not ordered:
            return pa.Table.from_pylist([], schema=schema)
        return pa.Table.from_pylist(ordered, schema=schema)

    return _write_versioned_dimension(
        settings=settings,
        store=store,
        entidade="dim_sigtap",
        input_fp=input_fp,
        regra_versao=regra_versao,
        build_table_fn=_build,
        fontes_utilizadas=fontes,
        avisos=avisos,
    )


def build_dim_moterro(
    settings: Settings, store: MetadataStore, regra_versao: str
) -> DimensionArtifact:
    """Constrói `dim_moterro` a partir de `TAB_SIH.zip/DBF/MOTERRO.dbf`."""
    tab_path, tab_sha = _get_aux_path_and_sha(store, "SIH_TAB_AUX")
    fontes = ["SIH_TAB_AUX"] if tab_path else []
    avisos = [] if tab_path else ["SIH_TAB_AUX indisponível; descrições de erro ficarão nulas."]
    input_fp = _compute_fingerprint(["dim_moterro", regra_versao, tab_sha])

    def _build() -> pa.Table:
        records: dict[str, dict[str, str | None]] = {}
        if tab_path is not None:
            try:
                with zipfile.ZipFile(tab_path, "r") as zf:
                    names_ci = {n.lower(): n for n in zf.namelist()}
                    if actual := names_ci.get("dbf/moterro.dbf"):
                        tbl = _read_dbf_from_zip(zf, actual)
                        for item in tbl.to_pylist():
                            code = str(item.get("CD_MOT_ERR") or "").strip()
                            desc = clean_tabwin_text(item.get("DS_MOT_ERR"))
                            if code and desc:
                                records[code] = {
                                    "co_erro": code,
                                    "co_erro_desc": desc,
                                    "erro_fonte": "TAB_SIH_MOTERRO",
                                }
            except Exception as exc:
                avisos.append(f"Falha ao ler MOTERRO.dbf ({type(exc).__name__}: {exc}).")

        ordered = [records[k] for k in sorted(records.keys())]
        schema = pa.schema(
            [
                ("co_erro", pa.string()),
                ("co_erro_desc", pa.string()),
                ("erro_fonte", pa.string()),
            ]
        )
        return pa.Table.from_pylist(ordered, schema=schema)

    return _write_versioned_dimension(
        settings=settings,
        store=store,
        entidade="dim_moterro",
        input_fp=input_fp,
        regra_versao=regra_versao,
        build_table_fn=_build,
        fontes_utilizadas=fontes,
        avisos=avisos,
    )


def build_dim_municipios(
    settings: Settings, store: MetadataStore, regra_versao: str
) -> DimensionArtifact:
    """Constrói `dim_municipios` a partir de `TAB_SIH.zip` (CNV de municípios)."""
    tab_path, tab_sha = _get_aux_path_and_sha(store, "SIH_TAB_AUX")
    fontes = ["SIH_TAB_AUX"] if tab_path else []
    avisos = [] if tab_path else ["SIH_TAB_AUX indisponível; nomes de municípios ficarão nulos."]
    input_fp = _compute_fingerprint(["dim_municipios", regra_versao, settings.uf, tab_sha])

    def _build() -> pa.Table:
        mapping: dict[str, str] = {}
        if tab_path is not None:
            try:
                with zipfile.ZipFile(tab_path, "r") as zf:
                    names_ci = {n.lower(): n for n in zf.namelist()}
                    for candidate in (
                        "cnv/br_municip.cnv",
                        f"cnv/{settings.uf.lower()}_municip.cnv",
                    ):
                        if actual := names_ci.get(candidate):
                            text = zf.read(actual).decode("latin-1", errors="replace")
                            parsed = parse_cnv_exact_codes(text, strip_munic_prefix=True)
                            mapping.update(parsed)
            except Exception as exc:
                avisos.append(f"Falha ao ler CNV de municípios ({type(exc).__name__}: {exc}).")

        # Remove códigos genéricos de município ignorado para não mascarar falta de município real
        ordered = [
            {
                "munic_codigo": normalize_digits_code(code, 6),
                "municipio_nome": nome,
                "municipio_fonte": "TAB_SIH_CNV",
            }
            for code, nome in sorted(mapping.items())
            if code.isdigit()
            and len(code) == 6
            and not code.endswith("0000")
            and not code.endswith("9999")
        ]
        schema = pa.schema(
            [
                ("munic_codigo", pa.string()),
                ("municipio_nome", pa.string()),
                ("municipio_fonte", pa.string()),
            ]
        )
        return pa.Table.from_pylist(ordered, schema=schema)

    return _write_versioned_dimension(
        settings=settings,
        store=store,
        entidade="dim_municipios",
        input_fp=input_fp,
        regra_versao=regra_versao,
        build_table_fn=_build,
        fontes_utilizadas=fontes,
        avisos=avisos,
    )


def build_dim_bloqueio(
    settings: Settings, store: MetadataStore, regra_versao: str
) -> DimensionArtifact:
    """Constrói `dim_bloqueio` (`sitbloqueio.cnv` + `motbloqueio.cnv` + `MOTERRO` 4 dígitos)."""
    tab_path, tab_sha = _get_aux_path_and_sha(store, "SIH_TAB_AUX")
    fontes = ["SIH_TAB_AUX"] if tab_path else []
    avisos = [] if tab_path else ["SIH_TAB_AUX indisponível; descrições de bloqueio ficarão nulas."]
    input_fp = _compute_fingerprint(["dim_bloqueio", regra_versao, tab_sha])

    def _build() -> pa.Table:
        rows: list[dict[str, str]] = []
        if tab_path is not None:
            try:
                with zipfile.ZipFile(tab_path, "r") as zf:
                    names_ci = {n.lower(): n for n in zf.namelist()}
                    if actual_sit := names_ci.get("cnv/sitbloqueio.cnv"):
                        sit_map = parse_cnv_exact_codes(
                            zf.read(actual_sit).decode("latin-1", errors="replace")
                        )
                        for code, desc in sorted(sit_map.items()):
                            rows.append(
                                {
                                    "dominio": "ST_BLOQ",
                                    "codigo": code,
                                    "descricao": desc,
                                    "fonte": "TAB_SIH_SITBLOQUEIO",
                                }
                            )

                    mot_map: dict[str, str] = {}
                    if actual_mot := names_ci.get("cnv/motbloqueio.cnv"):
                        mot_map.update(
                            parse_cnv_exact_codes(
                                zf.read(actual_mot).decode("latin-1", errors="replace")
                            )
                        )
                    # Complementa com códigos de 4 dígitos de MOTERRO.dbf (ex.: 0077 -> '77')
                    if actual_err := names_ci.get("dbf/moterro.dbf"):
                        tbl = _read_dbf_from_zip(zf, actual_err)
                        for item in tbl.to_pylist():
                            raw_code = str(item.get("CD_MOT_ERR") or "").strip()
                            desc = clean_tabwin_text(item.get("DS_MOT_ERR"))
                            if len(raw_code) == 4 and raw_code.startswith("00") and desc:
                                short_code = raw_code[2:]
                                if short_code != "00" and short_code not in mot_map:
                                    mot_map[short_code] = desc

                    for code, desc in sorted(mot_map.items()):
                        rows.append(
                            {
                                "dominio": "ST_MOT_BLO",
                                "codigo": normalize_digits_code(code, 2) or code,
                                "descricao": desc,
                                "fonte": "TAB_SIH_MOTBLOQUEIO",
                            }
                        )
            except Exception as exc:
                avisos.append(f"Falha ao ler tabelas de bloqueio ({type(exc).__name__}: {exc}).")

        schema = pa.schema(
            [
                ("dominio", pa.string()),
                ("codigo", pa.string()),
                ("descricao", pa.string()),
                ("fonte", pa.string()),
            ]
        )
        return pa.Table.from_pylist(rows, schema=schema)

    return _write_versioned_dimension(
        settings=settings,
        store=store,
        entidade="dim_bloqueio",
        input_fp=input_fp,
        regra_versao=regra_versao,
        build_table_fn=_build,
        fontes_utilizadas=fontes,
        avisos=avisos,
    )
