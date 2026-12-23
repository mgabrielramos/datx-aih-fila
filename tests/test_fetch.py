"""Testes da Etapa 2: coleta idempotente, SHA-256, ausência no FTP e fallback auxiliar."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path

import pytest

from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore
from datx_aih_fila.pipeline.fetch import (
    MissingMandatoryFilesError,
    RemoteFileInfo,
    discover_latest_competences,
    parse_ftp_list_line,
    run_fetch,
    select_latest_sigtap_file,
)


def _make_zip_bytes(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in members.items():
            zf.writestr(name, content)
    return buf.getvalue()


class FakeFtpTransport:
    """Transporte FTP determinístico em memória para testar coleta e idempotência."""

    def __init__(
        self,
        dirs: dict[tuple[str, str], dict[str, tuple[bytes, str]]],
        failing_dirs: set[tuple[str, str]] | None = None,
    ) -> None:
        self.dirs = dirs
        self.failing_dirs = failing_dirs or set()
        self.download_calls: list[tuple[str, str, str]] = []

    def list_dir(self, host: str, directory: str, timeout: int) -> list[RemoteFileInfo]:
        if (host, directory) in self.failing_dirs:
            raise TimeoutError(f"FTP timeout simulado em {host}{directory}")
        files = self.dirs.get((host, directory), {})
        return [
            RemoteFileInfo(name=name, size=len(payload), mtime=mtime, is_dir=False)
            for name, (payload, mtime) in files.items()
        ]

    def download_file(
        self, host: str, directory: str, filename: str, dest: Path, timeout: int
    ) -> None:
        if (host, directory) in self.failing_dirs:
            raise TimeoutError(f"FTP download timeout simulado em {host}{directory}/{filename}")
        self.download_calls.append((host, directory, filename))
        payload, _ = self.dirs[(host, directory)][filename]
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(payload)


class FakeHttpTransport:
    """Transporte HTTP determinístico em memória para testar CNES OpenDataSUS e fallback."""

    def __init__(self, payloads: dict[str, bytes], fail_all: bool = False) -> None:
        self.payloads = payloads
        self.fail_all = fail_all
        self.download_calls: list[str] = []

    def head(self, url: str, timeout: int) -> dict[str, str]:
        if self.fail_all or url not in self.payloads:
            raise ConnectionError(f"HTTP indisponível simulado para {url}")
        return {"content-length": str(len(self.payloads[url]))}

    def download_file(self, url: str, dest: Path, timeout: int) -> None:
        if self.fail_all or url not in self.payloads:
            raise ConnectionError(f"HTTP download falhou para {url}")
        self.download_calls.append(url)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(self.payloads[url])


def test_parse_ftp_list_line_supports_iis_and_unix() -> None:
    iis = parse_ftp_list_line("12-12-26  11:49PM             20799719 RDSP2610.dbc")
    assert iis is not None
    assert iis.name == "RDSP2610.dbc"
    assert iis.size == 20799719
    assert iis.mtime == "12-12-26 11:49PM"
    assert iis.is_dir is False

    unix = parse_ftp_list_line(
        "-rwxr-xr-x    1 ftp      ftp       2177453 Dec 23 16:24 "
        "TabelaUnificada_202611_v2612231724.zip"
    )
    assert unix is not None
    assert unix.name == "TabelaUnificada_202611_v2612231724.zip"
    assert unix.size == 2177453
    assert unix.is_dir is False


def test_discover_latest_competences_intersects_rd_and_rj() -> None:
    entries = [
        RemoteFileInfo("RDSP2608.dbc", 100),
        RemoteFileInfo("RJSP2608.dbc", 50),
        RemoteFileInfo("RDSP2609.dbc", 100),
        RemoteFileInfo("RJSP2609.dbc", 50),
        RemoteFileInfo("RDSP2610.dbc", 100),
        RemoteFileInfo("RJSP2610.dbc", 50),
        RemoteFileInfo("RDSP2611.dbc", 100),  # sem RJSP2611 -> não entra na interseção
        RemoteFileInfo("RDRJ2610.dbc", 100),  # outra UF
    ]
    assert discover_latest_competences(entries, "SP", 2) == ["202609", "202610"]


def test_select_latest_sigtap_file() -> None:
    entries = [
        RemoteFileInfo("TabelaUnificada_202610_v2612231715.zip", 10),
        RemoteFileInfo("TabelaUnificada_202611_v2612231724.zip", 20),
        RemoteFileInfo("manual", 0, is_dir=True),
    ]
    latest = select_latest_sigtap_file(entries)
    assert latest is not None
    assert latest.name == "TabelaUnificada_202611_v2612231724.zip"


def _build_fake_transports(settings: Settings) -> tuple[FakeFtpTransport, FakeHttpTransport]:
    sih_files = {
        "RJSP2609.dbc": (b"rj-202609-v1", "12-12-26 11:55PM"),
        "RDSP2609.dbc": (b"rd-202609-v1", "12-12-26 11:49PM"),
        "ERSP2609.dbc": (b"er-202609-v1", "12-12-26 11:43PM"),
        "RJSP2610.dbc": (b"rj-202610-v1", "12-12-26 11:55PM"),
        "RDSP2610.dbc": (b"rd-202610-v1", "12-12-26 11:49PM"),
        "ERSP2610.dbc": (b"er-202610-v1", "12-12-26 11:44PM"),
    }
    tab_sih_zip = _make_zip_bytes({"DBF/TCNESSP.dbf": b"dbf", "DBF/MOTERRO.dbf": b"err"})
    sigtap_zip = _make_zip_bytes({"tb_procedimento.txt": b"0303010037PROCEDIMENTO"})
    cnes_zip = _make_zip_bytes({"cnes_estabelecimentos.csv": b"CNES;NO_FANTASIA\n2755130;HOSP A\n"})

    ftp = FakeFtpTransport(
        dirs={
            (settings.ftp_host, settings.sih_ftp_dir): sih_files,
            (settings.ftp_host, settings.sih_aux_ftp_dir): {
                "TAB_SIH.zip": (tab_sih_zip, "12-09-26 07:14PM")
            },
            (settings.sigtap_ftp_host, settings.sigtap_ftp_dir): {
                "TabelaUnificada_202611_v2612231724.zip": (sigtap_zip, "Dec 23 16:24")
            },
        }
    )
    http = FakeHttpTransport(payloads={settings.cnes_estabelecimentos_url: cnes_zip})
    return ftp, http


def test_run_fetch_idempotency_and_reprocessing_detection(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="SP", qtd_competencias=2)
    ftp, http = _build_fake_transports(settings)

    # 1ª execução: baixa todos os 6 arquivos SIH + 3 auxiliares
    res1 = run_fetch(settings, ftp_transport=ftp, http_transport=http)
    assert res1["competencia_referencia"] == "2026-12"
    assert res1["totais"]["sih_baixados"] == 6
    assert res1["totais"]["sih_inalterados"] == 0
    assert res1["totais"]["auxiliares_ok"] == 3
    assert res1["totais"]["catalogo_ingestao_total_registros"] == 6
    assert res1["totais"]["catalogo_ingestao_ativos"] == 6
    downloads_after_run1 = len(ftp.download_calls) + len(http.download_calls)
    assert downloads_after_run1 == 9

    # 2ª execução: nada mudou -> zero novos downloads, zero duplicação no catálogo
    res2 = run_fetch(settings, ftp_transport=ftp, http_transport=http)
    assert res2["totais"]["sih_baixados"] == 0
    assert res2["totais"]["sih_inalterados"] == 6
    assert res2["totais"]["auxiliares_ok"] == 3
    assert all(a["acao"] == "inalterado_sha256" for a in res2["fontes_auxiliares"])
    assert res2["totais"]["catalogo_ingestao_total_registros"] == 6
    assert res2["totais"]["catalogo_ingestao_ativos"] == 6
    assert len(ftp.download_calls) + len(http.download_calls) == downloads_after_run1
    status_after_r2 = MetadataStore(settings.metadata_db_path).get_status_summary()
    assert status_after_r2["ultima_execucao"]["competencias"] == ["202609", "202610"]

    # 3ª execução com force_check=True e bytes iguais: verifica SHA-256 sem duplicar catálogo
    res3 = run_fetch(settings, force_check=True, ftp_transport=ftp, http_transport=http)
    assert res3["totais"]["sih_inalterados"] == 6
    assert all(f["acao"] == "verificado_sha256_igual" for f in res3["arquivos_sih"])
    assert res3["totais"]["catalogo_ingestao_total_registros"] == 6
    assert res3["totais"]["catalogo_ingestao_ativos"] == 6

    # 4ª execução simulando reprocessamento oficial do DATASUS em RJSP2610.dbc
    ftp.dirs[(settings.ftp_host, settings.sih_ftp_dir)]["RJSP2610.dbc"] = (
        b"rj-202610-v2-reprocessado",
        "12-20-26 10:00AM",
    )
    res4 = run_fetch(settings, ftp_transport=ftp, http_transport=http)
    assert res4["totais"]["sih_atualizados"] == 1
    assert res4["totais"]["sih_inalterados"] == 5
    assert res4["totais"]["catalogo_ingestao_total_registros"] == 7
    assert res4["totais"]["catalogo_ingestao_ativos"] == 6


def test_run_fetch_resilient_when_auxiliaries_fail(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, uf="SP", qtd_competencias=2)
    ftp, _ = _build_fake_transports(settings)
    ftp.failing_dirs = {
        (settings.ftp_host, settings.sih_aux_ftp_dir),
        (settings.sigtap_ftp_host, settings.sigtap_ftp_dir),
    }
    http = FakeHttpTransport(payloads={}, fail_all=True)

    res = run_fetch(settings, ftp_transport=ftp, http_transport=http)
    assert res["totais"]["sih_baixados"] == 6
    assert res["totais"]["auxiliares_ok"] == 0
    assert res["totais"]["auxiliares_fallback"] == 3

    store = MetadataStore(settings.metadata_db_path)
    status = store.get_status_summary()
    aux_by_name = {a["fonte"]: a for a in status["fontes_auxiliares"]}
    assert aux_by_name["SIH_TAB_AUX"]["status"] == "fallback_indisponivel"
    assert aux_by_name["SIGTAP_UNIFICADA"]["status"] == "fallback_indisponivel"
    assert aux_by_name["CNES_ESTABELECIMENTOS"]["status"] == "fallback_indisponivel"
    assert status["ultima_execucao"]["status"] == "concluido"


def test_run_fetch_records_missing_files_without_inventing_substitutes(tmp_path: Path) -> None:
    settings = Settings(
        project_root=tmp_path, uf="SP", qtd_competencias=2, incluir_auxiliares=False
    )
    ftp, http = _build_fake_transports(settings)
    # Remove ERSP2610 (opcional -> registra ausência e continua)
    del ftp.dirs[(settings.ftp_host, settings.sih_ftp_dir)]["ERSP2610.dbc"]

    res = run_fetch(
        settings, competencias=["2026-09", "2026-10"], ftp_transport=ftp, http_transport=http
    )
    er_2610 = [
        f for f in res["arquivos_sih"] if f["tipo_arquivo"] == "ER" and f["competencia"] == "202610"
    ][0]
    assert er_2610["status"] == "ausente_no_ftp"
    assert er_2610["caminho_local"] is None
    assert res["totais"]["sih_ausentes"] == 1

    # Competência inexistente 2026-11: obrigatórios RJ/RD ausentes -> erro explícito
    with pytest.raises(MissingMandatoryFilesError) as exc_info:
        run_fetch(settings, competencias=["2026-11"], ftp_transport=ftp, http_transport=http)
    missing_names = {item["nome_arquivo"] for item in exc_info.value.missing_items}
    assert missing_names == {"RJSP2611.dbc", "RDSP2611.dbc"}

    store = MetadataStore(settings.metadata_db_path)
    active_rj_11 = store.get_active_ingestion("RJ", "SP", "202611")
    assert active_rj_11 is not None
    assert active_rj_11["status"] == "ausente_no_ftp"
