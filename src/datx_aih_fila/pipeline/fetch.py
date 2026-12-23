"""Coleta idempotente dos arquivos públicos SIH/DATASUS (RJ, RD, ER) e fontes auxiliares.

Fontes obrigatórias (núcleo):
    - RJ{UF}{AA}{MM}.dbc (AIH rejeitada)
    - RD{UF}{AA}{MM}.dbc (AIH reduzida/aprovada)

Fontes enriquecedoras opcionais (resilientes — falhas registram fallback e não derrubam o núcleo):
    - ER{UF}{AA}{MM}.dbc (códigos de erro CO_ERRO das AIHs rejeitadas)
    - SIH_TAB_AUX (TAB_SIH.zip: TCNES, MOTERRO, TB_SIGTAP, municípios e bloqueios)
    - SIGTAP_UNIFICADA (TabelaUnificada_*.zip no ftp2.datasus.gov.br: descrições SIGTAP)
    - CNES_ESTABELECIMENTOS (cnes_estabelecimentos_csv.zip no OpenDataSUS: nomes CNES)
"""

from __future__ import annotations

import ftplib
import os
import re
import time
import zipfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Protocol

import httpx

from datx_aih_fila.competence import format_competence, parse_competence
from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256

_IIS_LINE_RE = re.compile(r"^(\d{2}-\d{2}-\d{2})\s+(\d{2}:\d{2}[AP]M)\s+(<DIR>|\d+)\s+(.+)$")
_UNIX_LINE_RE = re.compile(
    r"^([d\-l][rwxstST\-]{9})\s+\d+\s+\S+\s+\S+\s+(\d+)\s+"
    r"([A-Za-z]{3}\s+\d{1,2}\s+[\d:]{4,5})\s+(.+)$"
)
_SIGTAP_ZIP_RE = re.compile(r"^TabelaUnificada_(\d{6})_v(\d+)\.zip$", re.IGNORECASE)


class MissingMandatoryFilesError(RuntimeError):
    """Erro levantado quando arquivos obrigatórios (RJ ou RD) não existem no FTP oficial."""

    def __init__(self, missing_items: list[dict[str, Any]]) -> None:
        self.missing_items = missing_items
        names = ", ".join(item["nome_arquivo"] for item in missing_items)
        super().__init__(
            f"Arquivos obrigatórios ausentes no FTP oficial DATASUS (sem substituto): {names}"
        )


@dataclass(frozen=True)
class RemoteFileInfo:
    """Metadados de um arquivo listado em servidor FTP."""

    name: str
    size: int
    mtime: str | None = None
    is_dir: bool = False


@dataclass(frozen=True)
class FetchFileResult:
    """Resultado auditável da coleta de um arquivo SIH (.dbc)."""

    competencia: str
    competencia_iso: str
    tipo_arquivo: str
    obrigatorio: bool
    nome_arquivo: str
    url_origem: str
    caminho_local: str | None
    tamanho_bytes: int
    sha256: str
    sha256_resumido: str
    status: str
    acao: str
    registro_alterado: bool
    mensagem: str | None = None


@dataclass(frozen=True)
class FetchAuxResult:
    """Resultado auditável da coleta de uma fonte auxiliar opcional."""

    fonte: str
    obrigatoria: bool
    nome_arquivo: str | None
    url_origem: str | None
    caminho_local: str | None
    tamanho_bytes: int
    sha256: str | None
    sha256_resumido: str
    status: str
    acao: str
    registro_alterado: bool
    itens_no_arquivo: int = 0
    aviso: str | None = None


class FtpTransport(Protocol):
    """Protocolo de transporte FTP para permitir testes determinísticos offline."""

    def list_dir(self, host: str, directory: str, timeout: int) -> list[RemoteFileInfo]: ...

    def download_file(
        self, host: str, directory: str, filename: str, dest: Path, timeout: int
    ) -> None: ...


class HttpTransport(Protocol):
    """Protocolo de transporte HTTP para fontes auxiliares oficiais."""

    def head(self, url: str, timeout: int) -> dict[str, str]: ...

    def download_file(self, url: str, dest: Path, timeout: int) -> None: ...


def parse_ftp_list_line(line: str) -> RemoteFileInfo | None:
    """Interpreta uma linha de resposta FTP LIST nos formatos IIS (Windows) ou Unix."""
    cleaned = line.strip()
    if not cleaned:
        return None

    match_iis = _IIS_LINE_RE.match(cleaned)
    if match_iis:
        date_part, time_part, size_or_dir, name = match_iis.groups()
        is_dir = size_or_dir == "<DIR>"
        size = 0 if is_dir else int(size_or_dir)
        return RemoteFileInfo(
            name=name.strip(),
            size=size,
            mtime=f"{date_part} {time_part}",
            is_dir=is_dir,
        )

    match_unix = _UNIX_LINE_RE.match(cleaned)
    if match_unix:
        perms, size_str, mtime_part, name = match_unix.groups()
        is_dir = perms.startswith("d")
        return RemoteFileInfo(
            name=name.strip(),
            size=int(size_str),
            mtime=" ".join(mtime_part.split()),
            is_dir=is_dir,
        )

    return None


class RealFtpTransport:
    """Cliente FTP passivo com retentativas para os servidores públicos do DATASUS."""

    def __init__(self, max_retries: int = 3, retry_delay: float = 2.0) -> None:
        self.max_retries = max_retries
        self.retry_delay = retry_delay

    def list_dir(self, host: str, directory: str, timeout: int) -> list[RemoteFileInfo]:
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                lines: list[str] = []
                with ftplib.FTP() as ftp:
                    ftp.connect(host=host, port=21, timeout=timeout)
                    ftp.login()
                    ftp.set_pasv(True)
                    ftp.cwd(directory)
                    ftp.retrlines("LIST", lines.append)
                parsed = [item for line in lines if (item := parse_ftp_list_line(line))]
                return parsed
            except Exception as exc:
                last_exc = exc
                if attempt < self.max_retries:
                    time.sleep(self.retry_delay * attempt)
        assert last_exc is not None
        raise last_exc

    def download_file(
        self, host: str, directory: str, filename: str, dest: Path, timeout: int
    ) -> None:
        dest.parent.mkdir(parents=True, exist_ok=True)
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                with ftplib.FTP() as ftp:
                    ftp.connect(host=host, port=21, timeout=timeout)
                    ftp.login()
                    ftp.set_pasv(True)
                    ftp.cwd(directory)
                    with dest.open("wb") as handle:
                        ftp.retrbinary(f"RETR {filename}", handle.write, blocksize=65536)
                return
            except Exception as exc:
                last_exc = exc
                if dest.exists():
                    dest.unlink(missing_ok=True)
                if attempt < self.max_retries:
                    time.sleep(self.retry_delay * attempt)
        assert last_exc is not None
        raise last_exc


class RealHttpTransport:
    """Cliente HTTP streaming com retentativas para fontes auxiliares oficiais."""

    def __init__(self, max_retries: int = 3, retry_delay: float = 2.0) -> None:
        self.max_retries = max_retries
        self.retry_delay = retry_delay

    def head(self, url: str, timeout: int) -> dict[str, str]:
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                with httpx.Client(timeout=timeout, follow_redirects=True) as client:
                    response = client.head(url)
                    response.raise_for_status()
                    return {k.lower(): v for k, v in response.headers.items()}
            except Exception as exc:
                last_exc = exc
                if attempt < self.max_retries:
                    time.sleep(self.retry_delay * attempt)
        assert last_exc is not None
        raise last_exc

    def download_file(self, url: str, dest: Path, timeout: int) -> None:
        dest.parent.mkdir(parents=True, exist_ok=True)
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                with (
                    httpx.Client(timeout=timeout, follow_redirects=True) as client,
                    client.stream("GET", url) as response,
                ):
                    response.raise_for_status()
                    with dest.open("wb") as handle:
                        for chunk in response.iter_bytes(chunk_size=131072):
                            handle.write(chunk)
                return
            except Exception as exc:
                last_exc = exc
                if dest.exists():
                    dest.unlink(missing_ok=True)
                if attempt < self.max_retries:
                    time.sleep(self.retry_delay * attempt)
        assert last_exc is not None
        raise last_exc


def build_sih_filename(tipo: str, uf: str, competencia: str) -> str:
    """Monta o nome oficial DATASUS `{TIPO}{UF}{AA}{MM}.dbc` (ex.: `RJSP2610.dbc`)."""
    comp = parse_competence(competencia)
    return f"{tipo.upper()}{uf.upper()}{comp[2:4]}{comp[4:6]}.dbc"


def discover_latest_competences(
    entries: list[RemoteFileInfo],
    uf: str,
    qtd_competencias: int,
) -> list[str]:
    """Descobre as `qtd_competencias` mais recentes onde RD e RJ existem no FTP."""
    uf_norm = uf.upper()
    pattern = re.compile(rf"^(RD|RJ){uf_norm}(\d{{2}})(\d{{2}})\.dbc$", re.IGNORECASE)
    found: dict[str, set[str]] = {"RD": set(), "RJ": set()}

    for entry in entries:
        if entry.is_dir:
            continue
        match = pattern.match(entry.name)
        if not match:
            continue
        tipo, yy, mm = match.group(1).upper(), int(match.group(2)), int(match.group(3))
        if not (1 <= mm <= 12):
            continue
        year = 2000 + yy if yy < 90 else 1900 + yy
        found[tipo].add(f"{year:04d}{mm:02d}")

    both = sorted(found["RD"] & found["RJ"])
    if not both:
        return []
    return both[-qtd_competencias:]


def select_latest_sigtap_file(entries: list[RemoteFileInfo]) -> RemoteFileInfo | None:
    """Seleciona o arquivo `TabelaUnificada_YYYYMM_v*.zip` mais recente do FTP SIGTAP."""
    candidates: list[tuple[str, str, RemoteFileInfo]] = []
    for entry in entries:
        if entry.is_dir:
            continue
        match = _SIGTAP_ZIP_RE.match(entry.name)
        if match:
            candidates.append((match.group(1), match.group(2), entry))
    if not candidates:
        return None
    candidates.sort(key=lambda item: (item[0], item[1]))
    return candidates[-1][2]


def _short_sha(sha256: str | None) -> str:
    return sha256[:12] if sha256 else "-"


def _fetch_single_sih_file(
    *,
    settings: Settings,
    store: MetadataStore,
    ftp: FtpTransport,
    remote_index: dict[str, RemoteFileInfo],
    tipo: str,
    uf: str,
    competencia: str,
    obrigatorio: bool,
    force_check: bool,
) -> FetchFileResult:
    comp = parse_competence(competencia)
    comp_iso = format_competence(comp)
    expected_name = build_sih_filename(tipo, uf, comp)
    remote = remote_index.get(expected_name.upper())
    url = f"ftp://{settings.ftp_host}{settings.sih_ftp_dir}/{expected_name}"
    local_path = settings.raw_dir / "dbc" / tipo.upper() / uf.upper() / comp / expected_name

    if remote is None:
        msg = (
            f"Arquivo esperado '{expected_name}' não encontrado em "
            f"ftp://{settings.ftp_host}{settings.sih_ftp_dir}/ (nenhum substituto foi utilizado)."
        )
        _, changed = store.record_ingestion(
            tipo_arquivo=tipo,
            uf=uf,
            competencia=comp,
            nome_arquivo=expected_name,
            url_origem=url,
            caminho_local=local_path,
            tamanho_bytes=0,
            sha256="",
            mtime_ftp=None,
            status="ausente_no_ftp",
            mensagem_erro=msg,
        )
        return FetchFileResult(
            competencia=comp,
            competencia_iso=comp_iso,
            tipo_arquivo=tipo.upper(),
            obrigatorio=obrigatorio,
            nome_arquivo=expected_name,
            url_origem=url,
            caminho_local=None,
            tamanho_bytes=0,
            sha256="",
            sha256_resumido="-",
            status="ausente_no_ftp",
            acao="ausente_no_ftp",
            registro_alterado=changed,
            mensagem=msg,
        )

    actual_remote_name = remote.name
    actual_url = f"ftp://{settings.ftp_host}{settings.sih_ftp_dir}/{actual_remote_name}"
    active = store.get_active_ingestion(tipo, uf, comp)

    if (
        not force_check
        and active is not None
        and active["status"] == "ok"
        and local_path.exists()
        and active["tamanho_bytes"] == remote.size
        and (remote.mtime is None or active["mtime_ftp"] == remote.mtime)
    ):
        local_sha = compute_sha256(local_path)
        if local_sha == active["sha256"]:
            return FetchFileResult(
                competencia=comp,
                competencia_iso=comp_iso,
                tipo_arquivo=tipo.upper(),
                obrigatorio=obrigatorio,
                nome_arquivo=expected_name,
                url_origem=actual_url,
                caminho_local=str(local_path),
                tamanho_bytes=local_path.stat().st_size,
                sha256=local_sha,
                sha256_resumido=_short_sha(local_sha),
                status="ok",
                acao="inalterado_sha256",
                registro_alterado=False,
            )

    local_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = local_path.with_suffix(local_path.suffix + ".tmp")
    ftp.download_file(
        host=settings.ftp_host,
        directory=settings.sih_ftp_dir,
        filename=actual_remote_name,
        dest=tmp_path,
        timeout=settings.ftp_timeout_seconds,
    )
    new_sha = compute_sha256(tmp_path)
    new_size = tmp_path.stat().st_size

    if (
        active is not None
        and active["status"] == "ok"
        and active["sha256"] == new_sha
        and local_path.exists()
        and compute_sha256(local_path) == new_sha
    ):
        tmp_path.unlink(missing_ok=True)
        _, changed = store.record_ingestion(
            tipo_arquivo=tipo,
            uf=uf,
            competencia=comp,
            nome_arquivo=expected_name,
            url_origem=actual_url,
            caminho_local=local_path,
            tamanho_bytes=new_size,
            sha256=new_sha,
            mtime_ftp=remote.mtime,
            status="ok",
        )
        return FetchFileResult(
            competencia=comp,
            competencia_iso=comp_iso,
            tipo_arquivo=tipo.upper(),
            obrigatorio=obrigatorio,
            nome_arquivo=expected_name,
            url_origem=actual_url,
            caminho_local=str(local_path),
            tamanho_bytes=new_size,
            sha256=new_sha,
            sha256_resumido=_short_sha(new_sha),
            status="ok",
            acao="verificado_sha256_igual",
            registro_alterado=changed,
        )

    os.replace(tmp_path, local_path)
    had_previous_ok = active is not None and active["status"] == "ok"
    _, changed = store.record_ingestion(
        tipo_arquivo=tipo,
        uf=uf,
        competencia=comp,
        nome_arquivo=expected_name,
        url_origem=actual_url,
        caminho_local=local_path,
        tamanho_bytes=new_size,
        sha256=new_sha,
        mtime_ftp=remote.mtime,
        status="ok",
    )
    acao = "atualizado_reprocessamento" if had_previous_ok else "baixado"
    return FetchFileResult(
        competencia=comp,
        competencia_iso=comp_iso,
        tipo_arquivo=tipo.upper(),
        obrigatorio=obrigatorio,
        nome_arquivo=expected_name,
        url_origem=actual_url,
        caminho_local=str(local_path),
        tamanho_bytes=new_size,
        sha256=new_sha,
        sha256_resumido=_short_sha(new_sha),
        status="ok",
        acao=acao,
        registro_alterado=changed,
    )


def _count_zip_members(zip_path: Path) -> int:
    with zipfile.ZipFile(zip_path, "r") as zf:
        return len(zf.namelist())


def _fetch_aux_ftp_zip(
    *,
    fonte: str,
    host: str,
    directory: str,
    target_filename: str | None,
    select_latest_sigtap: bool,
    dest_dir: Path,
    timeout: int,
    force_check: bool,
    store: MetadataStore,
    ftp: FtpTransport,
) -> FetchAuxResult:
    try:
        entries = ftp.list_dir(host=host, directory=directory, timeout=timeout)
        if select_latest_sigtap:
            remote = select_latest_sigtap_file(entries)
        else:
            assert target_filename is not None
            idx = {e.name.upper(): e for e in entries if not e.is_dir}
            remote = idx.get(target_filename.upper())

        if remote is None:
            aviso = (
                f"Arquivo auxiliar esperado não encontrado em ftp://{host}{directory}/; "
                "pipeline continua sem este enriquecimento."
            )
            changed = store.upsert_auxiliary_source(
                fonte=fonte,
                obrigatoria=False,
                status="fallback_indisponivel",
                url_origem=f"ftp://{host}{directory}/",
                registros_carregados=0,
                aviso=aviso,
            )
            return FetchAuxResult(
                fonte=fonte,
                obrigatoria=False,
                nome_arquivo=target_filename,
                url_origem=f"ftp://{host}{directory}/",
                caminho_local=None,
                tamanho_bytes=0,
                sha256=None,
                sha256_resumido="-",
                status="fallback_indisponivel",
                acao="fallback_indisponivel",
                registro_alterado=changed,
                aviso=aviso,
            )

        url = f"ftp://{host}{directory}/{remote.name}"
        local_path = dest_dir / remote.name
        existing = store.get_auxiliary_source(fonte)

        if (
            not force_check
            and existing is not None
            and existing["status"] == "ok"
            and existing["url_origem"] == url
            and local_path.exists()
            and local_path.stat().st_size == remote.size
        ):
            local_sha = compute_sha256(local_path)
            if local_sha == existing["sha256"]:
                return FetchAuxResult(
                    fonte=fonte,
                    obrigatoria=False,
                    nome_arquivo=remote.name,
                    url_origem=url,
                    caminho_local=str(local_path),
                    tamanho_bytes=local_path.stat().st_size,
                    sha256=local_sha,
                    sha256_resumido=_short_sha(local_sha),
                    status="ok",
                    acao="inalterado_sha256",
                    registro_alterado=False,
                    itens_no_arquivo=int(existing["registros_carregados"]),
                )

        local_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = local_path.with_suffix(local_path.suffix + ".tmp")
        ftp.download_file(
            host=host,
            directory=directory,
            filename=remote.name,
            dest=tmp_path,
            timeout=timeout,
        )
        if not zipfile.is_zipfile(tmp_path):
            tmp_path.unlink(missing_ok=True)
            raise ValueError(f"Arquivo baixado não é um ZIP válido: {remote.name}")

        new_sha = compute_sha256(tmp_path)
        new_size = tmp_path.stat().st_size
        member_count = _count_zip_members(tmp_path)

        if (
            existing is not None
            and existing["status"] == "ok"
            and existing["sha256"] == new_sha
            and local_path.exists()
            and compute_sha256(local_path) == new_sha
        ):
            tmp_path.unlink(missing_ok=True)
            changed = store.upsert_auxiliary_source(
                fonte=fonte,
                obrigatoria=False,
                status="ok",
                url_origem=url,
                caminho_local=local_path,
                sha256=new_sha,
                registros_carregados=member_count,
                aviso=None,
            )
            return FetchAuxResult(
                fonte=fonte,
                obrigatoria=False,
                nome_arquivo=remote.name,
                url_origem=url,
                caminho_local=str(local_path),
                tamanho_bytes=new_size,
                sha256=new_sha,
                sha256_resumido=_short_sha(new_sha),
                status="ok",
                acao="verificado_sha256_igual",
                registro_alterado=changed,
                itens_no_arquivo=member_count,
            )

        os.replace(tmp_path, local_path)
        had_prev = existing is not None and existing["status"] == "ok"
        changed = store.upsert_auxiliary_source(
            fonte=fonte,
            obrigatoria=False,
            status="ok",
            url_origem=url,
            caminho_local=local_path,
            sha256=new_sha,
            registros_carregados=member_count,
            aviso=None,
        )
        return FetchAuxResult(
            fonte=fonte,
            obrigatoria=False,
            nome_arquivo=remote.name,
            url_origem=url,
            caminho_local=str(local_path),
            tamanho_bytes=new_size,
            sha256=new_sha,
            sha256_resumido=_short_sha(new_sha),
            status="ok",
            acao="atualizado_reprocessamento" if had_prev else "baixado",
            registro_alterado=changed,
            itens_no_arquivo=member_count,
        )
    except Exception as exc:
        aviso = (
            f"Falha ao coletar fonte auxiliar '{fonte}' ({type(exc).__name__}: {exc}); "
            "pipeline continua sem este enriquecimento."
        )
        changed = store.upsert_auxiliary_source(
            fonte=fonte,
            obrigatoria=False,
            status="fallback_indisponivel",
            url_origem=f"ftp://{host}{directory}/",
            registros_carregados=0,
            aviso=aviso,
        )
        return FetchAuxResult(
            fonte=fonte,
            obrigatoria=False,
            nome_arquivo=target_filename,
            url_origem=f"ftp://{host}{directory}/",
            caminho_local=None,
            tamanho_bytes=0,
            sha256=None,
            sha256_resumido="-",
            status="fallback_indisponivel",
            acao="fallback_indisponivel",
            registro_alterado=changed,
            aviso=aviso,
        )


def _fetch_aux_http_zip(
    *,
    fonte: str,
    url: str,
    dest_path: Path,
    timeout: int,
    force_check: bool,
    store: MetadataStore,
    http: HttpTransport,
) -> FetchAuxResult:
    try:
        headers = http.head(url, timeout=timeout)
        remote_size = int(headers.get("content-length", "0") or 0)
        existing = store.get_auxiliary_source(fonte)

        if (
            not force_check
            and existing is not None
            and existing["status"] == "ok"
            and existing["url_origem"] == url
            and dest_path.exists()
            and (remote_size == 0 or dest_path.stat().st_size == remote_size)
        ):
            local_sha = compute_sha256(dest_path)
            if local_sha == existing["sha256"]:
                return FetchAuxResult(
                    fonte=fonte,
                    obrigatoria=False,
                    nome_arquivo=dest_path.name,
                    url_origem=url,
                    caminho_local=str(dest_path),
                    tamanho_bytes=dest_path.stat().st_size,
                    sha256=local_sha,
                    sha256_resumido=_short_sha(local_sha),
                    status="ok",
                    acao="inalterado_sha256",
                    registro_alterado=False,
                    itens_no_arquivo=int(existing["registros_carregados"]),
                )

        dest_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = dest_path.with_suffix(dest_path.suffix + ".tmp")
        http.download_file(url=url, dest=tmp_path, timeout=timeout)
        if not zipfile.is_zipfile(tmp_path):
            tmp_path.unlink(missing_ok=True)
            raise ValueError(f"Arquivo baixado não é um ZIP válido: {dest_path.name}")

        new_sha = compute_sha256(tmp_path)
        new_size = tmp_path.stat().st_size
        member_count = _count_zip_members(tmp_path)

        if (
            existing is not None
            and existing["status"] == "ok"
            and existing["sha256"] == new_sha
            and dest_path.exists()
            and compute_sha256(dest_path) == new_sha
        ):
            tmp_path.unlink(missing_ok=True)
            changed = store.upsert_auxiliary_source(
                fonte=fonte,
                obrigatoria=False,
                status="ok",
                url_origem=url,
                caminho_local=dest_path,
                sha256=new_sha,
                registros_carregados=member_count,
                aviso=None,
            )
            return FetchAuxResult(
                fonte=fonte,
                obrigatoria=False,
                nome_arquivo=dest_path.name,
                url_origem=url,
                caminho_local=str(dest_path),
                tamanho_bytes=new_size,
                sha256=new_sha,
                sha256_resumido=_short_sha(new_sha),
                status="ok",
                acao="verificado_sha256_igual",
                registro_alterado=changed,
                itens_no_arquivo=member_count,
            )

        os.replace(tmp_path, dest_path)
        had_prev = existing is not None and existing["status"] == "ok"
        changed = store.upsert_auxiliary_source(
            fonte=fonte,
            obrigatoria=False,
            status="ok",
            url_origem=url,
            caminho_local=dest_path,
            sha256=new_sha,
            registros_carregados=member_count,
            aviso=None,
        )
        return FetchAuxResult(
            fonte=fonte,
            obrigatoria=False,
            nome_arquivo=dest_path.name,
            url_origem=url,
            caminho_local=str(dest_path),
            tamanho_bytes=new_size,
            sha256=new_sha,
            sha256_resumido=_short_sha(new_sha),
            status="ok",
            acao="atualizado_reprocessamento" if had_prev else "baixado",
            registro_alterado=changed,
            itens_no_arquivo=member_count,
        )
    except Exception as exc:
        aviso = (
            f"Falha ao coletar fonte auxiliar '{fonte}' ({type(exc).__name__}: {exc}); "
            "pipeline continua usando fallback (TAB_SIH/TCNES ou código CNES puro)."
        )
        changed = store.upsert_auxiliary_source(
            fonte=fonte,
            obrigatoria=False,
            status="fallback_indisponivel",
            url_origem=url,
            registros_carregados=0,
            aviso=aviso,
        )
        return FetchAuxResult(
            fonte=fonte,
            obrigatoria=False,
            nome_arquivo=dest_path.name,
            url_origem=url,
            caminho_local=None,
            tamanho_bytes=0,
            sha256=None,
            sha256_resumido="-",
            status="fallback_indisponivel",
            acao="fallback_indisponivel",
            registro_alterado=changed,
            aviso=aviso,
        )


def run_fetch(
    settings: Settings,
    *,
    competencias: list[str] | None = None,
    force_check: bool = False,
    ftp_transport: FtpTransport | None = None,
    http_transport: HttpTransport | None = None,
) -> dict[str, Any]:
    """Executa a Etapa 2: coleta idempotente de RJ, RD, ER e fontes auxiliares oficiais."""
    settings.ensure_directories()
    store = MetadataStore(settings.metadata_db_path)
    store.initialize()

    ftp = ftp_transport or RealFtpTransport()
    http = http_transport or RealHttpTransport()

    run_id = store.start_run(
        etapa="fetch",
        uf=settings.uf,
        competencia_referencia=settings.competencia_referencia_iso,
        competencias=[parse_competence(c) for c in competencias] if competencias else [],
    )

    try:
        store.update_run_progress(
            run_id, progresso_pct=5, etapa_atual="fetch:listando_ftp_sih", arquivos_processados=0
        )
        entries = ftp.list_dir(
            host=settings.ftp_host,
            directory=settings.sih_ftp_dir,
            timeout=settings.ftp_timeout_seconds,
        )
        remote_index = {e.name.upper(): e for e in entries if not e.is_dir}

        if competencias:
            target_competences = sorted({parse_competence(c) for c in competencias})
        else:
            target_competences = discover_latest_competences(
                entries=entries,
                uf=settings.uf,
                qtd_competencias=settings.qtd_competencias,
            )

        if not target_competences:
            raise RuntimeError(
                f"Nenhuma competência comum de RD e RJ encontrada para UF={settings.uf} em "
                f"ftp://{settings.ftp_host}{settings.sih_ftp_dir}/."
            )

        store.update_run_competences(run_id, target_competences)

        tipos_sih: list[tuple[str, bool]] = [("RJ", True), ("RD", True)]
        if settings.incluir_er:
            tipos_sih.append(("ER", False))

        total_tasks = len(target_competences) * len(tipos_sih) + (
            3 if settings.incluir_auxiliares else 0
        )
        processed = 0
        sih_results: list[FetchFileResult] = []
        er_ausentes: list[str] = []
        mandatory_missing: list[dict[str, Any]] = []

        for comp in target_competences:
            for tipo, obrigatorio in tipos_sih:
                result = _fetch_single_sih_file(
                    settings=settings,
                    store=store,
                    ftp=ftp,
                    remote_index=remote_index,
                    tipo=tipo,
                    uf=settings.uf,
                    competencia=comp,
                    obrigatorio=obrigatorio,
                    force_check=force_check,
                )
                sih_results.append(result)
                processed += 1
                pct = min(80, 10 + int((processed / max(1, total_tasks)) * 70))
                store.update_run_progress(
                    run_id,
                    progresso_pct=pct,
                    etapa_atual=f"fetch:{result.nome_arquivo}",
                    arquivos_processados=processed,
                )
                if result.status == "ausente_no_ftp":
                    if obrigatorio:
                        mandatory_missing.append(asdict(result))
                    elif tipo == "ER":
                        er_ausentes.append(result.nome_arquivo)

        if settings.incluir_er:
            er_ok = [r for r in sih_results if r.tipo_arquivo == "ER" and r.status == "ok"]
            er_status = "ok" if len(er_ok) == len(target_competences) else "parcial_ou_ausente"
            er_aviso = (
                f"Arquivos ER ausentes no FTP (sem substituto): {', '.join(er_ausentes)}."
                if er_ausentes
                else None
            )
            store.upsert_auxiliary_source(
                fonte="SIH_ER",
                obrigatoria=False,
                status=er_status,
                url_origem=f"ftp://{settings.ftp_host}{settings.sih_ftp_dir}/",
                registros_carregados=len(er_ok),
                aviso=er_aviso,
            )

        aux_results: list[FetchAuxResult] = []
        if settings.incluir_auxiliares:
            store.update_run_progress(
                run_id,
                progresso_pct=82,
                etapa_atual="fetch:aux_sih_tab",
                arquivos_processados=processed,
            )
            aux_results.append(
                _fetch_aux_ftp_zip(
                    fonte="SIH_TAB_AUX",
                    host=settings.ftp_host,
                    directory=settings.sih_aux_ftp_dir,
                    target_filename=settings.sih_aux_filename,
                    select_latest_sigtap=False,
                    dest_dir=settings.aux_dir / "sih_tab",
                    timeout=settings.ftp_timeout_seconds,
                    force_check=force_check,
                    store=store,
                    ftp=ftp,
                )
            )
            processed += 1

            store.update_run_progress(
                run_id,
                progresso_pct=88,
                etapa_atual="fetch:aux_sigtap",
                arquivos_processados=processed,
            )
            aux_results.append(
                _fetch_aux_ftp_zip(
                    fonte="SIGTAP_UNIFICADA",
                    host=settings.sigtap_ftp_host,
                    directory=settings.sigtap_ftp_dir,
                    target_filename=None,
                    select_latest_sigtap=True,
                    dest_dir=settings.aux_dir / "sigtap",
                    timeout=settings.ftp_timeout_seconds,
                    force_check=force_check,
                    store=store,
                    ftp=ftp,
                )
            )
            processed += 1

            store.update_run_progress(
                run_id,
                progresso_pct=94,
                etapa_atual="fetch:aux_cnes",
                arquivos_processados=processed,
            )
            aux_results.append(
                _fetch_aux_http_zip(
                    fonte="CNES_ESTABELECIMENTOS",
                    url=settings.cnes_estabelecimentos_url,
                    dest_path=settings.aux_dir / "cnes" / "cnes_estabelecimentos_csv.zip",
                    timeout=settings.http_timeout_seconds,
                    force_check=force_check,
                    store=store,
                    http=http,
                )
            )
            processed += 1

        total_hist, total_active = store.count_ingestion_rows()
        summary: dict[str, Any] = {
            "run_id": run_id,
            "uf": settings.uf,
            "competencia_referencia": settings.competencia_referencia_iso,
            "competencias": [format_competence(c) for c in target_competences],
            "competencias_yyyymm": target_competences,
            "arquivos_sih": [asdict(r) for r in sih_results],
            "fontes_auxiliares": [asdict(r) for r in aux_results],
            "totais": {
                "sih_esperados": len(sih_results),
                "sih_baixados": sum(1 for r in sih_results if r.acao == "baixado"),
                "sih_inalterados": sum(
                    1
                    for r in sih_results
                    if r.acao in ("inalterado_sha256", "verificado_sha256_igual")
                ),
                "sih_atualizados": sum(
                    1 for r in sih_results if r.acao == "atualizado_reprocessamento"
                ),
                "sih_ausentes": sum(1 for r in sih_results if r.status == "ausente_no_ftp"),
                "auxiliares_ok": sum(1 for r in aux_results if r.status == "ok"),
                "auxiliares_fallback": sum(
                    1 for r in aux_results if r.status == "fallback_indisponivel"
                ),
                "catalogo_ingestao_total_registros": total_hist,
                "catalogo_ingestao_ativos": total_active,
            },
        }

        if mandatory_missing:
            err_msg = (
                f"{len(mandatory_missing)} arquivo(s) obrigatório(s) ausente(s) no FTP: "
                + ", ".join(m["nome_arquivo"] for m in mandatory_missing)
            )
            store.finish_run(
                run_id,
                status="erro",
                arquivos_processados=processed,
                resumo=summary["totais"],
                erro=err_msg,
            )
            raise MissingMandatoryFilesError(mandatory_missing)

        store.finish_run(
            run_id,
            status="concluido",
            arquivos_processados=processed,
            resumo=summary["totais"],
        )
        return summary
    except MissingMandatoryFilesError:
        raise
    except Exception as exc:
        store.finish_run(
            run_id,
            status="erro",
            arquivos_processados=0,
            erro=f"{type(exc).__name__}: {exc}",
        )
        raise
