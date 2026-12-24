"""Gerenciador assíncrono em background de atualização de dados com trava contra concorrência.

Garante que o botão "Atualizar dados" na interface Web/PWA (ou chamadas via n8n/API):
- não bloqueie o servidor HTTP nem a interface;
- nunca execute duas atualizações simultâneas (retorna conflito 409 com o job ativo);
- exponha progresso, etapa atual, arquivos processados, última atualização e erros.
"""

from __future__ import annotations

import threading
import uuid
from collections.abc import Callable
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any

from datx_aih_fila.config import Settings
from datx_aih_fila.pipeline.runner import ProgressCallback, run_all_pipeline

RefreshRunnerFn = Callable[..., dict[str, Any]]


class RefreshAlreadyRunningError(RuntimeError):
    """Disparado quando já existe uma atualização de pipeline em execução."""

    def __init__(self, current_job: dict[str, Any]) -> None:
        super().__init__(
            f"Já existe uma atualização em andamento (job_id={current_job['job_id']})."
        )
        self.current_job = current_job


class RefreshJobManager:
    """Controla jobs de atualização do pipeline em thread de background com trava exclusiva."""

    def __init__(
        self,
        settings: Settings,
        *,
        runner_fn: RefreshRunnerFn | None = None,
    ) -> None:
        self.settings = settings
        self._runner_fn: RefreshRunnerFn = runner_fn or run_all_pipeline
        self._lock = threading.Lock()
        self._running = False
        self._jobs: dict[str, dict[str, Any]] = {}
        self._latest_job_id: str | None = None

    def _idle_snapshot(self) -> dict[str, Any]:
        return {
            "job_id": None,
            "status": "ocioso",
            "uf": self.settings.uf,
            "competencia_referencia": self.settings.competencia_referencia_iso,
            "incluir_fetch": True,
            "force_check": False,
            "iniciado_em": None,
            "finalizado_em": None,
            "etapa_atual": None,
            "etapa_indice": 0,
            "total_etapas": 0,
            "percentual": 0,
            "mensagem": "Nenhuma atualização disparada nesta sessão da API.",
            "arquivos_processados": 0,
            "etapas_concluidas": [],
            "erros": [],
            "resumo_final": None,
        }

    def get_latest_job(self) -> dict[str, Any]:
        with self._lock:
            if self._latest_job_id is None:
                return self._idle_snapshot()
            return deepcopy(self._jobs[self._latest_job_id])

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            job = self._jobs.get(job_id)
            return deepcopy(job) if job is not None else None

    def start_refresh(
        self,
        *,
        incluir_fetch: bool = True,
        force_check: bool = False,
        competencias: list[str] | None = None,
    ) -> dict[str, Any]:
        """Dispara uma atualização em background ou levanta RefreshAlreadyRunningError."""
        with self._lock:
            if self._running and self._latest_job_id is not None:
                raise RefreshAlreadyRunningError(deepcopy(self._jobs[self._latest_job_id]))

            job_id = f"refresh-{uuid.uuid4().hex[:12]}"
            now_iso = datetime.now(UTC).isoformat()
            total_etapas = 6 if incluir_fetch else 5
            job_state: dict[str, Any] = {
                "job_id": job_id,
                "status": "executando",
                "uf": self.settings.uf,
                "competencia_referencia": self.settings.competencia_referencia_iso,
                "incluir_fetch": incluir_fetch,
                "force_check": force_check,
                "iniciado_em": now_iso,
                "finalizado_em": None,
                "etapa_atual": "fila",
                "etapa_indice": 0,
                "total_etapas": total_etapas,
                "percentual": 0,
                "mensagem": "Atualização iniciada em segundo plano...",
                "arquivos_processados": 0,
                "etapas_concluidas": [],
                "erros": [],
                "resumo_final": None,
            }
            self._jobs[job_id] = job_state
            self._latest_job_id = job_id
            self._running = True
            snapshot = deepcopy(job_state)

        worker = threading.Thread(
            target=self._execute_job,
            args=(job_id, incluir_fetch, force_check, competencias),
            daemon=True,
            name=f"datx-{job_id}",
        )
        worker.start()
        return snapshot

    def _execute_job(
        self,
        job_id: str,
        incluir_fetch: bool,
        force_check: bool,
        competencias: list[str] | None,
    ) -> None:
        def _on_progress(update: dict[str, Any]) -> None:
            with self._lock:
                job = self._jobs.get(job_id)
                if job is None:
                    return
                for field in (
                    "etapa_atual",
                    "etapa_indice",
                    "total_etapas",
                    "percentual",
                    "mensagem",
                    "arquivos_processados",
                    "etapas_concluidas",
                    "erros",
                ):
                    if field in update:
                        job[field] = update[field]

        try:
            progress_cb: ProgressCallback = _on_progress
            resumo = self._runner_fn(
                self.settings,
                competencias=competencias,
                incluir_fetch=incluir_fetch,
                force_check=force_check,
                progress_callback=progress_cb,
            )
            with self._lock:
                job = self._jobs[job_id]
                job["status"] = "concluido"
                job["finalizado_em"] = datetime.now(UTC).isoformat()
                job["percentual"] = 100
                job["etapa_atual"] = "concluido"
                job["arquivos_processados"] = int(
                    resumo.get("arquivos_processados", job["arquivos_processados"])
                )
                job["etapas_concluidas"] = list(
                    resumo.get("etapas_concluidas", job["etapas_concluidas"])
                )
                job["mensagem"] = "Atualização concluída com sucesso."
                job["resumo_final"] = resumo
                self._running = False
        except Exception as exc:
            with self._lock:
                job = self._jobs[job_id]
                job["status"] = "erro"
                job["finalizado_em"] = datetime.now(UTC).isoformat()
                job["mensagem"] = f"Erro durante atualização: {exc}"
                if not any(e.get("mensagem") == str(exc) for e in job["erros"]):
                    job["erros"].append(
                        {
                            "etapa": str(job.get("etapa_atual") or "desconhecida"),
                            "mensagem": str(exc),
                        }
                    )
                self._running = False
