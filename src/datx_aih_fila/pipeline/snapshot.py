"""Exportação do snapshot enxuto da camada Gold para deploy leve (ex.: Render Free).

Copia apenas os artefatos Parquet + resumo JSON necessários para servir 100% da API e
interface Web/PWA sem precisar dos arquivos brutos `.dbc`, Bronze ou Silver no servidor web:
- `fct_aih_rejeitada_ciclo.parquet` (detalhe por hospital e auditoria)
- `mart_fila_operacional.parquet` (fila operacional priorizada, sem PII de paciente)
- `mart_auditoria_match_revisado.parquet` (amostra anonimizada, sem n_aih)
- `gold_quality_summary.json` (resumo de qualidade e reconciliação)

Os 7 marts públicos continuam em `outputs/public/` (100% agregados, sem n_aih/conta_key).
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from datx_aih_fila.config import Settings
from datx_aih_fila.metadata import MetadataStore, compute_sha256
from datx_aih_fila.pipeline.silver import PROHIBITED_PII_COLUMNS

SNAPSHOT_PARQUET_ENTITIES: tuple[str, ...] = (
    "fct_aih_rejeitada_ciclo",
    "mart_fila_operacional",
    "mart_auditoria_match_revisado",
)


def _assert_parquet_has_no_pii(path: Path) -> None:
    cols = {name.lower() for name in pq.read_schema(path).names}
    pii_lower = {c.lower() for c in PROHIBITED_PII_COLUMNS}
    leaked = cols & pii_lower
    if leaked:
        raise ValueError(f"Colunas PII proibidas detectadas em '{path}': {sorted(leaked)}")


def export_deploy_snapshot(settings: Settings) -> dict[str, Any]:
    """Gera ou atualiza de forma idempotente o snapshot Gold em `data/deploy_snapshot/`."""
    store = MetadataStore(settings.metadata_db_path)
    target_dir = settings.deploy_snapshot_dir
    target_dir.mkdir(parents=True, exist_ok=True)

    exported_files: list[dict[str, Any]] = []
    total_bytes = 0

    for entity in SNAPSHOT_PARQUET_ENTITIES:
        rec = store.get_active_gold_transformation(
            entity, settings.uf, settings.competencia_referencia_yyyymm
        )
        if not rec or rec["status"] != "ok":
            raise FileNotFoundError(
                f"Entidade Gold ativa '{entity}' não encontrada para UF={settings.uf}, "
                f"ref={settings.competencia_referencia_iso}. Execute `datx-aih-fila match`."
            )
        src = Path(str(rec["caminho_parquet"]))
        if not src.exists():
            raise FileNotFoundError(f"Arquivo Parquet de origem ausente: {src}")
        _assert_parquet_has_no_pii(src)

        dst = target_dir / f"{entity}.parquet"
        src_sha = compute_sha256(src)
        if dst.exists() and compute_sha256(dst) == src_sha:
            acao = "inalterado_sha256"
        else:
            shutil.copy2(src, dst)
            acao = "atualizado" if dst.exists() else "gerado"

        size = dst.stat().st_size
        total_bytes += size
        exported_files.append(
            {
                "arquivo": dst.name,
                "tamanho_bytes": size,
                "sha256_resumido": src_sha[:12],
                "acao": acao,
            }
        )

    summary_src = settings.gold_dir / "gold_quality_summary.json"
    if not summary_src.exists():
        raise FileNotFoundError(
            f"Resumo Gold não encontrado em '{summary_src}'. Execute `datx-aih-fila match`."
        )
    summary_dst = target_dir / "gold_quality_summary.json"
    sum_sha = compute_sha256(summary_src)
    if summary_dst.exists() and compute_sha256(summary_dst) == sum_sha:
        sum_acao = "inalterado_sha256"
    else:
        shutil.copy2(summary_src, summary_dst)
        sum_acao = "atualizado"
    sum_size = summary_dst.stat().st_size
    total_bytes += sum_size
    exported_files.append(
        {
            "arquivo": summary_dst.name,
            "tamanho_bytes": sum_size,
            "sha256_resumido": sum_sha[:12],
            "acao": sum_acao,
        }
    )

    return {
        "status": "concluido",
        "uf": settings.uf,
        "competencia_referencia": settings.competencia_referencia_iso,
        "diretorio_snapshot": str(target_dir),
        "tamanho_total_bytes": total_bytes,
        "arquivos": exported_files,
        "validacoes": {"zero_pii": True},
    }
