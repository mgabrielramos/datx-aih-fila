# Imagem leve de produção para Render (Free Web Service, 512 MB RAM)
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy \
    UV_NO_DEV=1

# Fonte Unicode DejaVu para geração de PDFs com acentuação PT-BR via fpdf2
RUN apt-get update \
    && apt-get install -y --no-install-recommends fonts-dejavu-core ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Instala uv a partir da imagem oficial
COPY --from=ghcr.io/astral-sh/uv:0.6.14 /uv /usr/local/bin/uv

WORKDIR /app

# Instala dependências Python de forma determinística
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

# Copia código-fonte, marts públicos, relatório e snapshot enxuto da camada Gold
COPY src ./src
COPY outputs/public ./outputs/public
COPY reports ./reports
COPY data/deploy_snapshot ./data/deploy_snapshot

RUN uv sync --frozen --no-dev

# Usuário não-root
RUN useradd --create-home --shell /bin/sh appuser \
    && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000

CMD ["sh", "-c", "exec .venv/bin/uvicorn datx_aih_fila.api.app:app --host 0.0.0.0 --port ${PORT:-8000} --proxy-headers --forwarded-allow-ips='*'"]
