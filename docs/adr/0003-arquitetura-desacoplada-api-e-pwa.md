# ADR 0003: Motor de Dados Desacoplado, API Interna (FastAPI) e Aplicação Web/PWA

- **Status**: Aceita
- **Data**: 2026-12-23
- **Contexto**: A interface principal deve ser uma aplicação Web/PWA instalável, acessível em computador e celular, com filtros interativos, detalhe por hospital, exportação em CSV e PDF, relatório metodológico embutido e botão "Atualizar dados" com acompanhamento de status, progresso e erros — mantendo o motor de dados desacoplado para suportar outros canais futuros (ex.: n8n, integrações com ERP hospitalar ou alertas).

## Decisão

1. **Separação estrita em três módulos**:
   - `datx_aih_fila.pipeline`: motor puro de dados (coleta, conversão, staging, cruzamento, marts e geração do relatório Markdown). Não depende de FastAPI nem do frontend.
   - `datx_aih_fila.api`: API interna HTTP em **FastAPI** consumindo exclusivamente os artefatos Parquet/DuckDB das camadas `gold`/`metadata`/`reports` e disparando execuções do motor de dados em background com estado persistido em `meta_execucoes_pipeline`.
   - `datx_aih_fila.web`: aplicação Web/PWA (HTML/CSS/JS responsivo + `manifest.webmanifest` + Service Worker + ícones instaláveis) que consome exclusivamente a API interna `/api/v1/...`.
2. **Contratos principais da API interna (`/api/v1`)**:
   - `GET /api/v1/status`: última atualização, `competencia_referencia`, arquivos processados, fontes auxiliares, progresso e erros.
   - `GET /api/v1/resumo`: KPIs gerais (com separação obrigatória dos conceitos financeiros e nota contratual) + série por competência.
   - `GET /api/v1/fila`: fila priorizada paginada com busca e filtros (`hospital/cnes`, `municipio`, `procedimento`, `competencia`, `valor_min/max`, `erro`, `faixa_prazo`).
   - `GET /api/v1/hospitais` e `GET /api/v1/hospitais/{cnes}`: agregados e detalhe completo por hospital.
   - `GET /api/v1/procedimentos`: agregados por procedimento realizado.
   - `GET /api/v1/filtros`: domínios disponíveis para popular filtros no frontend.
   - `GET /api/v1/relatorio`: relatório metodológico gerado pelo pipeline (Markdown + metadados de origem).
   - `GET /api/v1/export/csv` e `GET /api/v1/export/pdf`: exportação respeitando os filtros ativos e exibindo explicitamente a `competencia_referencia`.
   - `POST /api/v1/jobs/refresh`: dispara atualização idempotente em background com trava contra concorrência.
3. **Direção visual e ergonômica da interface Web/PWA**:
   - Estética de ferramenta profissional de operação hospitalar: moderna, sóbria, confiável, densa quando necessário e rápida de escanear.
   - Proibições explícitas: sem gradientes chamativos, sem efeito vidro fosco (*glassmorphism*), sem neon, sem sombras exageradas, sem cartões excessivamente arredondados e sem ilustrações genéricas.
   - Fundamentos obrigatórios: tipografia clara com números tabulares (`tabular-nums`) para valores em R\$, códigos CNES/SIGTAP/`N_AIH` e datas; hierarquia limpa; espaçamento consistente; tabelas legíveis de alta densidade controlada; paleta funcional contida para prazo/risco; gráficos limpos; estados de carregamento, vazio e erro bem desenhados.

## Consequências

- O motor de dados continua 100% executável via CLI (ideal para cron, CI e n8n).
- A interface Web/PWA funciona em desktop e celular com opção de instalação na tela inicial, sem acoplar regra de negócio no frontend.
- Novos canais (ex.: bot, webhook n8n, app nativo) podem consumir os mesmos endpoints `/api/v1/...`.
