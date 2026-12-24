/* datx-aih-fila — Aplicação Web/PWA Operacional (Etapa 7)
 * Consome exclusivamente a API interna FastAPI (/api/v1/*), sem duplicar regra de negócio.
 */

(() => {
  "use strict";

  const state = {
    route: "resumo",
    routeParam: null,
    status: null,
    domains: null,
    refreshTimer: null,
    deferredInstallPrompt: null,
    queueCache: [],
    filters: {
      fila: {
        q: "",
        cnes: "",
        municipio: "",
        procedimento: "",
        competencia: "",
        erro: "",
        faixa_prazo: "",
        status_match: "",
        dentro_prazo: "",
        valor_min: "",
        valor_max: "",
        apenas_sem_alerta_rd_anterior: false,
        sort_by: "rank_prioridade",
        sort_dir: "asc",
        page: 1,
        page_size: 25,
      },
      hospitais: {
        q: "",
        municipio: "",
        valor_min: "",
        valor_max: "",
        sort_by: "val_tot_sem_match_exato_no_prazo",
        sort_dir: "desc",
        page: 1,
        page_size: 25,
      },
      municipios: {
        q: "",
        valor_min: "",
        valor_max: "",
        sort_by: "val_tot_sem_match_exato_no_prazo",
        sort_dir: "desc",
        page: 1,
        page_size: 25,
      },
      procedimentos: {
        q: "",
        grupo: "",
        valor_min: "",
        valor_max: "",
        sort_by: "val_tot_sem_match_exato_no_prazo",
        sort_dir: "desc",
        page: 1,
        page_size: 25,
      },
      erros: {
        q: "",
        valor_min: "",
        valor_max: "",
        sort_by: "qtd_rj_total",
        sort_dir: "desc",
        page: 1,
        page_size: 25,
      },
      faixas: {
        dentro_prazo: "",
      },
    },
    mobileFiltersOpen: false,
  };

  const ROUTE_TITLES = {
    resumo: "Resumo executivo",
    fila: "Fila operacional priorizada",
    hospitais: "Hospitais (CNES)",
    hospital: "Detalhe do hospital",
    municipios: "Municípios",
    procedimentos: "Procedimentos (SIGTAP)",
    erros: "Erros de crítica (ER/MOTERRO)",
    faixas: "Faixas de prazo federal estimado",
    qualidade: "Qualidade, auditoria e status",
    relatorio: "Relatório metodológico",
  };

  const FAIXA_LABELS = {
    critico_0_comp: "Crítico (0 comp.)",
    urgente_1_comp: "Urgente (1 comp.)",
    atencao_2_3_comp: "Atenção (2–3 comp.)",
    folga_4_5_comp: "Folga (4–5 comp.)",
    vencido: "Vencido (< 0)",
    vencido_recente_1_comp: "Vencido recente (-1 comp.)",
  };

  const STATUS_MATCH_LABELS = {
    sem_match: "Sem match na janela",
    revisado_sem_exato: "Revisado (isolado)",
    conflito_sem_exato_e_sem_revisado: "Conflito CNES",
    match_exato: "Match exato",
  };

  const CENSURA_LABELS = {
    janela_parcial_3_ou_mais_comp: "Janela 3+ comp.",
    censura_moderada_2_comp: "Censura moderada (2 comp.)",
    censura_alta_1_comp: "Censura alta (1 comp.)",
    censura_total_0_comp: "Censura total (0 comp.)",
  };

  /* ==================== UTILITÁRIOS DE FORMATAÇÃO E SEGURANÇA ==================== */

  function esc(value) {
    if (value === null || value === undefined) return "";
    return String(value)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function fmtInt(val) {
    if (val === null || val === undefined || Number.isNaN(Number(val))) return "0";
    return new Intl.NumberFormat("pt-BR", { maximumFractionDigits: 0 }).format(Number(val));
  }

  function fmtBRL(val) {
    if (val === null || val === undefined || Number.isNaN(Number(val))) return "R$ 0,00";
    return new Intl.NumberFormat("pt-BR", {
      style: "currency",
      currency: "BRL",
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    }).format(Number(val));
  }

  function fmtPct(val) {
    if (val === null || val === undefined || Number.isNaN(Number(val))) return "0,00%";
    return (
      new Intl.NumberFormat("pt-BR", {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
      }).format(Number(val)) + "%"
    );
  }

  function fmtDateTime(iso) {
    if (!iso) return "—";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    return new Intl.DateTimeFormat("pt-BR", {
      dateStyle: "short",
      timeStyle: "short",
    }).format(d);
  }

  function faixaBadge(faixa) {
    const key = String(faixa || "vencido");
    const label = FAIXA_LABELS[key] || key;
    return `<span class="badge badge-${esc(key)}">${esc(label)}</span>`;
  }

  function buildQueryString(paramsObj) {
    const params = new URLSearchParams();
    Object.entries(paramsObj).forEach(([k, v]) => {
      if (v === null || v === undefined || v === "" || v === false) return;
      params.set(k, String(v));
    });
    const qs = params.toString();
    return qs ? `?${qs}` : "";
  }

  function showToast(message, kind = "info") {
    const region = document.getElementById("toast-region");
    if (!region) return;
    const el = document.createElement("div");
    el.className = `toast ${kind === "error" ? "is-error" : kind === "ok" ? "is-ok" : ""}`;
    el.textContent = message;
    region.appendChild(el);
    window.setTimeout(() => el.remove(), 4200);
  }

  async function apiFetch(path, options = {}) {
    const resp = await fetch(path, {
      cache: "no-store",
      headers: { Accept: "application/json", ...(options.headers || {}) },
      ...options,
    });
    let body = null;
    const ct = resp.headers.get("content-type") || "";
    if (ct.includes("application/json")) {
      body = await resp.json();
    }
    if (!resp.ok) {
      if (resp.status === 401 && !path.startsWith("/api/v1/auth/")) {
        window.location.replace("/login");
      }
      const err = new Error(
        (body && body.error && body.error.message) || `Erro HTTP ${resp.status} ao consultar ${path}`
      );
      err.status = resp.status;
      err.code = body && body.error ? body.error.code : "http_error";
      err.payload = body;
      throw err;
    }
    return body;
  }

  /* ==================== CONTEXTO GLOBAL, STATUS E REFRESH JOB ==================== */

  function updateContextBadges(statusData, metaOverride) {
    const uf = (metaOverride && metaOverride.uf) || (statusData && statusData.uf_padrao) || "SP";
    const ref =
      (metaOverride && metaOverride.competencia_referencia) ||
      (statusData && statusData.competencia_referencia_configurada) ||
      "—";
    const rd =
      (metaOverride && metaOverride.ultima_comp_rd_observada) ||
      (statusData && statusData.ultima_comp_rd_observada) ||
      "—";

    const bUf = document.getElementById("badge-uf");
    const bRef = document.getElementById("badge-ref");
    const bRd = document.getElementById("badge-rd");
    const bUpd = document.getElementById("badge-updated");
    const sRef = document.getElementById("sidebar-ref");
    const sRd = document.getElementById("sidebar-rd");

    if (bUf) bUf.textContent = `UF: ${uf}`;
    if (bRef) bRef.textContent = `Ref.: ${ref}`;
    if (bRd && rd !== "—") bRd.textContent = `Último RD: ${rd}`;
    if (sRef) sRef.textContent = ref;
    if (sRd && rd !== "—") sRd.textContent = rd;

    if (bUpd && statusData) {
      const lastExec = statusData.ultima_execucao;
      const lastTs =
        (statusData.job_atualizacao && statusData.job_atualizacao.finalizado_em) ||
        (lastExec &&
          (lastExec.finalizado_em_utc ||
            lastExec.finalizado_em ||
            lastExec.iniciado_em_utc ||
            lastExec.iniciado_em));
      bUpd.textContent = lastTs ? `Atualizado: ${fmtDateTime(lastTs)}` : "Sem execução registrada";
    }
  }

  function renderRefreshBanner(job) {
    const banner = document.getElementById("refresh-banner");
    const btn = document.getElementById("btn-refresh-data");
    const pill = document.getElementById("refresh-status-pill");
    const stageTxt = document.getElementById("refresh-stage-text");
    const filesTxt = document.getElementById("refresh-files-text");
    const pctTxt = document.getElementById("refresh-pct-text");
    const fill = document.getElementById("refresh-progress-fill");
    const bar = document.getElementById("refresh-progressbar");
    const errBox = document.getElementById("refresh-error-box");

    if (!banner || !job) return;
    const status = job.status || "ocioso";

    if (btn) {
      btn.disabled = status === "executando";
      btn.textContent = status === "executando" ? "Atualizando..." : "Atualizar dados";
    }

    if (status === "ocioso") {
      banner.hidden = true;
      return;
    }

    banner.hidden = false;
    const pct = Math.max(0, Math.min(100, Number(job.percentual || 0)));
    if (fill) fill.style.width = `${pct}%`;
    if (bar) bar.setAttribute("aria-valuenow", String(pct));
    if (pctTxt) pctTxt.textContent = `${pct}%`;
    if (filesTxt) filesTxt.textContent = `${fmtInt(job.arquivos_processados || 0)} arq./etapas`;
    if (stageTxt) stageTxt.textContent = job.mensagem || job.etapa_atual || "Processando...";

    if (pill) {
      pill.className = "status-pill";
      if (status === "concluido") {
        pill.classList.add("is-done");
        pill.textContent = "Concluído";
      } else if (status === "erro") {
        pill.classList.add("is-error");
        pill.textContent = "Erro";
      } else {
        pill.textContent = `Executando (${job.etapa_indice || 0}/${job.total_etapas || 6})`;
      }
    }

    if (errBox) {
      if (job.erros && job.erros.length > 0) {
        errBox.hidden = false;
        errBox.innerHTML = job.erros
          .map((e) => `<div><strong>${esc(e.etapa)}:</strong> ${esc(e.mensagem)}</div>`)
          .join("");
      } else {
        errBox.hidden = true;
        errBox.innerHTML = "";
      }
    }
  }

  function stopRefreshPolling() {
    if (state.refreshTimer) {
      window.clearInterval(state.refreshTimer);
      state.refreshTimer = null;
    }
  }

  function startRefreshPolling(jobId) {
    stopRefreshPolling();
    state.refreshTimer = window.setInterval(async () => {
      try {
        const path = jobId ? `/api/v1/jobs/refresh/${encodeURIComponent(jobId)}` : "/api/v1/jobs/refresh";
        const job = await apiFetch(path);
        renderRefreshBanner(job);
        if (job.status === "concluido" || job.status === "erro") {
          stopRefreshPolling();
          if (job.status === "concluido") {
            showToast("Atualização concluída. Recarregando visão atual...", "ok");
            state.domains = null;
            await loadGlobalStatus();
            await renderCurrentRoute();
          } else {
            showToast("A atualização terminou com erro. Verifique os detalhes.", "error");
          }
        }
      } catch (_err) {
        stopRefreshPolling();
      }
    }, 1200);
  }

  async function triggerRefresh() {
    const btn = document.getElementById("btn-refresh-data");
    if (btn) {
      btn.disabled = true;
      btn.textContent = "Iniciando...";
    }
    try {
      const job = await apiFetch("/api/v1/jobs/refresh", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ incluir_fetch: true, force_check: false }),
      });
      renderRefreshBanner(job);
      showToast("Atualização iniciada em segundo plano.", "info");
      startRefreshPolling(job.job_id);
    } catch (err) {
      if (err.status === 409 && err.payload && err.payload.job) {
        renderRefreshBanner(err.payload.job);
        showToast("Já existe uma atualização em andamento.", "info");
        startRefreshPolling(err.payload.job.job_id);
      } else {
        if (btn) {
          btn.disabled = false;
          btn.textContent = "Atualizar dados";
        }
        showToast(err.message || "Falha ao iniciar atualização.", "error");
      }
    }
  }

  async function loadGlobalStatus() {
    try {
      const status = await apiFetch("/api/v1/status");
      state.status = status;
      updateContextBadges(status, null);

      const btnLogout = document.getElementById("btn-logout");
      if (btnLogout) btnLogout.hidden = !status.auth_enabled;

      const btnRefresh = document.getElementById("btn-refresh-data");
      if (btnRefresh && status.allow_web_refresh === false) {
        btnRefresh.disabled = true;
        btnRefresh.textContent = "Atualização via CI";
        btnRefresh.title =
          "Neste plano gratuito (512 MB), a atualização completa roda via GitHub Actions ou CLI local.";
      }

      if (status.job_atualizacao && status.job_atualizacao.status === "executando") {
        renderRefreshBanner(status.job_atualizacao);
        startRefreshPolling(status.job_atualizacao.job_id);
      }
      const off = document.getElementById("offline-banner");
      if (off) off.hidden = true;
    } catch (_err) {
      const off = document.getElementById("offline-banner");
      if (off && !navigator.onLine) off.hidden = false;
    }
  }

  async function ensureFilterDomains() {
    if (state.domains) return state.domains;
    try {
      state.domains = await apiFetch("/api/v1/filtros");
      updateContextBadges(state.status, state.domains.meta);
    } catch (_err) {
      state.domains = null;
    }
    return state.domains;
  }

  /* ==================== GRÁFICOS E ESTADOS REUTILIZÁVEIS ==================== */

  function renderLoading(message = "Carregando dados...") {
    return `
      <div class="state-box" role="status">
        <div class="spinner" aria-hidden="true"></div>
        <p>${esc(message)}</p>
      </div>
    `;
  }

  function renderErrorState(err, retryFnName = "retry") {
    const isNotReady = err && err.status === 503;
    const title = isNotReady
      ? "Camada Gold ainda não materializada"
      : err && err.status === 404
        ? "Registro não encontrado"
        : "Não foi possível carregar os dados";
    const help = isNotReady
      ? "Execute o pipeline (`datx-aih-fila run-all`) ou clique em “Atualizar dados” no topo."
      : err && err.message
        ? err.message
        : "Verifique a conexão com a API interna.";
    return `
      <div class="state-box state-box-error" role="alert">
        <h3>${esc(title)}</h3>
        <p>${esc(help)}</p>
        <div class="filter-actions">
          <button type="button" class="btn btn-secondary btn-sm" data-action="${esc(retryFnName)}">Tentar novamente</button>
          <a href="#resumo" class="btn btn-ghost btn-sm">Ir ao resumo</a>
        </div>
      </div>
    `;
  }

  function renderEmptyState(title, message, resetAction) {
    return `
      <div class="state-box">
        <h3>${esc(title)}</h3>
        <p>${esc(message)}</p>
        ${
          resetAction
            ? `<button type="button" class="btn btn-secondary btn-sm" data-action="${esc(resetAction)}">Limpar filtros</button>`
            : ""
        }
      </div>
    `;
  }

  function renderCohortBars(coortes) {
    if (!coortes || !coortes.length) {
      return `<p class="text-muted">Nenhuma competência disponível.</p>`;
    }
    const maxVal = Math.max(...coortes.map((c) => Number(c.val_tot_rejeitado || 0)), 1);
    const rows = coortes
      .map((c) => {
        const total = Number(c.val_tot_rejeitado || 0);
        const wExato = (Number(c.val_tot_match_exato || 0) / maxVal) * 100;
        const wPrazo = (Number(c.val_tot_sem_match_exato_no_prazo || 0) / maxVal) * 100;
        const wVenc = (Number(c.val_tot_sem_match_exato_vencido || 0) / maxVal) * 100;
        const cens = CENSURA_LABELS[c.nivel_censura_direita] || c.nivel_censura_direita;
        return `
          <div class="bar-row">
            <div class="bar-row-head">
              <div>
                <strong class="mono">${esc(c.competencia_rj_iso)}</strong>
                <span class="text-muted" style="margin-left:6px;font-size:11.5px;">${esc(cens)} · taxa ${fmtPct(c.taxa_recuperacao_exata_pct)}</span>
              </div>
              <div class="num mono">${fmtBRL(total)}</div>
            </div>
            <div class="bar-track" title="Exato: ${fmtBRL(c.val_tot_match_exato)} | No prazo: ${fmtBRL(c.val_tot_sem_match_exato_no_prazo)} | Vencido: ${fmtBRL(c.val_tot_sem_match_exato_vencido)}">
              <div class="bar-seg" style="width:${wExato.toFixed(2)}%;background:#0F766E"></div>
              <div class="bar-seg" style="width:${wPrazo.toFixed(2)}%;background:#0F3D5E"></div>
              <div class="bar-seg" style="width:${wVenc.toFixed(2)}%;background:#94A3B8"></div>
            </div>
          </div>
        `;
      })
      .join("");

    return `
      <div class="chart-legend">
        <span class="legend-item"><span class="legend-swatch" style="background:#0F766E"></span>Recuperado (match_exato)</span>
        <span class="legend-item"><span class="legend-swatch" style="background:#0F3D5E"></span>Sem match_exato no prazo</span>
        <span class="legend-item"><span class="legend-swatch" style="background:#94A3B8"></span>Sem match_exato vencido</span>
      </div>
      <div class="bar-chart-list">${rows}</div>
    `;
  }

  function renderDeadlineBars(faixas) {
    if (!faixas || !faixas.length) {
      return `<p class="text-muted">Nenhuma faixa disponível.</p>`;
    }
    const colors = {
      critico_0_comp: "#B42318",
      urgente_1_comp: "#D97706",
      atencao_2_3_comp: "#1D4ED8",
      folga_4_5_comp: "#059669",
      vencido: "#71717A",
    };
    const maxVal = Math.max(...faixas.map((f) => Number(f.val_tot_sem_match_exato || 0)), 1);
    return `
      <div class="bar-chart-list">
        ${faixas
          .map((f) => {
            const val = Number(f.val_tot_sem_match_exato || 0);
            const pct = (val / maxVal) * 100;
            const color = colors[f.faixa_prazo] || "#475569";
            return `
              <div class="bar-row">
                <div class="bar-row-head">
                  <div>${faixaBadge(f.faixa_prazo)} <span class="text-muted mono" style="margin-left:6px;font-size:11.5px;">${fmtInt(f.qtd_sem_match_exato)} ev.</span></div>
                  <div class="num mono"><strong>${fmtBRL(val)}</strong></div>
                </div>
                <div class="bar-track">
                  <div class="bar-seg" style="width:${pct.toFixed(2)}%;background:${color}"></div>
                </div>
              </div>
            `;
          })
          .join("")}
      </div>
    `;
  }

  function renderPaginationBar(pagination, pageActionPrefix) {
    if (!pagination) return "";
    const { page, total_pages, total_items, has_prev, has_next } = pagination;
    return `
      <div class="pagination-bar">
        <div class="mono">Total: <strong>${fmtInt(total_items)}</strong> registros · Página <strong>${fmtInt(page)}</strong> de <strong>${fmtInt(Math.max(total_pages, 1))}</strong></div>
        <div class="pagination-controls">
          <button type="button" class="btn btn-secondary btn-xs" data-page-target="${esc(pageActionPrefix)}" data-page="${page - 1}" ${has_prev ? "" : "disabled"}>← Anterior</button>
          <button type="button" class="btn btn-secondary btn-xs" data-page-target="${esc(pageActionPrefix)}" data-page="${page + 1}" ${has_next ? "" : "disabled"}>Próxima →</button>
        </div>
      </div>
    `;
  }

  /* ==================== RENDERIZADOR SEGURO DE MARKDOWN (RELATÓRIO) ==================== */

  function renderInlineMarkdown(escapedText) {
    return escapedText
      .replace(/`([^`]+)`/g, "<code>$1</code>")
      .replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>")
      .replace(/\*([^*]+)\*/g, "<em>$1</em>");
  }

  function renderMarkdownToHtml(mdText) {
    const lines = String(mdText || "").split(/\r?\n/);
    const out = [];
    let i = 0;

    while (i < lines.length) {
      const raw = lines[i];
      const trimmed = raw.trim();

      if (!trimmed) {
        i += 1;
        continue;
      }
      if (trimmed === "---") {
        out.push("<hr />");
        i += 1;
        continue;
      }
      if (trimmed.startsWith("### ")) {
        out.push(`<h3>${renderInlineMarkdown(esc(trimmed.slice(4)))}</h3>`);
        i += 1;
        continue;
      }
      if (trimmed.startsWith("## ")) {
        out.push(`<h2>${renderInlineMarkdown(esc(trimmed.slice(3)))}</h2>`);
        i += 1;
        continue;
      }
      if (trimmed.startsWith("# ")) {
        out.push(`<h1>${renderInlineMarkdown(esc(trimmed.slice(2)))}</h1>`);
        i += 1;
        continue;
      }
      if (trimmed.startsWith("> ")) {
        const quoteLines = [];
        while (i < lines.length && lines[i].trim().startsWith("> ")) {
          quoteLines.push(renderInlineMarkdown(esc(lines[i].trim().slice(2))));
          i += 1;
        }
        out.push(`<blockquote>${quoteLines.join("<br />")}</blockquote>`);
        continue;
      }
      if (trimmed.startsWith("|")) {
        const tableLines = [];
        while (i < lines.length && lines[i].trim().startsWith("|")) {
          tableLines.push(lines[i].trim());
          i += 1;
        }
        if (tableLines.length >= 2) {
          const parseRow = (rowStr) =>
            rowStr
              .replace(/^\|/, "")
              .replace(/\|$/, "")
              .split("|")
              .map((c) => renderInlineMarkdown(esc(c.trim())));
          const headers = parseRow(tableLines[0]);
          const bodyRows = tableLines.slice(2).map(parseRow);
          out.push(`
            <div class="table-wrap">
              <table class="data-table">
                <thead><tr>${headers.map((h) => `<th>${h}</th>`).join("")}</tr></thead>
                <tbody>
                  ${bodyRows
                    .map((r) => `<tr>${r.map((c) => `<td>${c}</td>`).join("")}</tr>`)
                    .join("")}
                </tbody>
              </table>
            </div>
          `);
        }
        continue;
      }
      if (/^(\d+\.\s|- )/.test(trimmed)) {
        const isOrdered = /^\d+\.\s/.test(trimmed);
        const tag = isOrdered ? "ol" : "ul";
        const items = [];
        while (i < lines.length && /^(\d+\.\s|- )/.test(lines[i].trim())) {
          const content = lines[i].trim().replace(/^(\d+\.\s|- )/, "");
          items.push(`<li>${renderInlineMarkdown(esc(content))}</li>`);
          i += 1;
        }
        out.push(`<${tag}>${items.join("")}</${tag}>`);
        continue;
      }

      const paraLines = [];
      while (
        i < lines.length &&
        lines[i].trim() &&
        !/^(#{1,3}\s|> |\||---|-\s|\d+\.\s)/.test(lines[i].trim())
      ) {
        paraLines.push(renderInlineMarkdown(esc(lines[i].trim())));
        i += 1;
      }
      out.push(`<p>${paraLines.join(" ")}</p>`);
    }
    return out.join("\n");
  }

  /* ==================== TELAS ==================== */

  async function viewResumo(root) {
    root.innerHTML = renderLoading("Carregando resumo executivo...");
    const data = await apiFetch("/api/v1/resumo");
    updateContextBadges(state.status, data.meta);

    const rec = data.reconciliacao_silver_gold;
    const vals = data.valores_separados_eventos_rj;
    const unicas = data.visao_contas_unicas_deduplicadas;
    const fila = data.fila_operacional_resumo;
    const coortes = data.coortes_por_competencia || [];
    const faixas = data.distribuicao_faixa_prazo || [];

    root.innerHTML = `
      <div class="notice-bar">
        <div><strong>Interpretação financeira obrigatória:</strong> ${esc(data.meta.aviso_impacto_financeiro)}</div>
        <div><strong>Prazo federal estimado (Ref. ${esc(data.meta.competencia_referencia)}):</strong> ${esc(data.meta.aviso_prazo_federal)}</div>
      </div>

      <section aria-label="Indicadores de eventos RJ">
        <div class="kpi-grid">
          <div class="kpi-card">
            <span class="kpi-label">Valor associado rejeitado (RJ)</span>
            <span class="kpi-value">${fmtBRL(vals.val_tot_rejeitado)}</span>
            <span class="kpi-sub">${fmtInt(rec.gold_fato_linhas)} eventos · Silver = Gold (100%)</span>
          </div>
          <div class="kpi-card">
            <span class="kpi-label">Recuperado (match_exato)</span>
            <span class="kpi-value">${fmtBRL(vals.val_tot_match_exato)}</span>
            <span class="kpi-sub">${fmtInt(rec.match_exato)} eventos (${fmtPct((100 * rec.match_exato) / Math.max(rec.gold_fato_linhas, 1))})</span>
          </div>
          <div class="kpi-card kpi-card-highlight">
            <span class="kpi-label">Sem match_exato no prazo federal</span>
            <span class="kpi-value">${fmtBRL(vals.val_tot_sem_match_exato_no_prazo)}</span>
            <span class="kpi-sub">${fmtInt(unicas.contas_sem_match_exato_no_prazo)} contas únicas (${fmtBRL(unicas.val_tot_sem_match_exato_no_prazo_contas_unicas)})</span>
          </div>
          <div class="kpi-card">
            <span class="kpi-label">Sem match_exato vencido (&lt; 0)</span>
            <span class="kpi-value">${fmtBRL(vals.val_tot_sem_match_exato_vencido)}</span>
            <span class="kpi-sub">${fmtInt(unicas.contas_sem_match_exato_vencido)} contas únicas (${fmtBRL(unicas.val_tot_sem_match_exato_vencido_contas_unicas)})</span>
          </div>
        </div>
      </section>

      <section aria-label="Fila operacional e isolamentos">
        <div class="kpi-grid kpi-grid-3">
          <div class="kpi-card kpi-card-highlight">
            <span class="kpi-label">Fila operacional ativa (contas únicas)</span>
            <span class="kpi-value">${fmtInt(fila.qtd_contas_fila)} contas</span>
            <span class="kpi-sub">${fmtBRL(fila.val_tot_fila)} · ${fmtInt(fila.qtd_dentro_prazo)} no prazo + ${fmtInt(fila.qtd_vencido_recente_1_comp)} vencido -1 comp.</span>
          </div>
          <div class="kpi-card">
            <span class="kpi-label">match_aih_cnes_revisado (isolado)</span>
            <span class="kpi-value">${fmtInt(rec.revisado_sem_exato)} eventos</span>
            <span class="kpi-sub">${fmtBRL(vals.val_tot_match_revisado_isolado)} · fora da métrica principal</span>
          </div>
          <div class="kpi-card">
            <span class="kpi-label">conflito_cnes (isolado)</span>
            <span class="kpi-value">${fmtInt(rec.conflito_sem_exato_e_sem_revisado)} eventos</span>
            <span class="kpi-sub">${fmtBRL(vals.val_tot_conflito_cnes_isolado)} · nunca contado como recuperação</span>
          </div>
        </div>
      </section>

      <div class="split-grid">
        <section class="panel">
          <div class="panel-header">
            <div class="panel-title-group">
              <h2 class="panel-title">Coortes por competência RJ (censura à direita)</h2>
              <p class="panel-subtitle">Último RD observado: ${esc(data.meta.ultima_comp_rd_observada || "—")}. Não comparar taxa recente com antiga.</p>
            </div>
          </div>
          <div class="panel-body">${renderCohortBars(coortes)}</div>
        </section>

        <section class="panel">
          <div class="panel-header">
            <div class="panel-title-group">
              <h2 class="panel-title">Sem match_exato por faixa de prazo</h2>
              <p class="panel-subtitle">Portaria SAES/MS nº 1.110/2021 · Ref. ${esc(data.meta.competencia_referencia)}</p>
            </div>
            <a href="#faixas" class="btn btn-secondary btn-xs">Detalhar faixas</a>
          </div>
          <div class="panel-body">${renderDeadlineBars(faixas)}</div>
        </section>
      </div>

      <section class="panel">
        <div class="panel-header">
          <div class="panel-title-group">
            <h2 class="panel-title">Tabela de coortes por competência RJ</h2>
            <p class="panel-subtitle">Fonte: mart_resumo_competencia · Clique em uma competência para filtrar a fila.</p>
          </div>
          <div class="filter-actions">
            <a href="#fila" class="btn btn-primary btn-sm">Abrir fila priorizada</a>
            <a href="/api/v1/export/pdf?escopo=resumo" class="btn btn-secondary btn-sm" download>Exportar PDF</a>
            <a href="#relatorio" class="btn btn-secondary btn-sm">Ver relatório</a>
          </div>
        </div>
        <div class="table-wrap">
          <table class="data-table">
            <thead>
              <tr>
                <th>Comp. RJ</th>
                <th>Janela RD</th>
                <th>Censura à direita</th>
                <th class="num">Total RJ</th>
                <th class="num">match_exato</th>
                <th class="num">Taxa (janela)</th>
                <th class="num">Valor rejeitado</th>
                <th class="num">No prazo (R$)</th>
                <th class="num">Vencido (R$)</th>
              </tr>
            </thead>
            <tbody>
              ${coortes
                .map(
                  (c) => `
                  <tr class="clickable-row" data-jump-fila-comp="${esc(c.competencia_rj_iso)}">
                    <td class="mono"><strong>${esc(c.competencia_rj_iso)}</strong></td>
                    <td class="mono">${fmtInt(c.competencias_futuras_observadas)} comp.</td>
                    <td><span class="badge badge-neutral">${esc(CENSURA_LABELS[c.nivel_censura_direita] || c.nivel_censura_direita)}</span></td>
                    <td class="num">${fmtInt(c.qtd_rj_total)}</td>
                    <td class="num">${fmtInt(c.qtd_match_exato)}</td>
                    <td class="num">${fmtPct(c.taxa_recuperacao_exata_pct)}</td>
                    <td class="num">${fmtBRL(c.val_tot_rejeitado)}</td>
                    <td class="num"><strong>${fmtBRL(c.val_tot_sem_match_exato_no_prazo)}</strong></td>
                    <td class="num">${fmtBRL(c.val_tot_sem_match_exato_vencido)}</td>
                  </tr>
                `
                )
                .join("")}
            </tbody>
          </table>
        </div>
      </section>
    `;

    root.querySelectorAll("[data-jump-fila-comp]").forEach((tr) => {
      tr.addEventListener("click", () => {
        resetQueueFilters();
        state.filters.fila.competencia = tr.getAttribute("data-jump-fila-comp") || "";
        window.location.hash = "#fila";
      });
    });
  }

  function resetQueueFilters() {
    state.filters.fila = {
      q: "",
      cnes: "",
      municipio: "",
      procedimento: "",
      competencia: "",
      erro: "",
      faixa_prazo: "",
      status_match: "",
      dentro_prazo: "",
      valor_min: "",
      valor_max: "",
      apenas_sem_alerta_rd_anterior: false,
      sort_by: "rank_prioridade",
      sort_dir: "asc",
      page: 1,
      page_size: 25,
    };
  }

  function countActiveQueueFilters(f) {
    let n = 0;
    [
      "q",
      "cnes",
      "municipio",
      "procedimento",
      "competencia",
      "erro",
      "faixa_prazo",
      "status_match",
      "dentro_prazo",
      "valor_min",
      "valor_max",
    ].forEach((k) => {
      if (f[k]) n += 1;
    });
    if (f.apenas_sem_alerta_rd_anterior) n += 1;
    return n;
  }

  async function viewFila(root) {
    root.innerHTML = renderLoading("Carregando fila operacional priorizada...");
    const [domains, data] = await Promise.all([
      ensureFilterDomains(),
      apiFetch(`/api/v1/fila${buildQueryString(state.filters.fila)}`),
    ]);
    updateContextBadges(state.status, data.meta);
    state.queueCache = data.items || [];

    const f = state.filters.fila;
    const activeCount = countActiveQueueFilters(f);
    const exportParams = { ...f };
    delete exportParams.page;
    delete exportParams.page_size;
    const csvUrl = `/api/v1/export/csv${buildQueryString(exportParams)}`;
    const tot = data.totais_filtrados;

    const compOptions = (domains && domains.competencias ? domains.competencias : [])
      .map((c) => `<option value="${esc(c)}" ${f.competencia === c ? "selected" : ""}>${esc(c)}</option>`)
      .join("");
    const subfaixas = domains && domains.subfaixas_fila ? domains.subfaixas_fila : [
      "critico_0_comp",
      "urgente_1_comp",
      "atencao_2_3_comp",
      "folga_4_5_comp",
      "vencido_recente_1_comp",
    ];
    const faixaOptions = subfaixas
      .map(
        (sf) =>
          `<option value="${esc(sf)}" ${f.faixa_prazo === sf ? "selected" : ""}>${esc(FAIXA_LABELS[sf] || sf)}</option>`
      )
      .join("");
    const statusOpts = (domains && domains.status_match_fila ? domains.status_match_fila : [
      "sem_match",
      "revisado_sem_exato",
      "conflito_sem_exato_e_sem_revisado",
    ])
      .map(
        (st) =>
          `<option value="${esc(st)}" ${f.status_match === st ? "selected" : ""}>${esc(STATUS_MATCH_LABELS[st] || st)}</option>`
      )
      .join("");

    // Renderiza linhas separando visualmente "dentro do prazo" vs "vencido recente (-1 comp.)"
    const items = data.items || [];
    let renderedExpiredDivider = false;
    const desktopRows = items
      .map((item, idx) => {
        let dividerHtml = "";
        if (!item.dentro_prazo_estimado && !renderedExpiredDivider) {
          renderedExpiredDivider = true;
          dividerHtml = `
            <tr class="row-section-divider">
              <td colspan="8">
                Vencido recente (-1 competência frente a ${esc(data.meta.competencia_referencia)}) — mantido abaixo das contas no prazo apenas para conferência de protocolo pendente no FTP ou justificativa local.
              </td>
            </tr>
          `;
        }
        const rowClass = item.dentro_prazo_estimado ? "clickable-row" : "clickable-row row-expired-recent";
        const alert040006 = item.flag_aprovada_em_rd_anterior
          ? `<span class="badge badge-040006" title="Possível reenvio: AIH já apareceu aprovada em RD anterior (${esc(item.comp_rd_anterior || "")})">040006</span>`
          : "";
        return `
          ${dividerHtml}
          <tr class="${rowClass}" data-queue-idx="${idx}">
            <td class="mono num">#${fmtInt(item.rank_prioridade)}</td>
            <td>
              <div class="cell-tags">
                ${faixaBadge(item.subfaixa_fila)}
                ${alert040006}
              </div>
              <span class="cell-sub mono">Limite ${esc(item.competencia_limite_iso || "—")} (${item.competencias_restantes >= 0 ? "+" : ""}${fmtInt(item.competencias_restantes)}c)</span>
            </td>
            <td>
              <span class="cell-primary">${esc(item.cnes_nome_fantasia || item.cnes)}</span>
              <span class="cell-sub mono">CNES ${esc(item.cnes)} · ${esc(item.municipio_mov_nome || item.munic_mov || "—")}</span>
            </td>
            <td>
              <span class="cell-primary">${esc(item.proc_rea_nome || item.proc_rea || "—")}</span>
              <span class="cell-sub mono">${esc(item.proc_rea || "—")} · IDENT ${esc(item.ident)}</span>
            </td>
            <td>
              <span class="cell-primary mono">${esc(item.er_erro_principal_codigo || "SEM_ER")}</span>
              <span class="cell-sub">${esc(item.er_erro_principal_desc || "Sem crítica ER vinculada")}</span>
            </td>
            <td class="mono">
              <span class="cell-primary">${esc(item.competencia_rj_iso)}</span>
              <span class="cell-sub">Alta ${esc(item.dt_saida || "—")}</span>
            </td>
            <td><span class="badge badge-neutral">${esc(STATUS_MATCH_LABELS[item.status_match] || item.status_match)}</span></td>
            <td class="num">
              <strong class="mono">${fmtBRL(item.val_tot)}</strong>
              <span class="cell-sub mono">AIH ${esc(item.n_aih)}</span>
            </td>
          </tr>
        `;
      })
      .join("");

    let mobileDividerRendered = false;
    const mobileCards = items
      .map((item, idx) => {
        let divHtml = "";
        if (!item.dentro_prazo_estimado && !mobileDividerRendered) {
          mobileDividerRendered = true;
          divHtml = `<div class="queue-card-divider">Vencido recente (-1 competência · conferência de protocolo)</div>`;
        }
        const alert040006 = item.flag_aprovada_em_rd_anterior
          ? `<span class="badge badge-040006">040006</span>`
          : "";
        return `
          ${divHtml}
          <article class="queue-card ${item.dentro_prazo_estimado ? "" : "is-expired-recent"}" data-queue-idx="${idx}">
            <div class="queue-card-top">
              <div class="cell-tags">
                <span class="mono text-muted">#${fmtInt(item.rank_prioridade)}</span>
                ${faixaBadge(item.subfaixa_fila)}
                ${alert040006}
              </div>
              <div class="queue-card-val">${fmtBRL(item.val_tot)}</div>
            </div>
            <div>
              <div class="cell-primary">${esc(item.cnes_nome_fantasia || item.cnes)}</div>
              <div class="cell-sub mono">CNES ${esc(item.cnes)} · ${esc(item.municipio_mov_nome || "—")}</div>
            </div>
            <div class="queue-card-grid">
              <div class="queue-card-kv"><span>Erro principal</span><strong class="mono">${esc(item.er_erro_principal_codigo || "SEM_ER")}</strong></div>
              <div class="queue-card-kv"><span>Comp. RJ / Limite</span><strong class="mono">${esc(item.competencia_rj_iso)} → ${esc(item.competencia_limite_iso || "—")}</strong></div>
              <div class="queue-card-kv"><span>Procedimento</span><span class="mono">${esc(item.proc_rea || "—")}</span></div>
              <div class="queue-card-kv"><span>AIH (operacional)</span><span class="mono">${esc(item.n_aih)}</span></div>
            </div>
          </article>
        `;
      })
      .join("");

    root.innerHTML = `
      <form id="form-fila-filters" class="filter-panel filter-collapsible ${state.mobileFiltersOpen ? "" : "is-collapsed"}">
        <div class="filter-header-mobile">
          <strong>Filtros da fila (${activeCount} ativos)</strong>
          <button type="button" class="btn btn-secondary btn-xs" id="btn-toggle-mobile-filters">
            ${state.mobileFiltersOpen ? "Ocultar filtros" : "Mostrar filtros"}
          </button>
        </div>

        <div class="filter-grid">
          <div class="field">
            <label for="f-q">Busca textual</label>
            <input id="f-q" name="q" type="search" value="${esc(f.q)}" placeholder="Hospital, município, erro, proc. ou n_aih" />
          </div>
          <div class="field">
            <label for="f-cnes">Hospital / CNES</label>
            <input id="f-cnes" name="cnes" type="text" value="${esc(f.cnes)}" placeholder="Ex.: 9491112 ou SOROCABA" />
          </div>
          <div class="field">
            <label for="f-municipio">Município (nome ou IBGE)</label>
            <input id="f-municipio" name="municipio" type="text" value="${esc(f.municipio)}" placeholder="Ex.: SAO PAULO ou 355030" />
          </div>
          <div class="field">
            <label for="f-procedimento">Procedimento (SIGTAP ou nome)</label>
            <input id="f-procedimento" name="procedimento" type="text" value="${esc(f.procedimento)}" placeholder="Ex.: 0303010037" />
          </div>
          <div class="field">
            <label for="f-competencia">Competência RJ</label>
            <select id="f-competencia" name="competencia">
              <option value="">Todas</option>
              ${compOptions}
            </select>
          </div>
          <div class="field">
            <label for="f-erro">Erro (CO_ERRO ou descrição)</label>
            <input id="f-erro" name="erro" type="text" value="${esc(f.erro)}" placeholder="Ex.: 060082 ou HABILITACAO" />
          </div>
          <div class="field">
            <label for="f-faixa">Faixa de prazo</label>
            <select id="f-faixa" name="faixa_prazo">
              <option value="">Todas as faixas da fila</option>
              ${faixaOptions}
            </select>
          </div>
          <div class="field">
            <label for="f-dentro">Dentro / fora do prazo</label>
            <select id="f-dentro" name="dentro_prazo">
              <option value="" ${f.dentro_prazo === "" ? "selected" : ""}>Todos (prazo + vencido -1)</option>
              <option value="true" ${f.dentro_prazo === "true" ? "selected" : ""}>Somente dentro do prazo (&gt;= 0)</option>
              <option value="false" ${f.dentro_prazo === "false" ? "selected" : ""}>Somente vencido recente (-1 comp.)</option>
            </select>
          </div>
          <div class="field">
            <label for="f-status">Status de cruzamento</label>
            <select id="f-status" name="status_match">
              <option value="">Todos</option>
              ${statusOpts}
            </select>
          </div>
          <div class="field">
            <label for="f-vmin">Valor mínimo (R$)</label>
            <input id="f-vmin" name="valor_min" type="number" min="0" step="0.01" value="${esc(f.valor_min)}" placeholder="0,00" />
          </div>
          <div class="field">
            <label for="f-vmax">Valor máximo (R$)</label>
            <input id="f-vmax" name="valor_max" type="number" min="0" step="0.01" value="${esc(f.valor_max)}" placeholder="Sem limite" />
          </div>
          <div class="field">
            <label for="f-sort">Ordenação determinística</label>
            <select id="f-sort" name="sort_pair">
              <option value="rank_prioridade:asc" ${f.sort_by === "rank_prioridade" && f.sort_dir === "asc" ? "selected" : ""}>Prioridade operacional (padrão)</option>
              <option value="val_tot:desc" ${f.sort_by === "val_tot" && f.sort_dir === "desc" ? "selected" : ""}>Maior valor (R$ DESC)</option>
              <option value="val_tot:asc" ${f.sort_by === "val_tot" && f.sort_dir === "asc" ? "selected" : ""}>Menor valor (R$ ASC)</option>
              <option value="competencias_restantes:asc" ${f.sort_by === "competencias_restantes" && f.sort_dir === "asc" ? "selected" : ""}>Menor prazo restante</option>
              <option value="dt_saida:asc" ${f.sort_by === "dt_saida" && f.sort_dir === "asc" ? "selected" : ""}>Alta mais antiga (DT_SAIDA)</option>
              <option value="competencia_rj:desc" ${f.sort_by === "competencia_rj" && f.sort_dir === "desc" ? "selected" : ""}>Competência RJ mais recente</option>
            </select>
          </div>
        </div>

        <div class="filter-footer">
          <label class="checkbox-inline">
            <input type="checkbox" id="f-no040006" name="apenas_sem_alerta_rd_anterior" ${f.apenas_sem_alerta_rd_anterior ? "checked" : ""} />
            Ocultar contas com alerta 040006 (já aprovadas em RD anterior)
          </label>
          <div class="filter-actions">
            <button type="submit" class="btn btn-primary btn-sm" id="btn-apply-fila-filters">Aplicar filtros</button>
            <button type="button" class="btn btn-secondary btn-sm" id="btn-clear-fila-filters">Limpar</button>
            <a href="${esc(csvUrl)}" class="btn btn-secondary btn-sm" id="btn-export-fila-csv" download>Exportar CSV filtrado</a>
          </div>
        </div>
      </form>

      <div class="summary-strip" aria-label="Totais da fila filtrada">
        <div class="summary-chip">
          <span class="summary-chip-label">Contas na seleção</span>
          <span class="summary-chip-value">${fmtInt(tot.qtd_contas)}</span>
          <span class="summary-chip-sub">${fmtBRL(tot.val_tot_filtrado)} associados</span>
        </div>
        <div class="summary-chip">
          <span class="summary-chip-label">Dentro do prazo federal</span>
          <span class="summary-chip-value">${fmtInt(tot.qtd_dentro_prazo)}</span>
          <span class="summary-chip-sub">${fmtBRL(tot.val_tot_dentro_prazo)}</span>
        </div>
        <div class="summary-chip summary-chip-expired">
          <span class="summary-chip-label">Vencido recente (-1 comp.)</span>
          <span class="summary-chip-value">${fmtInt(tot.qtd_vencido_recente_1_comp)}</span>
          <span class="summary-chip-sub">${fmtBRL(tot.val_tot_vencido_recente_1_comp)}</span>
        </div>
        <div class="summary-chip">
          <span class="summary-chip-label">Alertas 040006 na seleção</span>
          <span class="summary-chip-value">${fmtInt(tot.qtd_alerta_aprovada_rd_anterior)}</span>
          <span class="summary-chip-sub">Ordenados ao final de cada faixa</span>
        </div>
      </div>

      ${
        items.length === 0
          ? renderEmptyState(
              "Nenhuma conta encontrada para os filtros aplicados",
              "Ajuste os critérios de busca ou limpe os filtros para visualizar a fila operacional completa.",
              "reset-fila"
            )
          : `
            <section class="panel">
              <div class="panel-header">
                <div class="panel-title-group">
                  <h2 class="panel-title">Fila operacional priorizada (contas únicas sem PII de paciente)</h2>
                  <p class="panel-subtitle">Clique em qualquer linha para abrir o detalhe operacional da conta.</p>
                </div>
              </div>
              <div class="table-wrap desktop-queue-table">
                <table class="data-table">
                  <thead>
                    <tr>
                      <th class="num">Rank</th>
                      <th>Prazo federal</th>
                      <th>Hospital / Município</th>
                      <th>Procedimento (SIGTAP)</th>
                      <th>Erro principal</th>
                      <th>Comp. RJ / Alta</th>
                      <th>Status</th>
                      <th class="num">Valor associado</th>
                    </tr>
                  </thead>
                  <tbody>${desktopRows}</tbody>
                </table>
              </div>
              <div class="mobile-queue-list">${mobileCards}</div>
              ${renderPaginationBar(data.pagination, "fila")}
            </section>
          `
      }
    `;

    const form = document.getElementById("form-fila-filters");
    if (form) {
      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        const fd = new FormData(form);
        f.q = String(fd.get("q") || "").trim();
        f.cnes = String(fd.get("cnes") || "").trim();
        f.municipio = String(fd.get("municipio") || "").trim();
        f.procedimento = String(fd.get("procedimento") || "").trim();
        f.competencia = String(fd.get("competencia") || "").trim();
        f.erro = String(fd.get("erro") || "").trim();
        f.faixa_prazo = String(fd.get("faixa_prazo") || "").trim();
        f.dentro_prazo = String(fd.get("dentro_prazo") || "").trim();
        f.status_match = String(fd.get("status_match") || "").trim();
        f.valor_min = String(fd.get("valor_min") || "").trim();
        f.valor_max = String(fd.get("valor_max") || "").trim();
        f.apenas_sem_alerta_rd_anterior = Boolean(fd.get("apenas_sem_alerta_rd_anterior"));
        const [sb, sd] = String(fd.get("sort_pair") || "rank_prioridade:asc").split(":");
        f.sort_by = sb || "rank_prioridade";
        f.sort_dir = sd || "asc";
        f.page = 1;
        renderCurrentRoute();
      });
    }

    const btnClear = document.getElementById("btn-clear-fila-filters");
    if (btnClear) {
      btnClear.addEventListener("click", () => {
        resetQueueFilters();
        renderCurrentRoute();
      });
    }

    const btnToggleMob = document.getElementById("btn-toggle-mobile-filters");
    if (btnToggleMob) {
      btnToggleMob.addEventListener("click", () => {
        state.mobileFiltersOpen = !state.mobileFiltersOpen;
        form.classList.toggle("is-collapsed", !state.mobileFiltersOpen);
        btnToggleMob.textContent = state.mobileFiltersOpen ? "Ocultar filtros" : "Mostrar filtros";
      });
    }

    root.querySelectorAll("[data-queue-idx]").forEach((el) => {
      el.addEventListener("click", () => {
        const idx = Number(el.getAttribute("data-queue-idx"));
        if (!Number.isNaN(idx) && state.queueCache[idx]) {
          openQueueDetailDrawer(state.queueCache[idx]);
        }
      });
    });

    bindPagination(root, "fila", f);
  }

  function openQueueDetailDrawer(item) {
    const drawer = document.getElementById("detail-drawer");
    const backdrop = document.getElementById("detail-backdrop");
    const title = document.getElementById("detail-drawer-title");
    const body = document.getElementById("detail-drawer-body");
    if (!drawer || !body) return;

    if (title) title.textContent = `Rank #${fmtInt(item.rank_prioridade)} · AIH ${item.n_aih}`;
    body.innerHTML = `
      <div class="cell-tags">
        ${faixaBadge(item.subfaixa_fila)}
        <span class="badge badge-neutral">${esc(STATUS_MATCH_LABELS[item.status_match] || item.status_match)}</span>
        ${
          item.flag_aprovada_em_rd_anterior
            ? `<span class="badge badge-040006">Alerta 040006 · RD anterior ${esc(item.comp_rd_anterior || "")}</span>`
            : ""
        }
      </div>

      ${
        item.flag_aprovada_em_rd_anterior
          ? `<div class="notice-bar notice-bar-caution"><strong>Atenção (040006):</strong> Esta conta já apresentou registro aprovado em RD anterior (${esc(item.comp_rd_anterior || "—")}). Confirme antes de reapresentar para evitar duplicidade.</div>`
          : ""
      }

      <div class="kpi-card kpi-card-highlight">
        <span class="kpi-label">Valor associado na produção SIH/SUS</span>
        <span class="kpi-value">${fmtBRL(item.val_tot)}</span>
        <span class="kpi-sub">Valor associado ≠ perda automática de caixa (depende de contrato/teto MAC/FAEC).</span>
      </div>

      <dl class="detail-dl">
        <div class="detail-dl-item full">
          <dt>Hospital (CNES)</dt>
          <dd><strong>${esc(item.cnes_nome_fantasia || item.cnes)}</strong> · <span class="mono">${esc(item.cnes)}</span> (${esc(item.cnes_esfera_desc || "—")})</dd>
        </div>
        <div class="detail-dl-item">
          <dt>Município</dt>
          <dd>${esc(item.municipio_mov_nome || "—")} <span class="mono text-muted">(${esc(item.munic_mov || "—")})</span></dd>
        </div>
        <div class="detail-dl-item">
          <dt>Chave da conta (conta_key)</dt>
          <dd class="mono">${esc(item.conta_key)}</dd>
        </div>
        <div class="detail-dl-item full">
          <dt>Procedimento realizado (SIGTAP)</dt>
          <dd><span class="mono">${esc(item.proc_rea || "—")}</span> — ${esc(item.proc_rea_nome || "Sem descrição")}<br /><span class="text-muted">${esc(item.proc_rea_grupo_nome || "—")}</span></dd>
        </div>
        <div class="detail-dl-item full">
          <dt>Erro principal (ER / MOTERRO)</dt>
          <dd><strong class="mono">${esc(item.er_erro_principal_codigo || "SEM_ER")}</strong> — ${esc(item.er_erro_principal_desc || "Sem crítica ER vinculada")} (${fmtInt(item.er_qtd_erros || 0)} crítica(s))</dd>
        </div>
        <div class="detail-dl-item">
          <dt>Competência RJ / Ocorrências</dt>
          <dd class="mono">${esc(item.competencia_rj_iso)} (${fmtInt(item.qtd_comp_rj_conta)}x na janela)</dd>
        </div>
        <div class="detail-dl-item">
          <dt>Internação / Alta</dt>
          <dd class="mono">${esc(item.dt_inter || "—")} → ${esc(item.dt_saida || "—")}</dd>
        </div>
        <div class="detail-dl-item">
          <dt>Prazo federal limite (Ref. ${esc(item.competencia_referencia_iso)})</dt>
          <dd class="mono">${esc(item.competencia_limite_iso || "—")} (${item.competencias_restantes >= 0 ? "+" : ""}${fmtInt(item.competencias_restantes)} comp.)</dd>
        </div>
        <div class="detail-dl-item">
          <dt>Bloqueio / Motivo</dt>
          <dd>${esc(item.st_bloq_desc || item.st_bloq || "—")} / ${esc(item.st_mot_blo_desc || item.st_mot_blo || "—")}</dd>
        </div>
      </dl>

      <div class="notice-bar">
        <div>${esc(item.aviso_prazo_federal)}</div>
        <div>${esc(item.aviso_censura_direita)}</div>
      </div>

      <div class="filter-actions">
        <a href="#hospital/${encodeURIComponent(item.cnes)}" class="btn btn-primary btn-sm" id="btn-drawer-open-hospital">Abrir detalhe do hospital</a>
        <button type="button" class="btn btn-secondary btn-sm" id="btn-drawer-filter-cnes">Filtrar fila por este CNES</button>
      </div>
    `;

    const btnHosp = document.getElementById("btn-drawer-open-hospital");
    if (btnHosp) {
      btnHosp.addEventListener("click", () => closeDetailDrawer());
    }
    const btnFilterCnes = document.getElementById("btn-drawer-filter-cnes");
    if (btnFilterCnes) {
      btnFilterCnes.addEventListener("click", () => {
        state.filters.fila.cnes = item.cnes;
        state.filters.fila.page = 1;
        closeDetailDrawer();
        renderCurrentRoute();
      });
    }

    drawer.hidden = false;
    if (backdrop) backdrop.hidden = false;
  }

  function closeDetailDrawer() {
    const drawer = document.getElementById("detail-drawer");
    const backdrop = document.getElementById("detail-backdrop");
    if (drawer) drawer.hidden = true;
    if (backdrop) backdrop.hidden = true;
  }

  async function viewHospitais(root) {
    root.innerHTML = renderLoading("Carregando hospitais (CNES)...");
    const f = state.filters.hospitais;
    const data = await apiFetch(`/api/v1/hospitais${buildQueryString(f)}`);
    updateContextBadges(state.status, data.meta);
    const items = data.items || [];

    root.innerHTML = `
      <form id="form-hosp-filters" class="filter-panel">
        <div class="filter-grid">
          <div class="field">
            <label for="h-q">Busca (CNES, hospital ou município)</label>
            <input id="h-q" name="q" type="search" value="${esc(f.q)}" placeholder="Ex.: SOROCABA ou 9491112" />
          </div>
          <div class="field">
            <label for="h-mun">Município</label>
            <input id="h-mun" name="municipio" type="text" value="${esc(f.municipio)}" placeholder="Nome ou código IBGE" />
          </div>
          <div class="field">
            <label for="h-vmin">Mín. no prazo (R$)</label>
            <input id="h-vmin" name="valor_min" type="number" min="0" step="0.01" value="${esc(f.valor_min)}" />
          </div>
          <div class="field">
            <label for="h-sort">Ordenação</label>
            <select id="h-sort" name="sort_by">
              <option value="val_tot_sem_match_exato_no_prazo" ${f.sort_by === "val_tot_sem_match_exato_no_prazo" ? "selected" : ""}>Valor sem match_exato no prazo</option>
              <option value="val_contas_unicas_fila_no_prazo" ${f.sort_by === "val_contas_unicas_fila_no_prazo" ? "selected" : ""}>Valor fila única no prazo</option>
              <option value="val_tot_rejeitado" ${f.sort_by === "val_tot_rejeitado" ? "selected" : ""}>Valor total rejeitado</option>
              <option value="qtd_rj_total" ${f.sort_by === "qtd_rj_total" ? "selected" : ""}>Quantidade RJ</option>
              <option value="taxa_recuperacao_exata_pct" ${f.sort_by === "taxa_recuperacao_exata_pct" ? "selected" : ""}>Taxa de recuperação exata</option>
            </select>
          </div>
        </div>
        <div class="filter-footer">
          <span class="text-muted">Clique em um hospital para abrir seu painel detalhado.</span>
          <div class="filter-actions">
            <button type="submit" class="btn btn-primary btn-sm">Filtrar</button>
            <button type="button" class="btn btn-secondary btn-sm" id="btn-clear-hosp">Limpar</button>
          </div>
        </div>
      </form>

      ${
        items.length === 0
          ? renderEmptyState("Nenhum hospital encontrado", "Tente ajustar o termo de busca ou o filtro de município.", "reset-hospitais")
          : `
            <section class="panel">
              <div class="table-wrap">
                <table class="data-table">
                  <thead>
                    <tr>
                      <th>CNES</th>
                      <th>Hospital</th>
                      <th>Município</th>
                      <th class="num">RJ total</th>
                      <th class="num">Taxa exata</th>
                      <th class="num">Valor rejeitado</th>
                      <th class="num">No prazo (eventos)</th>
                      <th class="num">Fila única no prazo</th>
                    </tr>
                  </thead>
                  <tbody>
                    ${items
                      .map(
                        (h) => `
                        <tr class="clickable-row" data-open-cnes="${esc(h.cnes)}">
                          <td class="mono"><strong>${esc(h.cnes)}</strong></td>
                          <td>
                            <span class="cell-primary">${esc(h.cnes_nome_fantasia)}</span>
                            <span class="cell-sub">${esc(h.cnes_esfera_desc || "—")}</span>
                          </td>
                          <td>${esc(h.municipio_mov_nome || h.munic_mov || "—")}</td>
                          <td class="num">${fmtInt(h.qtd_rj_total)}</td>
                          <td class="num">${fmtPct(h.taxa_recuperacao_exata_pct)}</td>
                          <td class="num">${fmtBRL(h.val_tot_rejeitado)}</td>
                          <td class="num"><strong>${fmtBRL(h.val_tot_sem_match_exato_no_prazo)}</strong></td>
                          <td class="num">
                            <strong class="mono">${fmtBRL(h.val_contas_unicas_fila_no_prazo)}</strong>
                            <span class="cell-sub mono">${fmtInt(h.qtd_contas_unicas_fila_no_prazo)} contas</span>
                          </td>
                        </tr>
                      `
                      )
                      .join("")}
                  </tbody>
                </table>
              </div>
              ${renderPaginationBar(data.pagination, "hospitais")}
            </section>
          `
      }
    `;

    const form = document.getElementById("form-hosp-filters");
    if (form) {
      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        const fd = new FormData(form);
        f.q = String(fd.get("q") || "").trim();
        f.municipio = String(fd.get("municipio") || "").trim();
        f.valor_min = String(fd.get("valor_min") || "").trim();
        f.sort_by = String(fd.get("sort_by") || "val_tot_sem_match_exato_no_prazo");
        f.page = 1;
        renderCurrentRoute();
      });
    }
    const btnClr = document.getElementById("btn-clear-hosp");
    if (btnClr) {
      btnClr.addEventListener("click", () => {
        f.q = "";
        f.municipio = "";
        f.valor_min = "";
        f.valor_max = "";
        f.page = 1;
        renderCurrentRoute();
      });
    }
    root.querySelectorAll("[data-open-cnes]").forEach((tr) => {
      tr.addEventListener("click", () => {
        window.location.hash = `#hospital/${encodeURIComponent(tr.getAttribute("data-open-cnes") || "")}`;
      });
    });
    bindPagination(root, "hospitais", f);
  }

  async function viewHospitalDetail(root, cnes) {
    root.innerHTML = renderLoading(`Carregando detalhe do CNES ${cnes}...`);
    const data = await apiFetch(`/api/v1/hospitais/${encodeURIComponent(cnes)}`);
    updateContextBadges(state.status, data.meta);

    const h = data.hospital;
    const fila = data.fila_resumo;
    const pageTitle = document.getElementById("page-title");
    if (pageTitle) pageTitle.textContent = `Hospital · CNES ${h.cnes}`;

    root.innerHTML = `
      <div class="panel">
        <div class="panel-header">
          <div class="panel-title-group">
            <h2 class="panel-title">${esc(h.cnes_nome_fantasia)}</h2>
            <p class="panel-subtitle mono">CNES ${esc(h.cnes)} · ${esc(h.municipio_mov_nome || h.munic_mov || "—")} · ${esc(h.cnes_esfera_desc || "—")}</p>
          </div>
          <div class="filter-actions">
            <a href="#hospitais" class="btn btn-ghost btn-sm">← Todos hospitais</a>
            <button type="button" class="btn btn-primary btn-sm" id="btn-hosp-open-fila">Ver fila deste hospital</button>
            <a href="/api/v1/export/pdf?cnes=${encodeURIComponent(h.cnes)}" class="btn btn-secondary btn-sm" download>Exportar PDF</a>
          </div>
        </div>
      </div>

      <div class="kpi-grid">
        <div class="kpi-card">
          <span class="kpi-label">Valor rejeitado (RJ)</span>
          <span class="kpi-value">${fmtBRL(h.val_tot_rejeitado)}</span>
          <span class="kpi-sub">${fmtInt(h.qtd_rj_total)} eventos · ${fmtInt(h.qtd_contas_unicas)} contas únicas</span>
        </div>
        <div class="kpi-card">
          <span class="kpi-label">Recuperado (match_exato)</span>
          <span class="kpi-value">${fmtBRL(h.val_tot_match_exato)}</span>
          <span class="kpi-sub">${fmtInt(h.qtd_match_exato)} eventos (${fmtPct(h.taxa_recuperacao_exata_pct)})</span>
        </div>
        <div class="kpi-card kpi-card-highlight">
          <span class="kpi-label">Fila operacional ativa</span>
          <span class="kpi-value">${fmtInt(fila.qtd_contas_fila)} contas</span>
          <span class="kpi-sub">${fmtBRL(fila.val_tot_fila)} · ${fmtInt(fila.qtd_dentro_prazo)} prazo / ${fmtInt(fila.qtd_vencido_recente_1_comp)} -1c</span>
        </div>
        <div class="kpi-card">
          <span class="kpi-label">Sem match_exato vencido</span>
          <span class="kpi-value">${fmtBRL(h.val_tot_sem_match_exato_vencido)}</span>
          <span class="kpi-sub">${fmtInt(h.qtd_sem_match_exato_vencido)} eventos</span>
        </div>
      </div>

      <div class="split-grid">
        <section class="panel">
          <div class="panel-header"><h3 class="panel-title">Evolução por competência RJ</h3></div>
          <div class="table-wrap">
            <table class="data-table">
              <thead>
                <tr>
                  <th>Comp. RJ</th>
                  <th class="num">RJ</th>
                  <th class="num">Exato</th>
                  <th class="num">No prazo (R$)</th>
                  <th class="num">Vencido (R$)</th>
                </tr>
              </thead>
              <tbody>
                ${(data.por_competencia || [])
                  .map(
                    (c) => `
                    <tr>
                      <td class="mono">${esc(c.competencia_rj_iso)}</td>
                      <td class="num">${fmtInt(c.qtd_rj_total)}</td>
                      <td class="num">${fmtInt(c.qtd_match_exato)}</td>
                      <td class="num"><strong>${fmtBRL(c.val_tot_sem_match_exato_no_prazo)}</strong></td>
                      <td class="num">${fmtBRL(c.val_tot_sem_match_exato_vencido)}</td>
                    </tr>
                  `
                  )
                  .join("")}
              </tbody>
            </table>
          </div>
        </section>

        <section class="panel">
          <div class="panel-header"><h3 class="panel-title">Distribuição por faixa de prazo</h3></div>
          <div class="panel-body">${renderDeadlineBars(data.por_faixa_prazo || [])}</div>
        </section>
      </div>

      <div class="split-grid">
        <section class="panel">
          <div class="panel-header"><h3 class="panel-title">Top procedimentos sem match_exato no prazo</h3></div>
          <div class="table-wrap">
            <table class="data-table">
              <thead>
                <tr><th>SIGTAP</th><th>Procedimento</th><th class="num">RJ</th><th class="num">No prazo (R$)</th></tr>
              </thead>
              <tbody>
                ${(data.top_procedimentos || [])
                  .map(
                    (p) => `
                    <tr>
                      <td class="mono">${esc(p.proc_rea)}</td>
                      <td>${esc(p.proc_rea_nome)}</td>
                      <td class="num">${fmtInt(p.qtd_rj_total)}</td>
                      <td class="num"><strong>${fmtBRL(p.val_tot_sem_match_exato_no_prazo)}</strong></td>
                    </tr>
                  `
                  )
                  .join("")}
              </tbody>
            </table>
          </div>
        </section>

        <section class="panel">
          <div class="panel-header"><h3 class="panel-title">Top erros (ER / MOTERRO)</h3></div>
          <div class="table-wrap">
            <table class="data-table">
              <thead>
                <tr><th>Código</th><th>Descrição</th><th class="num">RJ</th><th class="num">No prazo (R$)</th></tr>
              </thead>
              <tbody>
                ${(data.top_erros || [])
                  .map(
                    (e) => `
                    <tr>
                      <td class="mono"><strong>${esc(e.co_erro_principal)}</strong></td>
                      <td>${esc(e.co_erro_principal_desc)}</td>
                      <td class="num">${fmtInt(e.qtd_rj_total)}</td>
                      <td class="num"><strong>${fmtBRL(e.val_tot_sem_match_exato_no_prazo)}</strong></td>
                    </tr>
                  `
                  )
                  .join("")}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    `;

    const btnOpenFila = document.getElementById("btn-hosp-open-fila");
    if (btnOpenFila) {
      btnOpenFila.addEventListener("click", () => {
        resetQueueFilters();
        state.filters.fila.cnes = h.cnes;
        window.location.hash = "#fila";
      });
    }
  }

  async function viewMunicipios(root) {
    root.innerHTML = renderLoading("Carregando municípios...");
    const f = state.filters.municipios;
    const data = await apiFetch(`/api/v1/municipios${buildQueryString(f)}`);
    updateContextBadges(state.status, data.meta);
    const items = data.items || [];

    root.innerHTML = `
      <form id="form-mun-filters" class="filter-panel">
        <div class="filter-grid filter-grid-compact">
          <div class="field">
            <label for="m-q">Buscar município (nome ou IBGE)</label>
            <input id="m-q" name="q" type="search" value="${esc(f.q)}" placeholder="Ex.: CAMPINAS ou 350950" />
          </div>
          <div class="field">
            <label for="m-vmin">Mín. no prazo (R$)</label>
            <input id="m-vmin" name="valor_min" type="number" min="0" step="0.01" value="${esc(f.valor_min)}" />
          </div>
          <div class="field">
            <label for="m-sort">Ordenação</label>
            <select id="m-sort" name="sort_by">
              <option value="val_tot_sem_match_exato_no_prazo" ${f.sort_by === "val_tot_sem_match_exato_no_prazo" ? "selected" : ""}>Valor no prazo</option>
              <option value="val_tot_rejeitado" ${f.sort_by === "val_tot_rejeitado" ? "selected" : ""}>Valor rejeitado</option>
              <option value="qtd_rj_total" ${f.sort_by === "qtd_rj_total" ? "selected" : ""}>Quantidade RJ</option>
              <option value="qtd_hospitais_distintos" ${f.sort_by === "qtd_hospitais_distintos" ? "selected" : ""}>Qtd. hospitais</option>
            </select>
          </div>
        </div>
        <div class="filter-footer">
          <span class="text-muted">Clique em um município para filtrar a fila operacional.</span>
          <div class="filter-actions">
            <button type="submit" class="btn btn-primary btn-sm">Filtrar</button>
            <button type="button" class="btn btn-secondary btn-sm" id="btn-clear-mun">Limpar</button>
          </div>
        </div>
      </form>

      ${
        items.length === 0
          ? renderEmptyState("Nenhum município encontrado", "Ajuste os critérios de busca.", "reset-municipios")
          : `
            <section class="panel">
              <div class="table-wrap">
                <table class="data-table">
                  <thead>
                    <tr>
                      <th>IBGE (6)</th>
                      <th>Município</th>
                      <th class="num">Hospitais</th>
                      <th class="num">RJ total</th>
                      <th class="num">match_exato</th>
                      <th class="num">Valor rejeitado</th>
                      <th class="num">No prazo (R$)</th>
                      <th class="num">Vencido (R$)</th>
                    </tr>
                  </thead>
                  <tbody>
                    ${items
                      .map(
                        (m) => `
                        <tr class="clickable-row" data-jump-mun="${esc(m.munic_mov)}">
                          <td class="mono">${esc(m.munic_mov)}</td>
                          <td><strong>${esc(m.municipio_mov_nome)}</strong></td>
                          <td class="num">${fmtInt(m.qtd_hospitais_distintos)}</td>
                          <td class="num">${fmtInt(m.qtd_rj_total)}</td>
                          <td class="num">${fmtInt(m.qtd_match_exato)}</td>
                          <td class="num">${fmtBRL(m.val_tot_rejeitado)}</td>
                          <td class="num"><strong>${fmtBRL(m.val_tot_sem_match_exato_no_prazo)}</strong></td>
                          <td class="num">${fmtBRL(m.val_tot_sem_match_exato_vencido)}</td>
                        </tr>
                      `
                      )
                      .join("")}
                  </tbody>
                </table>
              </div>
              ${renderPaginationBar(data.pagination, "municipios")}
            </section>
          `
      }
    `;

    const form = document.getElementById("form-mun-filters");
    if (form) {
      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        const fd = new FormData(form);
        f.q = String(fd.get("q") || "").trim();
        f.valor_min = String(fd.get("valor_min") || "").trim();
        f.sort_by = String(fd.get("sort_by") || "val_tot_sem_match_exato_no_prazo");
        f.page = 1;
        renderCurrentRoute();
      });
    }
    const btnClr = document.getElementById("btn-clear-mun");
    if (btnClr) {
      btnClr.addEventListener("click", () => {
        f.q = "";
        f.valor_min = "";
        f.page = 1;
        renderCurrentRoute();
      });
    }
    root.querySelectorAll("[data-jump-mun]").forEach((tr) => {
      tr.addEventListener("click", () => {
        resetQueueFilters();
        state.filters.fila.municipio = tr.getAttribute("data-jump-mun") || "";
        window.location.hash = "#fila";
      });
    });
    bindPagination(root, "municipios", f);
  }

  async function viewProcedimentos(root) {
    root.innerHTML = renderLoading("Carregando procedimentos (SIGTAP)...");
    const f = state.filters.procedimentos;
    const data = await apiFetch(`/api/v1/procedimentos${buildQueryString(f)}`);
    updateContextBadges(state.status, data.meta);
    const items = data.items || [];

    root.innerHTML = `
      <form id="form-proc-filters" class="filter-panel">
        <div class="filter-grid">
          <div class="field">
            <label for="p-q">Buscar procedimento (SIGTAP ou nome)</label>
            <input id="p-q" name="q" type="search" value="${esc(f.q)}" placeholder="Ex.: ANGIOPLASTIA ou 040603" />
          </div>
          <div class="field">
            <label for="p-grupo">Grupo SIGTAP</label>
            <input id="p-grupo" name="grupo" type="text" value="${esc(f.grupo)}" placeholder="Ex.: 03, 04 ou Cirúrgicos" />
          </div>
          <div class="field">
            <label for="p-vmin">Mín. no prazo (R$)</label>
            <input id="p-vmin" name="valor_min" type="number" min="0" step="0.01" value="${esc(f.valor_min)}" />
          </div>
          <div class="field">
            <label for="p-sort">Ordenação</label>
            <select id="p-sort" name="sort_by">
              <option value="val_tot_sem_match_exato_no_prazo" ${f.sort_by === "val_tot_sem_match_exato_no_prazo" ? "selected" : ""}>Valor no prazo</option>
              <option value="val_tot_rejeitado" ${f.sort_by === "val_tot_rejeitado" ? "selected" : ""}>Valor rejeitado</option>
              <option value="qtd_rj_total" ${f.sort_by === "qtd_rj_total" ? "selected" : ""}>Quantidade RJ</option>
              <option value="taxa_recuperacao_exata_pct" ${f.sort_by === "taxa_recuperacao_exata_pct" ? "selected" : ""}>Taxa exata</option>
            </select>
          </div>
        </div>
        <div class="filter-footer">
          <span class="text-muted">Clique em um procedimento para abrir a fila filtrada por SIGTAP.</span>
          <div class="filter-actions">
            <button type="submit" class="btn btn-primary btn-sm">Filtrar</button>
            <button type="button" class="btn btn-secondary btn-sm" id="btn-clear-proc">Limpar</button>
          </div>
        </div>
      </form>

      ${
        items.length === 0
          ? renderEmptyState("Nenhum procedimento encontrado", "Ajuste os critérios de busca.", "reset-procedimentos")
          : `
            <section class="panel">
              <div class="table-wrap">
                <table class="data-table">
                  <thead>
                    <tr>
                      <th>PROC_REA</th>
                      <th>Procedimento (SIGTAP)</th>
                      <th>Grupo</th>
                      <th class="num">RJ total</th>
                      <th class="num">Taxa exata</th>
                      <th class="num">Valor rejeitado</th>
                      <th class="num">No prazo (R$)</th>
                    </tr>
                  </thead>
                  <tbody>
                    ${items
                      .map(
                        (p) => `
                        <tr class="clickable-row" data-jump-proc="${esc(p.proc_rea)}">
                          <td class="mono"><strong>${esc(p.proc_rea)}</strong></td>
                          <td>${esc(p.proc_rea_nome)}</td>
                          <td class="text-secondary">${esc(p.proc_rea_grupo_nome || "—")}</td>
                          <td class="num">${fmtInt(p.qtd_rj_total)}</td>
                          <td class="num">${fmtPct(p.taxa_recuperacao_exata_pct)}</td>
                          <td class="num">${fmtBRL(p.val_tot_rejeitado)}</td>
                          <td class="num"><strong>${fmtBRL(p.val_tot_sem_match_exato_no_prazo)}</strong></td>
                        </tr>
                      `
                      )
                      .join("")}
                  </tbody>
                </table>
              </div>
              ${renderPaginationBar(data.pagination, "procedimentos")}
            </section>
          `
      }
    `;

    const form = document.getElementById("form-proc-filters");
    if (form) {
      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        const fd = new FormData(form);
        f.q = String(fd.get("q") || "").trim();
        f.grupo = String(fd.get("grupo") || "").trim();
        f.valor_min = String(fd.get("valor_min") || "").trim();
        f.sort_by = String(fd.get("sort_by") || "val_tot_sem_match_exato_no_prazo");
        f.page = 1;
        renderCurrentRoute();
      });
    }
    const btnClr = document.getElementById("btn-clear-proc");
    if (btnClr) {
      btnClr.addEventListener("click", () => {
        f.q = "";
        f.grupo = "";
        f.valor_min = "";
        f.page = 1;
        renderCurrentRoute();
      });
    }
    root.querySelectorAll("[data-jump-proc]").forEach((tr) => {
      tr.addEventListener("click", () => {
        resetQueueFilters();
        state.filters.fila.procedimento = tr.getAttribute("data-jump-proc") || "";
        window.location.hash = "#fila";
      });
    });
    bindPagination(root, "procedimentos", f);
  }

  async function viewErros(root) {
    root.innerHTML = renderLoading("Carregando códigos de erro (ER/MOTERRO)...");
    const f = state.filters.erros;
    const data = await apiFetch(`/api/v1/erros${buildQueryString(f)}`);
    updateContextBadges(state.status, data.meta);
    const items = data.items || [];

    root.innerHTML = `
      <form id="form-err-filters" class="filter-panel">
        <div class="filter-grid filter-grid-compact">
          <div class="field">
            <label for="e-q">Buscar código CO_ERRO ou descrição</label>
            <input id="e-q" name="q" type="search" value="${esc(f.q)}" placeholder="Ex.: 060082 ou CBO" />
          </div>
          <div class="field">
            <label for="e-vmin">Valor rejeitado mínimo (R$)</label>
            <input id="e-vmin" name="valor_min" type="number" min="0" step="0.01" value="${esc(f.valor_min)}" />
          </div>
          <div class="field">
            <label for="e-sort">Ordenação</label>
            <select id="e-sort" name="sort_by">
              <option value="qtd_rj_total" ${f.sort_by === "qtd_rj_total" ? "selected" : ""}>Volume (RJ total)</option>
              <option value="val_tot_sem_match_exato_no_prazo" ${f.sort_by === "val_tot_sem_match_exato_no_prazo" ? "selected" : ""}>Valor no prazo</option>
              <option value="val_tot_rejeitado" ${f.sort_by === "val_tot_rejeitado" ? "selected" : ""}>Valor rejeitado</option>
              <option value="taxa_recuperacao_exata_pct" ${f.sort_by === "taxa_recuperacao_exata_pct" ? "selected" : ""}>Taxa exata</option>
            </select>
          </div>
        </div>
        <div class="filter-footer">
          <span class="text-muted">Clique em um erro para filtrar a fila operacional.</span>
          <div class="filter-actions">
            <button type="submit" class="btn btn-primary btn-sm">Filtrar</button>
            <button type="button" class="btn btn-secondary btn-sm" id="btn-clear-err">Limpar</button>
          </div>
        </div>
      </form>

      ${
        items.length === 0
          ? renderEmptyState("Nenhum código de erro encontrado", "Ajuste os critérios de busca.", "reset-erros")
          : `
            <section class="panel">
              <div class="table-wrap">
                <table class="data-table">
                  <thead>
                    <tr>
                      <th>CO_ERRO</th>
                      <th>Descrição (MOTERRO)</th>
                      <th class="num">RJ total</th>
                      <th class="num">match_exato</th>
                      <th class="num">Taxa exata</th>
                      <th class="num">Valor rejeitado</th>
                      <th class="num">No prazo (R$)</th>
                    </tr>
                  </thead>
                  <tbody>
                    ${items
                      .map(
                        (e) => `
                        <tr class="clickable-row" data-jump-erro="${esc(e.co_erro_principal)}">
                          <td class="mono"><strong>${esc(e.co_erro_principal)}</strong></td>
                          <td>${esc(e.co_erro_principal_desc)}</td>
                          <td class="num">${fmtInt(e.qtd_rj_total)}</td>
                          <td class="num">${fmtInt(e.qtd_match_exato)}</td>
                          <td class="num">${fmtPct(e.taxa_recuperacao_exata_pct)}</td>
                          <td class="num">${fmtBRL(e.val_tot_rejeitado)}</td>
                          <td class="num"><strong>${fmtBRL(e.val_tot_sem_match_exato_no_prazo)}</strong></td>
                        </tr>
                      `
                      )
                      .join("")}
                  </tbody>
                </table>
              </div>
              ${renderPaginationBar(data.pagination, "erros")}
            </section>
          `
      }
    `;

    const form = document.getElementById("form-err-filters");
    if (form) {
      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        const fd = new FormData(form);
        f.q = String(fd.get("q") || "").trim();
        f.valor_min = String(fd.get("valor_min") || "").trim();
        f.sort_by = String(fd.get("sort_by") || "qtd_rj_total");
        f.page = 1;
        renderCurrentRoute();
      });
    }
    const btnClr = document.getElementById("btn-clear-err");
    if (btnClr) {
      btnClr.addEventListener("click", () => {
        f.q = "";
        f.valor_min = "";
        f.page = 1;
        renderCurrentRoute();
      });
    }
    root.querySelectorAll("[data-jump-erro]").forEach((tr) => {
      tr.addEventListener("click", () => {
        const code = tr.getAttribute("data-jump-erro") || "";
        if (code && code !== "SEM_ER") {
          resetQueueFilters();
          state.filters.fila.erro = code;
          window.location.hash = "#fila";
        }
      });
    });
    bindPagination(root, "erros", f);
  }

  async function viewFaixas(root) {
    root.innerHTML = renderLoading("Carregando faixas de prazo federal estimado...");
    const f = state.filters.faixas;
    const data = await apiFetch(`/api/v1/faixas-prazo${buildQueryString(f)}`);
    updateContextBadges(state.status, data.meta);
    const items = data.items || [];

    root.innerHTML = `
      <div class="notice-bar">
        <div><strong>Base normativa:</strong> ${esc(data.meta.aviso_prazo_federal)}</div>
        <div>Regra: <code>competencia_limite = mês(dt_saida) + 5 meses</code> comparada à competência de referência <strong>${esc(data.meta.competencia_referencia)}</strong>.</div>
      </div>

      <div class="filter-panel">
        <div class="filter-actions">
          <button type="button" class="btn ${f.dentro_prazo === "" ? "btn-primary" : "btn-secondary"} btn-sm" data-faixa-filter="">Todas as faixas</button>
          <button type="button" class="btn ${f.dentro_prazo === "true" ? "btn-primary" : "btn-secondary"} btn-sm" data-faixa-filter="true">Somente dentro do prazo</button>
          <button type="button" class="btn ${f.dentro_prazo === "false" ? "btn-primary" : "btn-secondary"} btn-sm" data-faixa-filter="false">Somente vencido</button>
        </div>
      </div>

      <section class="panel">
        <div class="panel-header"><h2 class="panel-title">Distribuição visual — Valor sem match_exato</h2></div>
        <div class="panel-body">${renderDeadlineBars(items)}</div>
      </section>

      <section class="panel">
        <div class="table-wrap">
          <table class="data-table">
            <thead>
              <tr>
                <th>Faixa de prazo</th>
                <th>No prazo federal?</th>
                <th class="num">Total RJ</th>
                <th class="num">match_exato</th>
                <th class="num">Sem match_exato</th>
                <th class="num">Valor rejeitado</th>
                <th class="num">Valor sem match_exato</th>
              </tr>
            </thead>
            <tbody>
              ${items
                .map(
                  (it) => `
                  <tr class="clickable-row" data-jump-faixa="${esc(it.faixa_prazo)}">
                    <td>${faixaBadge(it.faixa_prazo)}</td>
                    <td>${it.dentro_prazo_estimado ? '<span class="badge badge-ok">Sim</span>' : '<span class="badge badge-neutral">Não</span>'}</td>
                    <td class="num">${fmtInt(it.qtd_rj_total)}</td>
                    <td class="num">${fmtInt(it.qtd_match_exato)}</td>
                    <td class="num"><strong>${fmtInt(it.qtd_sem_match_exato)}</strong></td>
                    <td class="num">${fmtBRL(it.val_tot_rejeitado)}</td>
                    <td class="num"><strong>${fmtBRL(it.val_tot_sem_match_exato)}</strong></td>
                  </tr>
                `
                )
                .join("")}
            </tbody>
          </table>
        </div>
      </section>
    `;

    root.querySelectorAll("[data-faixa-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        f.dentro_prazo = btn.getAttribute("data-faixa-filter") || "";
        renderCurrentRoute();
      });
    });
    root.querySelectorAll("[data-jump-faixa]").forEach((tr) => {
      tr.addEventListener("click", () => {
        resetQueueFilters();
        const fx = tr.getAttribute("data-jump-faixa") || "";
        state.filters.fila.faixa_prazo = fx === "vencido" ? "vencido_recente_1_comp" : fx;
        window.location.hash = "#fila";
      });
    });
  }

  async function viewQualidade(root) {
    root.innerHTML = renderLoading("Carregando status do pipeline e auditoria Gold...");
    const [status, qual] = await Promise.all([
      apiFetch("/api/v1/status"),
      apiFetch("/api/v1/qualidade"),
    ]);
    state.status = status;
    updateContextBadges(status, qual.meta);

    const q = qual.qualidade_cruzamento;
    const rev = qual.amostra_anonimizada_match_revisado || [];
    const job = status.job_atualizacao || {};
    const lastExec = status.ultima_execucao || {};

    root.innerHTML = `
      <div class="kpi-grid">
        <div class="kpi-card">
          <span class="kpi-label">Arquivos coletados ativos</span>
          <span class="kpi-value">${fmtInt(status.total_arquivos_ativos || 0)}</span>
          <span class="kpi-sub">Bronze: ${fmtInt(status.total_bronze_ativos || 0)} · Silver: ${fmtInt(status.total_silver_ativos || 0)} · Gold: ${fmtInt(status.total_gold_ativos || 0)}</span>
        </div>
        <div class="kpi-card">
          <span class="kpi-label">Última execução catalogada</span>
          <span class="kpi-value">${esc(lastExec.etapa || "—")}</span>
          <span class="kpi-sub">${fmtDateTime(lastExec.finalizado_em_utc || lastExec.finalizado_em || lastExec.iniciado_em_utc || lastExec.iniciado_em)} · ${esc(lastExec.status || "—")}</span>
        </div>
        <div class="kpi-card">
          <span class="kpi-label">Reconciliação Silver × Gold</span>
          <span class="kpi-value">${fmtInt(q.silver_rj_linhas)} == ${fmtInt(q.gold_fato_linhas)}</span>
          <span class="kpi-sub">Duplicatas evento_rj_key: ${fmtInt(q.duplicatas_evento_rj_key || 0)}</span>
        </div>
        <div class="kpi-card">
          <span class="kpi-label">Job de atualização (sessão)</span>
          <span class="kpi-value">${esc(job.status || "ocioso")}</span>
          <span class="kpi-sub">${esc(job.mensagem || "Pronto para disparo")}</span>
        </div>
      </div>

      <section class="panel">
        <div class="panel-header">
          <div class="panel-title-group">
            <h2 class="panel-title">Fechamento da regra de precedência (sem dupla contagem)</h2>
            <p class="panel-subtitle">${esc(q.regra_precedencia || "")}</p>
          </div>
          <a href="#relatorio" class="btn btn-secondary btn-sm">Ler metodologia completa</a>
        </div>
        <div class="table-wrap">
          <table class="data-table">
            <thead>
              <tr><th>Categoria mutuamente exclusiva</th><th class="num">Linhas RJ</th><th class="num">Valor associado</th><th>Entra na métrica principal?</th></tr>
            </thead>
            <tbody>
              <tr>
                <td><code>match_exato</code> (comp_rd &gt; comp_rj)</td>
                <td class="num">${fmtInt(q.qtd_match_exato)}</td>
                <td class="num">${fmtBRL(q.val_tot_match_exato)}</td>
                <td><span class="badge badge-ok">Sim (reapareceu_aprovada)</span></td>
              </tr>
              <tr>
                <td><code>revisado_sem_exato</code> (ident=1, dt_saida diferente)</td>
                <td class="num">${fmtInt(q.qtd_revisado_sem_exato)}</td>
                <td class="num">${fmtBRL(q.val_tot_match_revisado)}</td>
                <td><span class="badge badge-warn">Não — isolado para auditoria</span></td>
              </tr>
              <tr>
                <td><code>conflito_sem_exato_e_sem_revisado</code> (outro CNES)</td>
                <td class="num">${fmtInt(q.qtd_conflito_cnes)}</td>
                <td class="num">${fmtBRL(q.val_tot_conflito_cnes)}</td>
                <td><span class="badge badge-neutral">Nunca contado como recuperação</span></td>
              </tr>
              <tr>
                <td><code>sem_match</code> (sem aprovação na janela observada)</td>
                <td class="num">${fmtInt(q.qtd_sem_match)}</td>
                <td class="num">${fmtBRL(q.val_tot_sem_match)}</td>
                <td><span class="badge badge-neutral">Não é perda definitiva</span></td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>

      <section class="panel">
        <div class="panel-header">
          <div class="panel-title-group">
            <h2 class="panel-title">Amostra anonimizada — match_aih_cnes_revisado (${fmtInt(rev.length)} casos)</h2>
            <p class="panel-subtitle">Identificado por hash curto de auditoria (sem n_aih, sem PII). Isolado fora da métrica principal.</p>
          </div>
        </div>
        <div class="table-wrap">
          <table class="data-table">
            <thead>
              <tr>
                <th>Hash auditoria</th>
                <th>RJ → RD</th>
                <th>CNES</th>
                <th>Erro ER</th>
                <th>dt_saida (RJ → RD)</th>
                <th class="num">Δ dias</th>
                <th class="num">val_tot (RJ → RD)</th>
                <th>Mesmo proc.?</th>
              </tr>
            </thead>
            <tbody>
              ${
                rev.length === 0
                  ? `<tr><td colspan="8" class="text-muted">Nenhum caso de match_aih_cnes_revisado observado.</td></tr>`
                  : rev
                      .map(
                        (r) => `
                        <tr>
                          <td class="mono">${esc(r.aih_cnes_hash_auditoria)}</td>
                          <td class="mono">${esc(r.competencia_rj_iso)} → ${esc(r.comp_rd_revisado_iso)}</td>
                          <td class="mono">${esc(r.cnes)}</td>
                          <td class="mono">${esc(r.er_erro_principal_codigo || "—")}</td>
                          <td class="mono">${esc(r.dt_saida_rj)} → ${esc(r.dt_saida_rd)}</td>
                          <td class="num mono">${Number(r.delta_dias_saida) >= 0 ? "+" : ""}${fmtInt(r.delta_dias_saida)}</td>
                          <td class="num mono">${fmtBRL(r.val_tot_rj)} → ${fmtBRL(r.val_tot_rd)}</td>
                          <td>${r.mesmo_proc_rea ? "Sim" : "Não"}</td>
                        </tr>
                      `
                      )
                      .join("")
              }
            </tbody>
          </table>
        </div>
      </section>
    `;
  }

  async function viewRelatorio(root) {
    root.innerHTML = renderLoading("Carregando relatório metodológico...");
    const data = await apiFetch("/api/v1/relatorio");
    updateContextBadges(state.status, data.meta);

    root.innerHTML = `
      <section class="panel">
        <div class="panel-header">
          <div class="panel-title-group">
            <h2 class="panel-title">Relatório metodológico reproduzível</h2>
            <p class="panel-subtitle mono">SHA-256: ${esc(data.sha256_resumido)} · ${fmtInt(data.tamanho_bytes)} bytes · Zero PII e zero n_aih</p>
          </div>
          <div class="filter-actions">
            <a href="/api/v1/export/pdf?escopo=relatorio" class="btn btn-primary btn-sm" id="btn-export-report-pdf" download>Exportar PDF (Relatório)</a>
            <button type="button" class="btn btn-secondary btn-sm" id="btn-download-md">Baixar .md</button>
          </div>
        </div>
        <div class="panel-body markdown-body" id="report-markdown-body">
          ${renderMarkdownToHtml(data.conteudo_markdown)}
        </div>
      </section>
    `;

    const btnMd = document.getElementById("btn-download-md");
    if (btnMd) {
      btnMd.addEventListener("click", () => {
        const blob = new Blob([data.conteudo_markdown], { type: "text/markdown;charset=utf-8" });
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = "relatorio-metodologico.md";
        a.click();
        URL.revokeObjectURL(url);
      });
    }
  }

  function bindPagination(root, targetName, filterObj) {
    root.querySelectorAll(`[data-page-target="${targetName}"]`).forEach((btn) => {
      btn.addEventListener("click", () => {
        const nextPage = Number(btn.getAttribute("data-page"));
        if (!Number.isNaN(nextPage) && nextPage >= 1) {
          filterObj.page = nextPage;
          renderCurrentRoute();
          window.scrollTo({ top: 0, behavior: "smooth" });
        }
      });
    });
  }

  /* ==================== ROTEAMENTO E INICIALIZAÇÃO ==================== */

  function parseHash() {
    const raw = (window.location.hash || "#resumo").replace(/^#/, "");
    const [pathPart] = raw.split("?");
    const segments = pathPart.split("/").filter(Boolean);
    const base = segments[0] || "resumo";
    if (base === "hospital" && segments[1]) {
      return { route: "hospital", param: decodeURIComponent(segments[1]) };
    }
    if (ROUTE_TITLES[base]) {
      return { route: base, param: null };
    }
    return { route: "resumo", param: null };
  }

  function highlightActiveNav(route) {
    const navRoute = route === "hospital" ? "hospitais" : route;
    document.querySelectorAll(".nav-link, .mobile-nav-item").forEach((el) => {
      const r = el.getAttribute("data-route");
      el.classList.toggle("active", r === navRoute);
    });
    const titleEl = document.getElementById("page-title");
    if (titleEl) titleEl.textContent = ROUTE_TITLES[route] || "datx-aih-fila";
  }

  function closeSidebarDrawer() {
    const sidebar = document.getElementById("sidebar");
    const backdrop = document.getElementById("nav-backdrop");
    const btn = document.getElementById("btn-open-nav");
    if (sidebar) sidebar.classList.remove("is-open");
    if (backdrop) backdrop.hidden = true;
    if (btn) btn.setAttribute("aria-expanded", "false");
  }

  async function renderCurrentRoute() {
    const { route, param } = parseHash();
    state.route = route;
    state.routeParam = param;
    highlightActiveNav(route);
    closeSidebarDrawer();
    closeDetailDrawer();

    const root = document.getElementById("view-root");
    if (!root) return;

    try {
      if (route === "resumo") await viewResumo(root);
      else if (route === "fila") await viewFila(root);
      else if (route === "hospitais") await viewHospitais(root);
      else if (route === "hospital") await viewHospitalDetail(root, param);
      else if (route === "municipios") await viewMunicipios(root);
      else if (route === "procedimentos") await viewProcedimentos(root);
      else if (route === "erros") await viewErros(root);
      else if (route === "faixas") await viewFaixas(root);
      else if (route === "qualidade") await viewQualidade(root);
      else if (route === "relatorio") await viewRelatorio(root);
    } catch (err) {
      root.innerHTML = renderErrorState(err, "retry");
    }

    root.querySelectorAll("[data-action]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const act = btn.getAttribute("data-action");
        if (act === "retry") renderCurrentRoute();
        else if (act === "reset-fila") {
          resetQueueFilters();
          renderCurrentRoute();
        } else if (act && act.startsWith("reset-")) {
          const key = act.replace("reset-", "");
          if (state.filters[key]) {
            state.filters[key].q = "";
            state.filters[key].valor_min = "";
            state.filters[key].page = 1;
            if ("municipio" in state.filters[key]) state.filters[key].municipio = "";
            if ("grupo" in state.filters[key]) state.filters[key].grupo = "";
          }
          renderCurrentRoute();
        }
      });
    });
  }

  function registerPwa() {
    if ("serviceWorker" in navigator) {
      navigator.serviceWorker.register("/sw.js").catch(() => {});
    }
    window.addEventListener("beforeinstallprompt", (ev) => {
      ev.preventDefault();
      state.deferredInstallPrompt = ev;
      const btn = document.getElementById("btn-install-pwa");
      if (btn) btn.hidden = false;
    });
    const installBtn = document.getElementById("btn-install-pwa");
    if (installBtn) {
      installBtn.addEventListener("click", async () => {
        if (!state.deferredInstallPrompt) return;
        state.deferredInstallPrompt.prompt();
        await state.deferredInstallPrompt.userChoice;
        state.deferredInstallPrompt = null;
        installBtn.hidden = true;
      });
    }
  }

  function init() {
    const openNav = document.getElementById("btn-open-nav");
    const closeNav = document.getElementById("btn-close-nav");
    const navBackdrop = document.getElementById("nav-backdrop");
    const sidebar = document.getElementById("sidebar");

    if (openNav && sidebar) {
      openNav.addEventListener("click", () => {
        const opening = !sidebar.classList.contains("is-open");
        sidebar.classList.toggle("is-open", opening);
        if (navBackdrop) navBackdrop.hidden = !opening;
        openNav.setAttribute("aria-expanded", String(opening));
      });
    }
    if (closeNav) closeNav.addEventListener("click", closeSidebarDrawer);
    if (navBackdrop) navBackdrop.addEventListener("click", closeSidebarDrawer);

    const closeDetail = document.getElementById("btn-close-detail");
    const detailBackdrop = document.getElementById("detail-backdrop");
    if (closeDetail) closeDetail.addEventListener("click", closeDetailDrawer);
    if (detailBackdrop) detailBackdrop.addEventListener("click", closeDetailDrawer);
    window.addEventListener("keydown", (ev) => {
      if (ev.key === "Escape") {
        closeDetailDrawer();
        closeSidebarDrawer();
      }
    });

    const btnRefresh = document.getElementById("btn-refresh-data");
    if (btnRefresh) btnRefresh.addEventListener("click", triggerRefresh);

    const btnLogout = document.getElementById("btn-logout");
    if (btnLogout) {
      btnLogout.addEventListener("click", async () => {
        try {
          await fetch("/api/v1/auth/logout", { method: "POST" });
        } finally {
          window.location.replace("/login");
        }
      });
    }

    const btnDismissRefresh = document.getElementById("btn-dismiss-refresh");
    if (btnDismissRefresh) {
      btnDismissRefresh.addEventListener("click", () => {
        const banner = document.getElementById("refresh-banner");
        if (banner) banner.hidden = true;
      });
    }

    window.addEventListener("online", () => {
      const off = document.getElementById("offline-banner");
      if (off) off.hidden = true;
      loadGlobalStatus();
    });
    window.addEventListener("offline", () => {
      const off = document.getElementById("offline-banner");
      if (off) off.hidden = false;
    });

    window.addEventListener("hashchange", renderCurrentRoute);
    registerPwa();
    loadGlobalStatus();
    renderCurrentRoute();
  }

  document.addEventListener("DOMContentLoaded", init);
})();
