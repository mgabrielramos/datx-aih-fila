/* Service Worker do datx-aih-fila.
 * Política de segurança e privacidade:
 * - Faz cache APENAS do shell estático (HTML, CSS, JS, manifest e ícones).
 * - NUNCA armazena em cache respostas de /api/* (dados operacionais e exportações são sempre network-only).
 */

const SHELL_CACHE = "datx-aih-fila-shell-v1";
const SHELL_ASSETS = [
  "/",
  "/manifest.webmanifest",
  "/static/styles.css",
  "/static/app.js",
  "/static/icon.svg",
  "/static/icon-192.png",
  "/static/icon-512.png",
];

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches
      .open(SHELL_CACHE)
      .then((cache) => cache.addAll(SHELL_ASSETS))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) =>
        Promise.all(keys.filter((k) => k !== SHELL_CACHE).map((k) => caches.delete(k)))
      )
      .then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", (event) => {
  const { request } = event;
  if (request.method !== "GET") {
    return;
  }
  const url = new URL(request.url);

  // Nunca cacheia endpoints de dados, status, jobs ou exportações
  if (url.pathname.startsWith("/api/") || url.pathname === "/health") {
    event.respondWith(fetch(request));
    return;
  }

  // Network-first com fallback no cache apenas para arquivos do shell estático
  if (url.origin === self.location.origin) {
    event.respondWith(
      fetch(request)
        .then((response) => {
          if (response && response.ok && response.type === "basic") {
            const copy = response.clone();
            caches.open(SHELL_CACHE).then((cache) => cache.put(request, copy));
          }
          return response;
        })
        .catch(() => caches.match(request))
    );
  }
});
