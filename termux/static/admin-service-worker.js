const PREFIX = "admin-hub-pwa-";
const CACHE = PREFIX + "v2";
const OFFLINE = "/static/admin-offline.html";
const ASSETS = [
  OFFLINE, "/static/admin-pwa.js", "/static/admin-icon-192.png",
  "/static/admin-icon-512.png", "/static/admin-icon-192.svg", "/static/admin-icon-512.svg"
];

self.addEventListener("install", event => {
  event.waitUntil((async () => {
    const cache = await caches.open(CACHE);
    await cache.addAll(ASSETS.map(path => new Request(path, {cache: "reload"})));
    await self.skipWaiting();
  })());
});

self.addEventListener("activate", event => {
  event.waitUntil((async () => {
    const keys = await caches.keys();
    await Promise.all(keys.filter(key => key.startsWith(PREFIX) && key !== CACHE)
      .map(key => caches.delete(key)));
    await self.clients.claim();
  })());
});

self.addEventListener("fetch", event => {
  if (event.request.method !== "GET") return;
  const url = new URL(event.request.url);
  if (url.origin !== self.location.origin) return;
  // Never store live pages, controls, status responses or user actions.
  if (event.request.mode==="navigate") {
    event.respondWith(fetch(event.request).catch(async () => {
      const shell = await caches.match(OFFLINE, {cacheName: CACHE});
      return shell || new Response("Admin Hub is unavailable. Reopen it when Termux is running.",
        {status: 503, headers: {"Content-Type": "text/plain; charset=utf-8"}});
    }));
  } else if (ASSETS.includes(url.pathname)) {
    event.respondWith(fetch(event.request).catch(() =>
      caches.match(url.pathname, {cacheName: CACHE})));
  }
});
