const CACHE = "aycf-pwa-travel-v3";
const ASSETS = [
  "/static/pwa.js", "/static/icon-192.png", "/static/icon-512.png",
  "/static/icon-192.svg", "/static/icon-512.svg", "/static/landscapes/lucerne.svg"
];

// Only public artwork and static resources go into Cache Storage.
self.addEventListener("install", event => {
  event.waitUntil(caches.open(CACHE).then(cache => cache.addAll(ASSETS)).then(() => self.skipWaiting()));
});

self.addEventListener("activate", event => {
  event.waitUntil(caches.keys()
    .then(keys => Promise.all(keys.filter(key => key.startsWith("aycf-pwa-") && key !== CACHE)
      .map(key => caches.delete(key))))
    .then(() => self.clients.claim()));
});

function offline() {
  return new Response(`<!doctype html>
<html lang="en-GB">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="theme-color" content="#d7d1bf">
<title>Reconnecting · AYCF</title>
<style>
body{margin:10vh auto;padding:0 18px;max-width:540px;text-align:center;font:1rem/1.55 system-ui;background:#d7d1bf;color:#153e30}
img{filter:brightness(.87);width:100%;border-radius:18px}h1{font:700 2rem/1.1 Georgia,serif}
a{display:inline-block;padding:14px 28px;background:#194f3d;color:#f5edd7;border-radius:12px;text-decoration:none;font-weight:700}
[data-theme=night] body{background:#0c1a17;color:#e9e0c8}
[data-theme=night] img{filter:brightness(.57)}
[data-theme=night] a{background:#91be9d;color:#0c271c}
</style>
<script>
  try {
    if (localStorage.getItem('aycf.theme') === 'night') {
      document.documentElement.dataset.theme = 'night';
      document.querySelector('meta[name="theme-color"]').content = '#0c1a17';
    }
  } catch { /* Use the default colours. */ }
</script>
<img src="/static/landscapes/lucerne.svg" alt="">
<h1>AYCF is offline</h1>
<p>We’ll reconnect when the planner is back. If it stays offline, open the Admin Hub and check that AYCF is running.</p>
<a href="">Try again</a>
<script>
  let delay = 2500;
  async function check() {
    if (!document.hidden) {
      try {
        const response = await fetch('/health', { cache:'no-store', credentials:'omit' });
        const status = await response.json();
        if (response.ok && status.ok && status.service === 'aycf') {
          location.reload();
          return;
        }
      } catch { /* Still offline. */ }
      delay = Math.min(delay * 2, 30000);
    }
    setTimeout(check, delay);
  }
  setTimeout(check, delay);
</script>
</html>`, {headers: {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store"}});
}

self.addEventListener("fetch", event => {
  if (event.request.method !== "GET") return;
  const url = new URL(event.request.url);
  if (url.origin !== self.location.origin) return;
  if (event.request.mode==="navigate") {
    event.respondWith(fetch(event.request).catch(offline));
    return;
  }
  if (!url.pathname.startsWith("/static/")) return;
  event.respondWith(fetch(event.request).then(response => {
    if (response.ok && !response.redirected && !response.headers.get("Content-Type")?.includes("text/html")) {
      const copy = response.clone();
      event.waitUntil(caches.open(CACHE).then(cache => cache.put(event.request, copy)).catch(() => {}));
    }
    return response;
  }).catch(() => caches.match(event.request, {cacheName: CACHE})));
});
