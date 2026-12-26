// MAORCITO: abre aunque no haya señal y recibe los avisos con la app cerrada.
// Va junto a index.html. No guarda mensajes ni fotos: eso vive en tu servidor.
const CAJA = 'maorcito-3';
self.addEventListener('install', e => e.waitUntil(caches.open(CAJA).then(c => c.addAll(['./', 'index.json', 'index.png'])).catch(() => {}).then(() => self.skipWaiting())));
self.addEventListener('activate', e => e.waitUntil(caches.keys().then(l => Promise.all(l.filter(k => k !== CAJA).map(k => caches.delete(k)))).then(() => self.clients.claim())));

self.addEventListener('fetch', e => {
  const q = e.request, u = new URL(q.url);
  if (q.method !== 'GET') return;
  if (q.mode === 'navigate' && u.origin === location.origin) {
    // Primero la versión nueva; si no hay internet, la guardada
    const app = /\/(index\.html)?$/.test(u.pathname);
    e.respondWith(fetch(q).then(r => { if (app && r.ok && /html/.test(r.headers.get('content-type'))) { const c = r.clone(); caches.open(CAJA).then(k => k.put('./', c)); } return r; }).catch(() => caches.match('./').then(r => r || Response.error())));
  } else if (/fonts\.(googleapis|gstatic)\.com$/.test(u.hostname)) {
    e.respondWith(caches.match(q).then(r => r || fetch(q).then(n => { const c = n.clone(); caches.open(CAJA).then(k => k.put(q, c)); return n; })));
  }
});

// La dirección y la clave de tu servidor las deja la app en este celular
const ajustes = () => new Promise(si => {
  const r = indexedDB.open('maorcito', 1);
  r.onupgradeneeded = () => { for (const s of ['docs', 'meta', 'medios']) r.result.createObjectStore(s); };
  r.onerror = () => si(null);
  r.onsuccess = () => { try { const p = r.result.transaction('meta').objectStore('meta').get('sw'); p.onsuccess = () => si(p.result); p.onerror = () => si(null); } catch { si(null); } };
});
self.addEventListener('push', e => e.waitUntil((async () => {
  const c = await ajustes(); let l = [];
  if (c?.u && c.yo) try { l = await (await fetch(`${c.u}/api/avisos?para=${c.yo}`, { headers: { Authorization: 'Bearer ' + c.k }, cache: 'no-store' })).json(); } catch {}
  if (!l.length) l = [{ titulo: 'Maorcito', texto: 'Hay algo nuevo para ti', ir: 'hoy', tag: 'nuevo' }];
  const ult = new Map(l.map(a => [a.tag || a.ir, a]));      // de cada tema, solo el último
  for (const a of ult.values()) await self.registration.showNotification(a.titulo, { body: a.texto, tag: a.tag || a.ir, renotify: true, icon: 'index.png', badge: 'index.png', vibrate: [60, 80, 60], data: { ir: a.ir || 'hoy' } });
})()));
self.addEventListener('notificationclick', e => {
  e.notification.close(); const ir = './#' + (e.notification.data?.ir || 'hoy');
  e.waitUntil((async () => {
    const l = await self.clients.matchAll({ type: 'window', includeUncontrolled: true }), c = l.find(x => x.url.startsWith(self.registration.scope));
    if (c) { await c.focus(); try { await c.navigate(ir); } catch {} } else await self.clients.openWindow(ir);
  })());
});
