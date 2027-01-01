self.addEventListener('install', (e) => {
  self.skipWaiting();
});
self.addEventListener('activate', (e) => {
  e.waitUntil(clients.claim());
});
self.addEventListener('fetch', (e) => {
  e.respondWith(fetch(e.request).catch(() => caches.match(e.request)));
});
self.addEventListener('push', (event) => {
  let data = { title: '🎉 StudioJCozy Cha-Ching!', body: 'มีออเดอร์หรือรีวิวใหม่เข้าครับ!' };
  try {
    if (event.data) data = Object.assign(data, event.data.json());
  } catch (_) {}
  event.waitUntil(
    self.registration.showNotification(data.title, {
      body: data.body,
      icon: '/static/logo-192.png',
      badge: '/static/logo-192.png',
      vibrate: [200, 100, 200, 100, 250],
      tag: 'studiojcozy-alert',
      renotify: true,
      data: { url: '/' }
    }).then(() => self.clients.matchAll({ type: 'window', includeUncontrolled: true }))
      .then((cls) => cls.forEach((c) => c.postMessage({ type: 'CHACHING', title: data.title, body: data.body })))
  );
});
self.addEventListener('notificationclick', (event) => {
  event.notification.close();
  event.waitUntil(
    clients.matchAll({ type: 'window', includeUncontrolled: true }).then((list) => {
      for (const c of list) {
        if ('focus' in c) return c.focus();
      }
      return clients.openWindow('/');
    })
  );
});
