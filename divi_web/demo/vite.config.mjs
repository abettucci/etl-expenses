// Local design preview: the real app against invented data, with a fake signed-in session.
// Only used with `npm run demo`. The production build never loads this file.
import { defineConfig, mergeConfig } from 'vite'
import react from '@vitejs/plugin-react'
import { fileURLToPath } from 'node:url'
import { handle } from './fixtures.mjs'

const PORT = 5199
const CLIENT_ID = '132dokn7kaddbfmoba6e9882qq' // public default of the app

const session = `
(() => {
  const encode = value => btoa(JSON.stringify(value)).replace(/\\+/g, '-').replace(/\\//g, '_').replace(/=+$/, '')
  const exp = Math.floor(Date.now() / 1000) + 86400
  const token = encode({ alg: 'none' }) + '.' + encode({ aud: '${CLIENT_ID}', token_use: 'id', exp }) + '.demo'
  if (!new URLSearchParams(location.search).has('anon')) sessionStorage.setItem('split_session_v1', JSON.stringify({ idToken: token, expiresAt: exp * 1000 }))
  else sessionStorage.removeItem('split_session_v1')
})()
`

const demo = {
  name: 'demo-preview',
  transformIndexHtml: () => [
    { tag: 'script', children: session, injectTo: 'head-prepend' },
    { tag: 'div', attrs: { style: 'position:fixed;right:10px;bottom:70px;z-index:999;pointer-events:none;padding:3px 10px;border-radius:99px;background:#f5b94a;color:#1b1300;font:600 11px system-ui;white-space:nowrap' }, children: 'Vista local · datos de ejemplo', injectTo: 'body' },
  ],
  configureServer(server) {
    server.middlewares.use(async (request, response, next) => {
      const url = new URL(request.url, 'http://localhost')
      if (url.pathname === '/sw.js') { response.setHeader('content-type', 'text/javascript'); response.end('self.registration.unregister()'); return }
      if (!url.pathname.startsWith('/mock/')) return next()
      let raw = ''
      for await (const chunk of request) raw += chunk
      let sent = {}
      try { sent = JSON.parse(raw || '{}') } catch { /* uploads are not read */ }
      const body = handle(url.pathname.slice('/mock'.length), request.method, url.searchParams, sent)
      response.setHeader('content-type', 'application/json')
      if (body === undefined) { response.statusCode = 400; response.end(JSON.stringify({ error: 'La vista local no guarda cambios.' })); return }
      response.end(JSON.stringify(body))
    })
  },
}

export default mergeConfig(defineConfig({ plugins: [react()] }), {
  root: fileURLToPath(new URL('..', import.meta.url)),
  configFile: false,
  plugins: [demo],
  server: { port: PORT, strictPort: true, host: 'localhost' },
  define: {
    'import.meta.env.VITE_API_URL': JSON.stringify(`http://localhost:${PORT}/mock`),
    'import.meta.env.VITE_COGNITO_REDIRECT_URI': JSON.stringify(`http://localhost:${PORT}/auth/callback`),
  },
})
