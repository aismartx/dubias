// @ts-check
/**
 * Node server for a self-hosted deployment. Nginx serves `web/dist/` and forwards `/api/proxy` here, so the
 * detection website runs the same same-origin proxy as Cloudflare Pages, Vercel, and the Vite dev server: this file
 * only adapts a Node request to `proxyRequest` from `worker/main.js` and streams the answer back.
 *
 * `bun run build:server` bundles it to `dist/server/proxy-server.mjs`, the single file the systemd unit runs.
 * Configuration comes from the environment:
 *
 *   HOST             listen address, `127.0.0.1` by default; keep the server off the public interface
 *   PORT             listen port, `8787` by default; point the Nginx upstream at the same value
 *   ALLOWED_ORIGINS  comma-separated origins allowed to call the proxy cross-origin, `*` for any page
 *
 * Same-origin calls from the website need no `ALLOWED_ORIGINS` entry.
 */
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import type { ReadableStream as NodeReadableStream } from 'node:stream/web'
import { parseOrigins, proxyRequest } from '../worker/main.js'

const HOST = process.env.HOST?.trim() || '127.0.0.1'
const PORT = Number(process.env.PORT ?? 8787)
const allowedOrigins = parseOrigins(process.env.ALLOWED_ORIGINS)

/** Copies the Node request headers into the `Headers` object a `Request` takes. */
function requestHeaders(incoming: IncomingMessage): Headers {
  const headers = new Headers()
  for (const [name, value] of Object.entries(incoming.headers)) {
    if (value !== undefined) headers.set(name, Array.isArray(value) ? value.join(', ') : value)
  }
  return headers
}

async function handle(incoming: IncomingMessage, outgoing: ServerResponse): Promise<void> {
  const authority = incoming.headers.host ?? `${HOST}:${PORT}`
  const url = new URL(incoming.url ?? '/', `http://${authority}`)
  if (url.pathname !== '/api/proxy') {
    outgoing.writeHead(404, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' })
    outgoing.end(JSON.stringify({ error: { message: 'Not found. Use /api/proxy.' } }))
    return
  }
  // A closed downstream connection or client cancellation must abort the upstream request too.
  const controller = new AbortController()
  const abort = () => controller.abort()
  const onClose = () => { if (!outgoing.writableEnded) abort() }
  incoming.once('aborted', abort)
  outgoing.once('close', onClose)
  try {
    const init: RequestInit & { duplex: 'half' } = {
      method: incoming.method, headers: requestHeaders(incoming), signal: controller.signal, duplex: 'half',
    }
    if (incoming.method !== 'GET' && incoming.method !== 'HEAD') {
      init.body = Readable.toWeb(incoming) as ReadableStream<Uint8Array>
    }
    const response = await proxyRequest(new Request(url, init), { allowedOrigins })
    outgoing.writeHead(response.status, Object.fromEntries(response.headers))
    outgoing.flushHeaders()
    if (response.body) await pipeline(Readable.fromWeb(response.body as NodeReadableStream<Uint8Array>), outgoing)
    else outgoing.end()
  } catch {
    abort()
    if (!outgoing.destroyed && !outgoing.headersSent) {
      outgoing.writeHead(502, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' })
      outgoing.end(JSON.stringify({ error: { message: 'The API proxy failed.' } }))
    } else outgoing.destroy()
  } finally {
    incoming.off('aborted', abort)
    outgoing.off('close', onClose)
  }
}

const server = createServer((incoming, outgoing) => { void handle(incoming, outgoing) })

server.listen(PORT, HOST, () => {
  console.log(`dubias-api-proxy listening on http://${HOST}:${PORT} (cross-origin callers: ${allowedOrigins.join(', ') || 'none'})`)
})

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    // Stop accepting connections, let in-flight requests finish, then exit.
    server.close(() => process.exit(0))
  })
}
