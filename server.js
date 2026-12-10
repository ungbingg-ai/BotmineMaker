'use strict'

const path = require('node:path')
const http = require('node:http')
const crypto = require('node:crypto')
const express = require('express')
const WebSocket = require('ws')

const app = express()
const server = http.createServer(app)
const wss = new WebSocket.WebSocketServer({ noServer: true, maxPayload: 1024 * 1024 })
const PORT = Number(process.env.PORT || 3000)
const HOST = process.env.HOST || '0.0.0.0'
const API_BASE = 'https://api.minecraftafkbot.com'
const SESSION_TTL_MS = 8 * 60 * 60 * 1000
const sessions = new Map()

app.disable('x-powered-by')
// The API is bearer-token protected (no cookies). Wildcard CORS lets a Spck
// Preview frontend call its separately hosted backend from another origin.
app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*')
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization')
  res.setHeader('Access-Control-Max-Age', '600')
  if (req.method === 'OPTIONS') return res.sendStatus(204)
  next()
})
app.use(express.json({ limit: '32kb' }))
app.use(express.static(path.join(__dirname, 'public')))

class ProviderError extends Error {
  constructor(message, code = 'PROVIDER_ERROR', status = 502, details = null) {
    super(message)
    this.name = 'ProviderError'
    this.code = code
    this.status = status
    this.details = details
  }
}

async function providerRequest(apiKey, apiPath, options = {}) {
  if (!apiKey) throw new ProviderError('Sesi tidak ditemukan. Hubungkan API key lagi.', 'NOT_CONNECTED', 401)
  const headers = {
    Authorization: `Bearer ${apiKey}`,
    Accept: 'application/json',
    'Accept-Language': 'en',
    ...options.headers
  }
  if (options.body !== undefined) headers['Content-Type'] = 'application/json'
  let response
  try {
    response = await fetch(`${API_BASE}${apiPath}`, {
      method: options.method || 'GET',
      headers,
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
      signal: AbortSignal.timeout(20000)
    })
  } catch (error) {
    throw new ProviderError(`Tidak dapat menghubungi API MinecraftAFKBot: ${error.message}`, 'UPSTREAM_UNAVAILABLE', 502)
  }

  const raw = await response.text()
  let data = {}
  try { data = raw ? JSON.parse(raw) : {} } catch { data = { message: raw.slice(0, 500) } }
  if (!response.ok) {
    const code = String(data.code || `HTTP_${response.status}`)
    let message = String(data.error || data.message || `API mengembalikan HTTP ${response.status}`)
    if (code === 'FREE_BOT_API') message = 'Bot gratis tidak dapat dikelola melalui API. Provider mensyaratkan bot berada di slot paket berbayar.'
    if (code === 'API_SCOPE_MISSING') message = 'API key belum memiliki scope yang diperlukan. Periksa bots:read, bots:write, bots:power, bots:command, dan bots:console.'
    if (code === 'API_KEY_INVALID') message = 'API key tidak valid, kedaluwarsa, atau sudah dicabut.'
    if (code === 'API_IP_NOT_ALLOWED') message = 'IP server tempat backend berjalan tidak diizinkan oleh batasan IP API key.'
    if (code === 'API_BOT_NOT_ALLOWED') message = 'Bot ini tidak termasuk dalam daftar bot yang diizinkan untuk API key.'
    if (code === 'RATE_LIMITED') message = 'Batas request API tercapai. Tunggu sebentar sebelum mencoba lagi.'
    throw new ProviderError(message, code, response.status, data)
  }
  return data
}

function safeBotId(value) {
  const id = String(value || '').trim()
  if (!id || id.length > 160 || /[\/?#]/.test(id)) throw new ProviderError('ID bot tidak valid.', 'INVALID_BOT_ID', 400)
  return id
}
function safeSessionId(value) {
  const id = String(value || '').trim()
  if (!/^[a-f0-9]{64}$/.test(id)) throw new ProviderError('Sesi WebSocket tidak valid.', 'NOT_CONNECTED', 401)
  return id
}
function createSession(apiKey) {
  const token = crypto.randomBytes(32).toString('hex')
  const createdAt = new Date().toISOString()
  sessions.set(token, { apiKey, createdAt, expiresAt: Date.now() + SESSION_TTL_MS })
  return { token, createdAt }
}
function getSession(token) {
  if (!token) return null
  const session = sessions.get(token)
  if (!session) return null
  if (session.expiresAt <= Date.now()) { sessions.delete(token); return null }
  session.expiresAt = Date.now() + SESSION_TTL_MS
  return session
}
function requestSession(req) {
  const header = String(req.headers.authorization || '')
  const token = header.match(/^Bearer\s+(.+)$/i)?.[1] || ''
  const session = getSession(token)
  if (!session) throw new ProviderError('Sesi API tidak ditemukan atau sudah berakhir. Hubungkan API key kembali.', 'NOT_CONNECTED', 401)
  return { token, session }
}
function sendError(res, error) {
  const status = error instanceof ProviderError ? error.status : 500
  res.status(status).json({ ok: false, code: error.code || 'INTERNAL_ERROR', error: error.message || 'Terjadi kesalahan internal.' })
}
function normalizeBots(data) {
  if (Array.isArray(data)) return data
  if (Array.isArray(data?.bots)) return data.bots
  if (Array.isArray(data?.items)) return data.items
  if (Array.isArray(data?.data)) return data.data
  return []
}

app.get('/api/session', (req, res) => {
  try {
    const { session } = requestSession(req)
    res.json({ connected: true, connectedAt: session.createdAt })
  } catch (error) { sendError(res, error) }
})

app.post('/api/connect', async (req, res) => {
  const key = String(req.body?.apiKey || '').trim()
  if (!key.startsWith('afk_pat_') || key.length < 10) {
    return res.status(400).json({ ok: false, code: 'INVALID_KEY_FORMAT', error: 'Format API key tidak sesuai. Pastikan key dimulai dengan afk_pat_.' })
  }
  try {
    const bots = await providerRequest(key, '/bots')
    const created = createSession(key)
    res.json({ ok: true, sessionToken: created.token, bots: normalizeBots(bots), connectedAt: created.createdAt })
  } catch (error) { sendError(res, error) }
})

app.post('/api/disconnect', (req, res) => {
  const header = String(req.headers.authorization || '')
  const token = header.match(/^Bearer\s+(.+)$/i)?.[1] || ''
  if (token) sessions.delete(token)
  res.json({ ok: true })
})

app.get('/api/bots', async (req, res) => {
  try {
    const { session } = requestSession(req)
    const [bots, states] = await Promise.all([
      providerRequest(session.apiKey, '/bots'),
      providerRequest(session.apiKey, '/bots/states').catch(() => null)
    ])
    res.json({ ok: true, bots: normalizeBots(bots), states })
  } catch (error) { sendError(res, error) }
})

app.post('/api/bots', async (req, res) => {
  try {
    const { session } = requestSession(req)
    const name = String(req.body?.name || '').trim().slice(0, 32)
    const username = String(req.body?.username || '').trim().slice(0, 64)
    const serverHost = String(req.body?.serverHost || '').trim().replace(/^\[|\]$/g, '')
    const serverPort = Number(req.body?.serverPort || 25565)
    const mcVersion = String(req.body?.mcVersion || '').trim().slice(0, 20)
    if (!name) throw new ProviderError('Nama bot wajib diisi.', 'VALIDATION_ERROR', 400)
    if (!username) throw new ProviderError('Username wajib diisi.', 'VALIDATION_ERROR', 400)
    if (!serverHost || serverHost.length > 253 || /\s/.test(serverHost)) throw new ProviderError('Alamat server tidak valid.', 'VALIDATION_ERROR', 400)
    if (!Number.isInteger(serverPort) || serverPort < 1 || serverPort > 65535) throw new ProviderError('Port harus antara 1 sampai 65535.', 'VALIDATION_ERROR', 400)
    if (!mcVersion) throw new ProviderError('Pilih atau isi versi Minecraft.', 'VALIDATION_ERROR', 400)
    // Only documented create fields are sent; the API has no documented crack flag.
    const created = await providerRequest(session.apiKey, '/bots', {
      method: 'POST', body: { name, serverHost, serverPort, mcVersion, username }
    })
    const bot = created?.bot || created?.data || created
    res.json({ ok: true, bot, raw: created })
  } catch (error) { sendError(res, error) }
})

app.post('/api/bots/:id/power', async (req, res) => {
  try {
    const { session } = requestSession(req)
    const id = safeBotId(req.params.id)
    const action = String(req.body?.action || '')
    if (!['start', 'stop', 'restart', 'kill'].includes(action)) throw new ProviderError('Aksi power tidak valid.', 'VALIDATION_ERROR', 400)
    const result = await providerRequest(session.apiKey, `/bots/${encodeURIComponent(id)}/power`, { method: 'POST', body: { action } })
    res.json({ ok: true, result })
  } catch (error) { sendError(res, error) }
})

app.post('/api/bots/:id/command', async (req, res) => {
  try {
    const { session } = requestSession(req)
    const id = safeBotId(req.params.id)
    const command = String(req.body?.command || '').replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '').trim().slice(0, 256)
    if (!command) throw new ProviderError('Pesan chat tidak boleh kosong.', 'VALIDATION_ERROR', 400)
    const result = await providerRequest(session.apiKey, `/bots/${encodeURIComponent(id)}/command`, { method: 'POST', body: { command } })
    res.json({ ok: true, result })
  } catch (error) { sendError(res, error) }
})

app.get('/api/bots/:id/logs', async (req, res) => {
  try {
    const { session } = requestSession(req)
    const id = safeBotId(req.params.id)
    const logs = await providerRequest(session.apiKey, `/bots/${encodeURIComponent(id)}/logs`)
    res.json({ ok: true, logs })
  } catch (error) { sendError(res, error) }
})

app.get('/api/bots/:id', async (req, res) => {
  try {
    const { session } = requestSession(req)
    const id = safeBotId(req.params.id)
    const bot = await providerRequest(session.apiKey, `/bots/${encodeURIComponent(id)}`)
    res.json({ ok: true, bot })
  } catch (error) { sendError(res, error) }
})

// Browser WebSocket uses subprotocols ["afk-craft", sessionToken] because
// browser WebSocket APIs cannot set a normal Authorization header.
server.on('upgrade', (request, socket, head) => {
  let pathname = ''
  try { pathname = new URL(request.url, 'http://localhost').pathname } catch {}
  const match = pathname.match(/^\/api\/console\/([^/]+)$/)
  if (!match) return socket.destroy()
  const protocols = String(request.headers['sec-websocket-protocol'] || '').split(',').map((item) => item.trim()).filter(Boolean)
  if (!protocols.includes('afk-craft')) {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n')
    return socket.destroy()
  }
  let token
  try { token = safeSessionId(protocols.find((item) => /^[a-f0-9]{64}$/.test(item))) } catch {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n')
    return socket.destroy()
  }
  const session = getSession(token)
  if (!session) {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n')
    return socket.destroy()
  }
  let id
  try { id = safeBotId(decodeURIComponent(match[1])) } catch {
    socket.write('HTTP/1.1 400 Bad Request\r\n\r\n')
    return socket.destroy()
  }
  wss.handleUpgrade(request, socket, head, (client) => {
    const upstream = new WebSocket(`wss://api.minecraftafkbot.com/bots/${encodeURIComponent(id)}/console`, {
      headers: { Authorization: `Bearer ${session.apiKey}` }, handshakeTimeout: 12000
    })
    let closed = false
    const closeBoth = (code = 1000, reason = 'closed') => {
      if (closed) return
      closed = true
      try { if (client.readyState === WebSocket.OPEN) client.close(code, reason) } catch {}
      try { if (upstream.readyState === WebSocket.OPEN || upstream.readyState === WebSocket.CONNECTING) upstream.close(code, reason) } catch {}
    }
    upstream.on('open', () => {
      if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify({ kind: 'bridge', state: 'connected' }))
    })
    upstream.on('message', (data, isBinary) => {
      if (client.readyState === WebSocket.OPEN) client.send(data, { binary: isBinary })
    })
    upstream.on('error', (error) => {
      if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify({ kind: 'bridge', state: 'error', message: error.message }))
      closeBoth(1011, 'provider websocket error')
    })
    client.on('message', (data, isBinary) => {
      if (upstream.readyState === WebSocket.OPEN) upstream.send(data, { binary: isBinary })
    })
    client.on('close', () => closeBoth())
    upstream.on('close', () => closeBoth())
  })
})

const sessionCleaner = setInterval(() => {
  const now = Date.now()
  for (const [token, session] of sessions) if (session.expiresAt <= now) sessions.delete(token)
}, 15 * 60 * 1000)
sessionCleaner.unref?.()

app.get('*path', (_req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')))
server.listen(PORT, HOST, () => console.log(`AFK Craft Galaxy backend listening on ${HOST}:${PORT}`))
