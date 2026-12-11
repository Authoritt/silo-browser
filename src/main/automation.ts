/**
 * Automation ports: one DevTools-protocol endpoint per silo, so a tool built on Playwright's
 * `connectOverCDP` (or any CDP client) drives one silo as if it were a browser of its own.
 *
 * Off unless `automation.json` exists in the user-data folder:
 *   { "internalPort": 9320, "silos": [{ "silo": "<silo name or id>", "port": 9223 }] }
 * Silo then opens Chromium's debugging port on 127.0.0.1 (`internalPort`, unless the command line
 * already gives one) and each silo port relays to it, showing only that silo: its webviews look like
 * pages, while the app window and the other silos stay hidden. What Chromium can't do for a webview,
 * Silo does:
 * - `Target.createTarget` opens a child tab in the silo, under its active tab (or its first one).
 * - `Target.closeTarget` closes that child tab. A sidebar tab is only let go of, never closed.
 * - `Page.reload` runs `location.reload()`: on a webview, Chromium would reload the app window.
 * - `Storage.getCookies` and `Storage.setCookies` without a context use the silo's cookie store.
 * - `Browser.close` and `Browser.setDownloadBehavior` are answered here and never reach Chromium.
 * A page's own endpoint (`/devtools/page/<id>`) is a session on that page through the browser
 * endpoint, under the same rules as a page session there.
 *
 * Nothing here may throw into the main process: a crash there takes every silo down.
 */
import { app, BrowserWindow, ipcMain, session, webContents } from 'electron'
import type { Cookie, CookiesSetDetails, Session, WebContents } from 'electron'
import { createServer, get, type IncomingMessage, type ServerResponse } from 'http'
import type { Duplex } from 'stream'
import { existsSync, readFileSync } from 'fs'
import { join } from 'path'
import { WebSocket, WebSocketServer } from 'ws'
import { getCachedState } from './store'

interface SiloPort {
  silo: string
  port: number
}

interface AutomationConfig {
  internalPort: number
  silos: SiloPort[]
}

interface TargetInfo {
  targetId: string
  type: string
  browserContextId?: string
  [key: string]: unknown
}

interface Message {
  id?: number
  method?: string
  sessionId?: string
  params?: Record<string, unknown>
  result?: Record<string, unknown>
  error?: { code: number; message: string }
}

type Reply = Record<string, unknown>

/** What the window answers to an automation request (see App.vue) */
interface RendererResult {
  error?: string
  childId?: string
  closed?: boolean
}

const MAX_MESSAGE = 512 * 1024 * 1024
const LOOKUP_MS = 2000
const NEW_TAB_MS = 10_000
/** Per silo, the tab being opened: a new tab is told apart from the ones before it, so two
 *  opening at once would both take the first to appear */
const opening = new Map<string, Promise<void>>()

let config: AutomationConfig | null = null

const validPort = (port: unknown): port is number =>
  Number.isInteger(port) && (port as number) >= 1024 && (port as number) <= 65535

function readConfig(): AutomationConfig | null {
  const file = join(app.getPath('userData'), 'automation.json')
  if (!existsSync(file)) return null
  try {
    const raw = JSON.parse(readFileSync(file, 'utf-8')) as Record<string, unknown>
    const internalPort = validPort(raw.internalPort) ? raw.internalPort : 9320
    const used = new Set<number>([internalPort])
    const silos: SiloPort[] = []
    for (const entry of Array.isArray(raw.silos) ? raw.silos : []) {
      const { silo, port } = (entry ?? {}) as Record<string, unknown>
      if (typeof silo !== 'string' || !silo.trim() || !validPort(port) || used.has(port)) {
        console.error('[automation] skipped entry', JSON.stringify(entry))
        continue
      }
      used.add(port)
      silos.push({ silo: silo.trim(), port })
    }
    return { internalPort, silos }
  } catch (err) {
    console.error('[automation] automation.json:', err)
    return null
  }
}

/** Before app ready: reads the config and opens Chromium's debugging port if it's on */
export function prepareAutomation(): void {
  try {
    config = readConfig()
    if (!config) return
    const given = app.commandLine.getSwitchValue('remote-debugging-port')
    if (given) {
      if (validPort(Number(given))) config.internalPort = Number(given)
    } else {
      app.commandLine.appendSwitch('remote-debugging-port', String(config.internalPort))
    }
  } catch (err) {
    console.error('[automation] prepare:', err)
    config = null
  }
}

/** After app ready: one port per configured silo */
export function startAutomation(): void {
  if (!config) return
  ipcMain.on('automation:reply', (_event, id: unknown, result: unknown) => {
    if (typeof id !== 'number') return
    pendingRequests.get(id)?.((result ?? {}) as RendererResult)
  })
  for (const entry of config.silos) servePort(entry, config.internalPort)
}

// ── The window: opens and closes child tabs for the bridge ──

let nextRequest = 0
const pendingRequests = new Map<number, (result: RendererResult) => void>()

function askWindow(request: Record<string, unknown>, timeoutMs = 5000): Promise<RendererResult> {
  const win = BrowserWindow.getAllWindows()[0]
  if (!win || win.isDestroyed()) return Promise.resolve({ error: 'Silo has no window' })
  const id = ++nextRequest
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      pendingRequests.delete(id)
      resolve({ error: 'Silo did not answer' })
    }, timeoutMs)
    pendingRequests.set(id, (result) => {
      clearTimeout(timer)
      pendingRequests.delete(id)
      resolve(result)
    })
    win.webContents.send('automation:request', { id, ...request })
  })
}

// ── Silos, their webviews and the CDP targets behind them ──

function findGroupId(silo: string): string | null {
  const groups = (getCachedState().groups ?? []) as Array<{ id?: unknown; name?: unknown }>
  const wanted = silo.toLowerCase()
  const group =
    groups.find((g) => g.id === silo) ??
    groups.find((g) => typeof g.name === 'string' && g.name.trim().toLowerCase() === wanted)
  return group && typeof group.id === 'string' ? group.id : null
}

const siloSession = (groupId: string): Session =>
  session.fromPartition(`persist:silo-group-${groupId}`)

function siloWebviews(ses: Session): WebContents[] {
  const path = ses.getStoragePath()
  return webContents
    .getAllWebContents()
    .filter(
      (wc) =>
        !wc.isDestroyed() && wc.getType() === 'webview' && wc.session.getStoragePath() === path
    )
}

function withTimeout<T>(promise: Promise<T>, ms: number, fallback: T): Promise<T> {
  return Promise.race([promise, new Promise<T>((r) => setTimeout(() => r(fallback), ms))])
}

const delay = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms))

interface WebviewTarget {
  targetId: string
  browserContextId: string
}

const targetOfWebview = new WeakMap<WebContents, Promise<WebviewTarget | null>>()

/** The CDP target of a webview, asked through its own debugger (client hints keep one attached) */
function lookupTarget(wc: WebContents): Promise<WebviewTarget | null> {
  let found = targetOfWebview.get(wc)
  if (!found) {
    const ask = async (): Promise<WebviewTarget | null> => {
      if (wc.isDestroyed()) return null
      if (!wc.debugger.isAttached()) wc.debugger.attach('1.3')
      const { targetInfo } = (await wc.debugger.sendCommand('Target.getTargetInfo')) as {
        targetInfo: TargetInfo
      }
      return targetInfo?.browserContextId
        ? { targetId: targetInfo.targetId, browserContextId: targetInfo.browserContextId }
        : null
    }
    found = withTimeout(
      ask().catch(() => null),
      LOOKUP_MS,
      null
    )
    targetOfWebview.set(wc, found)
    // A failed lookup is tried again next time
    void found.then((target) => {
      if (!target) targetOfWebview.delete(wc)
    })
  }
  return found
}

/** A silo's browser context is fixed for the life of the app: learned once */
const contextOfGroup = new Map<string, string>()

async function siloContext(groupId: string): Promise<string | null> {
  const known = contextOfGroup.get(groupId)
  if (known) return known
  for (const wc of siloWebviews(siloSession(groupId))) {
    const target = await lookupTarget(wc)
    if (target) {
      contextOfGroup.set(groupId, target.browserContextId)
      return target.browserContextId
    }
  }
  return null
}

async function webviewOfTarget(groupId: string, targetId: string): Promise<WebContents | null> {
  for (const wc of siloWebviews(siloSession(groupId))) {
    if ((await lookupTarget(wc))?.targetId === targetId) return wc
  }
  return null
}

const asPage = (info: TargetInfo): TargetInfo =>
  info.type === 'webview' ? { ...info, type: 'page' } : info

// ── Cookies: Chromium's Storage domain doesn't know a webview's context; Electron's session does ──

function toCdpCookie(c: Cookie): Reply {
  const sameSite =
    c.sameSite === 'strict'
      ? 'Strict'
      : c.sameSite === 'lax'
        ? 'Lax'
        : c.sameSite === 'no_restriction'
          ? 'None'
          : undefined
  return {
    name: c.name,
    value: c.value,
    domain: c.domain ?? '',
    path: c.path ?? '/',
    expires: c.session || c.expirationDate === undefined ? -1 : c.expirationDate,
    size: c.name.length + c.value.length,
    httpOnly: !!c.httpOnly,
    secure: !!c.secure,
    session: !!c.session,
    ...(sameSite ? { sameSite } : {}),
    priority: 'Medium',
    sameParty: false,
    sourceScheme: c.secure ? 'Secure' : 'NonSecure',
    sourcePort: c.secure ? 443 : 80
  }
}

function fromCdpCookie(c: Record<string, unknown>): CookiesSetDetails {
  const domain = typeof c.domain === 'string' ? c.domain : ''
  const path = typeof c.path === 'string' ? c.path : '/'
  const secure = c.secure === true
  const url =
    typeof c.url === 'string'
      ? c.url
      : `${secure ? 'https' : 'http'}://${domain.replace(/^\./, '')}${path}`
  const sameSite =
    c.sameSite === 'Strict'
      ? 'strict'
      : c.sameSite === 'Lax'
        ? 'lax'
        : c.sameSite === 'None'
          ? 'no_restriction'
          : undefined
  return {
    url,
    name: String(c.name ?? ''),
    value: String(c.value ?? ''),
    ...(domain ? { domain } : {}),
    path,
    secure,
    httpOnly: c.httpOnly === true,
    ...(typeof c.expires === 'number' && c.expires > 0 ? { expirationDate: c.expires } : {}),
    ...(sameSite ? { sameSite } : {})
  }
}

// ── The HTTP side: /json/version and /json/list, then the WebSocket upgrade ──

function servePort(entry: SiloPort, internalPort: number): void {
  const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_MESSAGE })
  const server = createServer((req, res) => {
    void answerHttp(req, res, entry, internalPort).catch((err) => {
      console.error('[automation] http:', err)
      if (!res.headersSent) res.writeHead(500)
      res.end()
    })
  })
  server.on('upgrade', (req: IncomingMessage, socket: Duplex, head: Buffer) => {
    try {
      const path = (req.url ?? '').split('?')[0]
      const page = /^\/devtools\/page\/([^/]+)$/.exec(path)
      if (!path.startsWith('/devtools/browser') && !page) {
        socket.destroy()
        return
      }
      wss.handleUpgrade(req, socket, head, (client) => {
        socket.on('error', () => client.terminate())
        new BrowserBridge(client, entry, internalPort, page?.[1])
      })
    } catch (err) {
      console.error('[automation] upgrade:', err)
      socket.destroy()
    }
  })
  server.on('error', (err) => console.error(`[automation] port ${entry.port}:`, err))
  server.listen(entry.port, '127.0.0.1')
}

function fetchJson(internalPort: number, path: string): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const req = get({ host: '127.0.0.1', port: internalPort, path, timeout: 5000 }, (res) => {
      let body = ''
      res.setEncoding('utf8')
      res.on('data', (chunk) => (body += chunk))
      res.on('end', () => {
        try {
          resolve(JSON.parse(body))
        } catch (err) {
          reject(err)
        }
      })
    })
    req.on('timeout', () => req.destroy(new Error('timeout')))
    req.on('error', reject)
  })
}

async function answerHttp(
  req: IncomingMessage,
  res: ServerResponse,
  entry: SiloPort,
  internalPort: number
): Promise<void> {
  const path = (req.url ?? '').split('?')[0].replace(/\/$/, '')
  const host = `127.0.0.1:${entry.port}`
  const send = (body: unknown): void => {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=UTF-8' })
    res.end(JSON.stringify(body, null, 2))
  }
  if (path === '/json/version') {
    const version = (await fetchJson(internalPort, '/json/version')) as Record<string, unknown>
    return send({ ...version, webSocketDebuggerUrl: `ws://${host}/devtools/browser/silo` })
  }
  if (path === '/json' || path === '/json/list') {
    const groupId = findGroupId(entry.silo)
    const context = groupId ? await siloContext(groupId) : null
    const list: Array<Record<string, unknown>> = []
    if (groupId && context) {
      const targets = (await fetchJson(internalPort, '/json/list')) as Array<
        Record<string, unknown>
      >
      const ids = new Set<string>()
      for (const wc of siloWebviews(siloSession(groupId))) {
        const target = await lookupTarget(wc)
        if (target) ids.add(target.targetId)
      }
      for (const t of targets) {
        if (typeof t.id !== 'string' || !ids.has(t.id)) continue
        list.push({
          ...t,
          type: 'page',
          webSocketDebuggerUrl: `ws://${host}/devtools/page/${t.id}`,
          devtoolsFrontendUrl: ''
        })
      }
    }
    return send(list)
  }
  res.writeHead(404)
  res.end()
}

function connectUpstream(internalPort: number, path: string): WebSocket {
  return new WebSocket(`ws://127.0.0.1:${internalPort}${path}`, {
    perMessageDeflate: false,
    maxPayload: MAX_MESSAGE
  })
}

/** Both ends close together; errors on either end only close them */
function pair(client: WebSocket, upstream: WebSocket): void {
  const closeBoth = (): void => {
    if (client.readyState !== WebSocket.CLOSED) client.terminate()
    if (upstream.readyState !== WebSocket.CLOSED) upstream.terminate()
  }
  client.on('close', closeBoth)
  upstream.on('close', closeBoth)
  client.on('error', closeBoth)
  upstream.on('error', closeBoth)
}

/** Opens a child tab in the silo and finds it: the one webview that wasn't there before */
async function openTab(
  groupId: string,
  url: string
): Promise<{ targetId: string; deadline: number } | string> {
  const ses = siloSession(groupId)
  const before = new Set(siloWebviews(ses).map((wc) => wc.id))
  const answer = await askWindow({ op: 'open', groupId, url })
  if (answer.error) return answer.error
  const deadline = Date.now() + NEW_TAB_MS
  while (Date.now() < deadline) {
    for (const wc of siloWebviews(ses)) {
      if (before.has(wc.id)) continue
      const target = await lookupTarget(wc)
      if (target) return { targetId: target.targetId, deadline }
    }
    await delay(50)
  }
  return 'The new tab did not appear'
}

// ── The browser endpoint: the silo seen as a whole browser ──

interface PendingCall {
  clientId?: number
  /** The client's session: Chromium leaves it out of its "no such session" errors, and a
   *  client that routes answers by session (Playwright) would wait for the answer forever */
  sessionId?: string
  /** Turns Chromium's answer into the client's; undefined drops it */
  transform?: (msg: Message) => Promise<Message | undefined>
  /** The bridge's own call: the answer goes here, not to the client */
  internal?: (msg: Message) => void
}

interface PageSession {
  targetId: string
  /** The browser session it was attached through (Playwright's newCDPSession); none = root */
  parent?: string
}

class BrowserBridge {
  private upstream: WebSocket | null = null
  private queued: string[] = []
  private nextId = 0
  private calls = new Map<number, PendingCall>()
  /** Sessions on the browser target (Target.attachToBrowserTarget): treated like the root */
  private browserSessions = new Set<string>()
  /** Sessions on the silo's own pages */
  private pageSessions = new Map<string, PageSession>()
  /** Sessions below those (frames, workers) */
  private childSessions = new Set<string>()
  /** Silo targets this client has heard about */
  private known = new Set<string>()
  /** Sidebar tabs the client closed: they stay open in Silo, but not for this client */
  private hidden = new Set<string>()
  private autoAttach = false
  private attachWaiters = new Map<string, () => void>()
  private events: Promise<void> = Promise.resolve()
  /** A page endpoint: the session on that page stands for the client's root */
  private pageSession: string | null = null
  /** What a page endpoint's client sent before its session was there */
  private pageQueue: string[] | null = null

  constructor(
    private client: WebSocket,
    private entry: SiloPort,
    internalPort: number,
    /** Set for a page endpoint (`/devtools/page/<id>`) */
    private pageTarget?: string
  ) {
    if (pageTarget) this.pageQueue = []
    client.on('message', (data) => {
      if (this.pageQueue) this.pageQueue.push(data.toString())
      else this.handle(data.toString())
    })
    void this.connect(internalPort)
  }

  private handle(text: string): void {
    void this.fromClient(text).catch((err) => console.error('[automation] request:', err))
  }

  /** Chromium's browser endpoint needs its own id: read it from /json/version */
  private async connect(internalPort: number): Promise<void> {
    try {
      const version = (await fetchJson(internalPort, '/json/version')) as Record<string, unknown>
      const path = new URL(String(version.webSocketDebuggerUrl)).pathname
      if (this.client.readyState !== WebSocket.OPEN) return
      const upstream = connectUpstream(internalPort, path)
      this.upstream = upstream
      pair(this.client, upstream)
      upstream.on('open', () => this.queued.splice(0).forEach((text) => upstream.send(text)))
      upstream.on('message', (data) => {
        let msg: Message
        try {
          msg = JSON.parse(data.toString()) as Message
        } catch {
          return
        }
        // In order: Playwright expects a target's attach event before the answer that names it
        this.events = this.events
          .then(() => this.fromChromium(msg))
          .catch((err) => console.error('[automation] event:', err))
      })
      if (this.pageTarget) await this.attachPage(this.pageTarget)
    } catch (err) {
      console.error('[automation] connect:', err)
      this.client.terminate()
    }
  }

  /** Chromium's own page endpoint drops a webview's connection; a session on it works */
  private async attachPage(targetId: string): Promise<void> {
    const groupId = this.groupId()
    const wc = groupId ? await webviewOfTarget(groupId, targetId) : null
    const answer = wc ? await this.call('Target.attachToTarget', { targetId, flatten: true }) : null
    const sessionId = answer?.result?.sessionId
    // Its attach event, handled before the answer, keeps it as one of this silo's pages
    if (typeof sessionId !== 'string' || !this.pageSessions.has(sessionId)) {
      this.client.close(1011, 'No such page in this silo')
      return
    }
    this.pageSession = sessionId
    const queued = this.pageQueue ?? []
    this.pageQueue = null
    queued.forEach((text) => this.handle(text))
  }

  // ── Sending ──

  private toClient(msg: Message): void {
    if (this.pageTarget) {
      // A page endpoint's client is the page: what the browser says is not for it
      if (!msg.sessionId) {
        const params = msg.params ?? {}
        if (msg.method === 'Target.detachedFromTarget' && params.sessionId === this.pageSession) {
          this.client.close()
        }
        return
      }
      if (msg.sessionId === this.pageSession) {
        msg = { ...msg }
        delete msg.sessionId
      }
    }
    if (this.client.readyState === WebSocket.OPEN) this.client.send(JSON.stringify(msg))
  }

  private toChromium(msg: Message, call: PendingCall): void {
    const id = ++this.nextId
    this.calls.set(id, call)
    const text = JSON.stringify({ ...msg, id })
    if (this.upstream?.readyState === WebSocket.OPEN) this.upstream.send(text)
    else if (!this.upstream || this.upstream.readyState === WebSocket.CONNECTING) {
      this.queued.push(text)
    }
  }

  private forward(msg: Message, transform?: PendingCall['transform']): void {
    this.toChromium(msg, { clientId: msg.id, sessionId: msg.sessionId, transform })
  }

  /** The bridge's own call; resolves to Chromium's answer (or an error after a while) */
  private call(method: string, params: Reply = {}, sessionId?: string): Promise<Message> {
    return withTimeout(
      new Promise<Message>((resolve) =>
        this.toChromium(
          { method, params, ...(sessionId ? { sessionId } : {}) },
          { internal: resolve }
        )
      ),
      LOOKUP_MS,
      { error: { code: -32000, message: 'timeout' } }
    )
  }

  /** Fire and forget */
  private send(method: string, params: Reply = {}, sessionId?: string): void {
    this.toChromium({ method, params, ...(sessionId ? { sessionId } : {}) }, { internal: () => {} })
  }

  private reply(msg: Message, result: Reply): void {
    this.toClient({ id: msg.id, result, ...(msg.sessionId ? { sessionId: msg.sessionId } : {}) })
  }

  private fail(msg: Message, message: string): void {
    this.toClient({
      id: msg.id,
      error: { code: -32000, message },
      ...(msg.sessionId ? { sessionId: msg.sessionId } : {})
    })
  }

  // ── Which targets are this silo's ──

  private groupId(): string | null {
    return findGroupId(this.entry.silo)
  }

  private async context(): Promise<string | null> {
    const groupId = this.groupId()
    return groupId ? siloContext(groupId) : null
  }

  private async isSilo(info: TargetInfo | undefined): Promise<boolean> {
    if (!info || this.hidden.has(info.targetId) || !info.browserContextId) return false
    const groupId = this.groupId()
    const context = groupId ? await siloContext(groupId) : null
    return context !== null && info.browserContextId === context
  }

  private async isSiloTarget(targetId: unknown): Promise<boolean> {
    if (typeof targetId !== 'string') return false
    if (this.known.has(targetId)) return !this.hidden.has(targetId)
    const answer = await this.call('Target.getTargetInfo', { targetId })
    return this.isSilo(answer.result?.targetInfo as TargetInfo | undefined)
  }

  private isBrowserLevel(sessionId: string | undefined): boolean {
    return !sessionId || this.browserSessions.has(sessionId)
  }

  // ── From Chromium ──

  private async fromChromium(msg: Message): Promise<void> {
    if (typeof msg.id === 'number') {
      const call = this.calls.get(msg.id)
      if (!call) return
      this.calls.delete(msg.id)
      if (call.internal) return call.internal(msg)
      const answer = {
        ...msg,
        id: call.clientId,
        ...(call.sessionId ? { sessionId: call.sessionId } : {})
      }
      const out = call.transform && !answer.error ? await call.transform(answer) : answer
      if (out) this.toClient(out)
      return
    }
    const params = msg.params ?? {}
    if (!this.isBrowserLevel(msg.sessionId)) {
      const sessionId = msg.sessionId as string
      if (!this.pageSessions.has(sessionId) && !this.childSessions.has(sessionId)) return
      // Target discovery on a page session reports every target, not only the page's own
      if (msg.method === 'Target.targetCreated' || msg.method === 'Target.targetInfoChanged') {
        const info = params.targetInfo as TargetInfo
        if (!(await this.isSilo(info))) return
        this.known.add(info.targetId)
        return this.toClient({ ...msg, params: { ...params, targetInfo: asPage(info) } })
      }
      if (msg.method === 'Target.targetDestroyed' || msg.method === 'Target.targetCrashed') {
        if (this.known.has(String(params.targetId))) this.toClient(msg)
        return
      }
      if (msg.method === 'Target.attachedToTarget') this.childSessions.add(String(params.sessionId))
      if (msg.method === 'Target.detachedFromTarget') {
        this.childSessions.delete(String(params.sessionId))
      }
      return this.toClient(msg)
    }
    // The root or a browser session: only this silo's targets get through
    switch (msg.method) {
      case 'Target.attachedToTarget': {
        const info = params.targetInfo as TargetInfo
        const sessionId = String(params.sessionId)
        if (info.type === 'browser') {
          // The client's own Target.attachToBrowserTarget: Chromium announces it before answering
          this.browserSessions.add(sessionId)
          return this.toClient(msg)
        }
        if (!(await this.isSilo(info))) {
          // Another silo or the app window: let it run and let go of it
          if (params.waitingForDebugger === true) {
            this.send('Runtime.runIfWaitingForDebugger', {}, sessionId)
          }
          return this.send('Target.detachFromTarget', { sessionId }, msg.sessionId)
        }
        this.pageSessions.set(sessionId, { targetId: info.targetId, parent: msg.sessionId })
        this.known.add(info.targetId)
        this.toClient({ ...msg, params: { ...params, targetInfo: asPage(info) } })
        this.attachWaiters.get(info.targetId)?.()
        return
      }
      case 'Target.detachedFromTarget': {
        const sessionId = String(params.sessionId)
        if (this.browserSessions.delete(sessionId)) {
          // Pages attached through it go with it
          for (const [id, page] of this.pageSessions) {
            if (page.parent === sessionId) this.pageSessions.delete(id)
          }
          return this.toClient(msg)
        }
        if (this.pageSessions.delete(sessionId)) this.toClient(msg)
        return
      }
      case 'Target.targetCreated':
      case 'Target.targetInfoChanged': {
        const info = params.targetInfo as TargetInfo
        if (!(await this.isSilo(info))) return
        this.known.add(info.targetId)
        return this.toClient({ ...msg, params: { ...params, targetInfo: asPage(info) } })
      }
      case 'Target.targetDestroyed':
        if (this.known.has(String(params.targetId))) {
          if (!msg.sessionId) this.known.delete(String(params.targetId))
          this.toClient(msg)
        }
        return
      case 'Target.targetCrashed':
        if (this.known.has(String(params.targetId))) this.toClient(msg)
        return
      default:
        return this.toClient(msg)
    }
  }

  // ── From the client ──

  private async fromClient(text: string): Promise<void> {
    let msg: Message
    try {
      msg = JSON.parse(text) as Message
    } catch {
      return
    }
    if (typeof msg.id !== 'number' || typeof msg.method !== 'string') return
    if (this.pageSession && !msg.sessionId) msg.sessionId = this.pageSession
    const params = msg.params ?? {}

    if (!this.isBrowserLevel(msg.sessionId)) {
      const sessionId = msg.sessionId as string
      const page = this.pageSessions.get(sessionId)
      if (!page && !this.childSessions.has(sessionId)) {
        return this.fail(msg, 'No session with given id')
      }
      if (page && msg.method === 'Page.reload') {
        // On a webview Chromium reloads the outermost frame: Silo's own window
        return this.toChromium(
          { method: 'Runtime.evaluate', params: { expression: 'location.reload()' }, sessionId },
          { clientId: msg.id, transform: async (m) => ({ id: m.id, sessionId, result: {} }) }
        )
      }
      if (page && msg.method === 'Page.close') {
        return this.reply(msg, await this.closeTarget(page.targetId))
      }
      // On a page these act on the silo's whole partition, and a silo's cookies are its account
      if (msg.method === 'Storage.clearCookies' || msg.method === 'Network.clearBrowserCookies') {
        return this.fail(msg, "Clearing a silo's cookies would sign it out: not available")
      }
      // A site's data with its cookies, the same
      if (
        (msg.method === 'Storage.clearDataForOrigin' ||
          msg.method === 'Storage.clearDataForStorageKey') &&
        /\b(all|cookies)\b/.test(String(params.storageTypes))
      ) {
        return this.fail(msg, "Clearing a silo's cookies would sign it out: not available")
      }
      // A page reaches any context it names (Storage.getCookies, for one): only the silo's own
      if (
        params.browserContextId !== undefined &&
        params.browserContextId !== (await this.context())
      ) {
        return this.fail(msg, 'A silo is one browser context: new contexts are not supported')
      }
      // Target and Browser answer on a page session as they do on the root, reaching every
      // target and Silo's window: the same rules apply, below
      if (!msg.method.startsWith('Target.') && !msg.method.startsWith('Browser.')) {
        return this.forward(msg)
      }
    }

    switch (msg.method) {
      // Closing is Silo's, and its window stays where it was put (automation runs it off screen)
      case 'Browser.close':
      case 'Browser.setDownloadBehavior':
      case 'Browser.setWindowBounds':
        return this.reply(msg, {})
      // Chromium can't find a silo's context by id, and without one these would apply to Silo's window
      case 'Browser.grantPermissions':
      case 'Browser.resetPermissions':
      case 'Browser.setPermission':
        return this.fail(msg, 'Not available through a silo: permissions are asked in Silo')
      case 'Browser.crash':
      case 'Browser.crashGpuProcess':
        return this.fail(msg, 'Not available through a silo')
      case 'Target.getBrowserContexts':
        return this.reply(msg, { browserContextIds: [] })
      case 'Target.createBrowserContext':
      case 'Target.disposeBrowserContext':
        return this.fail(msg, 'A silo is one browser context: new contexts are not supported')
      case 'Target.attachToBrowserTarget':
        if (this.pageSession) return this.fail(msg, 'Not available on a page endpoint')
        return this.forward(msg, async (answer) => {
          const sessionId = answer.result?.sessionId
          if (typeof sessionId === 'string') this.browserSessions.add(sessionId)
          return answer
        })
      case 'Target.setAutoAttach':
        if (!msg.sessionId) this.autoAttach = params.autoAttach === true
        return this.forward(msg)
      case 'Target.createTarget': {
        const url = typeof params.url === 'string' && params.url ? params.url : 'about:blank'
        const result = await this.createTarget(url)
        return typeof result === 'string' ? this.fail(msg, result) : this.reply(msg, result)
      }
      case 'Target.closeTarget':
        if (!(await this.isSiloTarget(params.targetId))) {
          return this.fail(msg, 'No target with given id found')
        }
        return this.reply(msg, await this.closeTarget(String(params.targetId)))
      case 'Target.activateTarget':
        if (!(await this.isSiloTarget(params.targetId))) {
          return this.fail(msg, 'No target with given id found')
        }
        return this.reply(msg, {})
      case 'Target.attachToTarget':
        if (!(await this.isSiloTarget(params.targetId))) {
          return this.fail(msg, 'No target with given id found')
        }
        return this.forward(msg, async (answer) => {
          const sessionId = answer.result?.sessionId
          if (typeof sessionId === 'string' && !this.pageSessions.has(sessionId)) {
            this.pageSessions.set(sessionId, {
              targetId: String(params.targetId),
              parent: msg.sessionId
            })
          }
          return answer
        })
      case 'Target.getTargetInfo':
        if (params.targetId === undefined) return this.forward(msg)
        if (!(await this.isSiloTarget(params.targetId))) {
          return this.fail(msg, 'No target with given id found')
        }
        return this.forward(msg, async (answer) => {
          const info = answer.result?.targetInfo as TargetInfo | undefined
          return info
            ? { ...answer, result: { ...answer.result, targetInfo: asPage(info) } }
            : answer
        })
      case 'Target.getTargets':
        return this.forward(msg, async (answer) => {
          const infos = (answer.result?.targetInfos ?? []) as TargetInfo[]
          const mine: TargetInfo[] = []
          for (const info of infos) if (await this.isSilo(info)) mine.push(asPage(info))
          return { ...answer, result: { ...answer.result, targetInfos: mine } }
        })
      case 'Storage.getCookies':
      case 'Storage.setCookies':
      case 'Storage.clearCookies':
        return this.cookies(msg)
      default:
        // Storage, Fetch or Network without a page means the default context or every target: Silo's
        // own window too
        if (/^(Storage|Fetch|Network)\./.test(msg.method)) {
          return this.fail(msg, 'Not available through a silo')
        }
        // Anything else that names a target or a context only gets through for this silo's own
        if (params.browserContextId !== undefined) {
          return this.fail(msg, 'A silo is one browser context: new contexts are not supported')
        }
        if (params.targetId !== undefined && !(await this.isSiloTarget(params.targetId))) {
          return this.fail(msg, 'No target with given id found')
        }
        return this.forward(msg)
    }
  }

  // ── What Silo does in Chromium's place ──

  private async createTarget(url: string): Promise<Reply | string> {
    const groupId = this.groupId()
    if (!groupId) return `No silo named "${this.entry.silo}"`
    const found = (opening.get(groupId) ?? Promise.resolve()).then(() => openTab(groupId, url))
    const turn = found.then(
      () => undefined,
      () => undefined
    )
    opening.set(groupId, turn)
    void turn.then(() => {
      if (opening.get(groupId) === turn) opening.delete(groupId)
    })
    const tab = await found
    if (typeof tab === 'string') return tab
    await this.attached(tab.targetId, tab.deadline)
    return { targetId: tab.targetId }
  }

  /** With auto-attach on, the client hears of a new target before the answer that names it */
  private attached(targetId: string, deadline: number): Promise<void> {
    const already = [...this.pageSessions.values()].some((s) => s.targetId === targetId)
    if (!this.autoAttach || already) return Promise.resolve()
    return withTimeout(
      new Promise<void>((resolve) => this.attachWaiters.set(targetId, resolve)),
      Math.max(0, deadline - Date.now()),
      undefined
    ).finally(() => this.attachWaiters.delete(targetId))
  }

  private async closeTarget(targetId: string): Promise<Reply> {
    const groupId = this.groupId()
    const wc = groupId ? await webviewOfTarget(groupId, targetId) : null
    if (wc && (await askWindow({ op: 'close', webContentsId: wc.id })).closed) {
      return { success: true }
    }
    // A sidebar tab: the client lets go of it and stops seeing it; the tab stays in Silo
    this.hidden.add(targetId)
    for (const [sessionId, page] of this.pageSessions) {
      if (page.targetId === targetId)
        this.send('Target.detachFromTarget', { sessionId }, page.parent)
    }
    if (this.known.delete(targetId)) {
      this.toClient({ method: 'Target.targetDestroyed', params: { targetId } })
    }
    return { success: true }
  }

  private async cookies(msg: Message): Promise<void> {
    const params = msg.params ?? {}
    const groupId = this.groupId()
    if (!groupId) return this.fail(msg, `No silo named "${this.entry.silo}"`)
    if (params.browserContextId && params.browserContextId !== (await siloContext(groupId))) {
      return this.fail(
        msg,
        `Failed to find browser context for id ${String(params.browserContextId)}`
      )
    }
    const ses = siloSession(groupId)
    try {
      if (msg.method === 'Storage.getCookies') {
        return this.reply(msg, { cookies: (await ses.cookies.get({})).map(toCdpCookie) })
      }
      if (msg.method === 'Storage.setCookies') {
        const list = Array.isArray(params.cookies) ? params.cookies : []
        for (const cookie of list) {
          await ses.cookies.set(fromCdpCookie(cookie as Record<string, unknown>))
        }
        return this.reply(msg, {})
      }
      return this.fail(msg, "Clearing a silo's cookies would sign it out: not available")
    } catch (err) {
      return this.fail(msg, err instanceof Error ? err.message : String(err))
    }
  }
}
