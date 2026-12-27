import { randomUUID } from 'node:crypto'
import { mkdir, readdir, lstat, readFile, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'

export interface Connection {
  baseUrl?: string
  token?: string
}
export interface SandboxOptions extends Connection {
  profile?: string
  ttlSeconds?: number
  workspace?: string
  idempotencyKey?: string
}
export interface CommandOptions {
  timeoutSeconds?: number
  idempotencyKey?: string
  cwd?: string
  env?: Record<string, string>
  stdin?: string | Uint8Array
  interactive?: boolean
  pty?: boolean
}
export interface RunOptions extends CommandOptions {
  maxOutputBytes?: number
}
export interface SandboxInfo {
  id: string
  profile: string
  state: 'Provisioning' | 'Ready' | 'Paused' | 'Unavailable' | 'Terminating' | 'Terminated'
  version: number
  created_at: number
  expires_at: number
  workspace?: string
  workspace_id?: string
  reason?: string
  ports?: number[]
  health?: Record<string, unknown>
}
export interface Result {
  id: string
  state: 'exited' | 'failed' | 'timed_out' | 'canceled' | 'rejected' | 'unknown'
  exitCode: number | null
  stdout: string
  stderr: string
  outputTruncated: boolean
  reason?: string
}
export interface ExecutionInfo {
  id: string
  state: Result['state'] | 'dispatching' | 'running'
  exit_code?: number
  reason?: string
}
export interface ExecutionEvent {
  seq: number
  stream: 'stdout' | 'stderr' | 'gap' | 'result'
  data: Uint8Array
  result?: ExecutionInfo
}
export interface FileEntry {
  name: string
  size?: number
  directory?: boolean
  special?: boolean
}
export type Snapshot = Map<string, Uint8Array>

export class HTTPError extends Error {
  constructor(readonly status: number, readonly code: string) {
    super(`KiteBox HTTP ${status}: ${code}`)
  }
}
export class StreamError extends Error {
  constructor(readonly executionId: string, readonly lastEventId: number) {
    super(`Execution ${executionId} interrupted after event ${lastEventId}`)
  }
}

function validID(id: string) {
  if (!/^[0-9a-f]{32}$/.test(id)) throw new Error('Invalid KiteBox ID')
  return id
}
function client({ baseUrl = process.env.KITEBOX_URL ?? 'http://127.0.0.1:8090',
  token = process.env.KITEBOX_TOKEN }: Connection) {
  if (!token) throw new Error('Set KITEBOX_TOKEN or pass token')
  const url = baseUrl.replace(/\/+$/, '') + '/v1'
  async function request(method: string, path: string, data?: object, extra = {}, seconds = 30) {
    const headers: Record<string, string> = { Authorization: 'Bearer ' + token, ...extra }
    let body
    if (method === 'POST') {
      headers['Content-Type'] = 'application/json'
      body = JSON.stringify(data)
    } else if (data instanceof Uint8Array) {
      headers['Content-Type'] = 'application/octet-stream'
      body = data
    }
    const response = await fetch(url + path, {
      method, headers, body, redirect: 'error', signal: AbortSignal.timeout(seconds * 1000),
    })
    if (!response.ok) {
      const text = await response.text()
      let code = text
      try { code = JSON.parse(text).error ?? text } catch {}
      throw new HTTPError(response.status, code)
    }
    return response
  }
  async function json<T>(method: string, path: string, data?: object, headers = {}): Promise<T> {
    const text = await (await request(method, path, data, headers)).text()
    return (text ? JSON.parse(text) : undefined) as T
  }
  async function submit<T>(path: string, data: object, key: string = randomUUID()): Promise<T> {
    const post = () => json<T>('POST', path, data, { 'Idempotency-Key': key })
    try { return await post() } catch (error) {
      if (error instanceof HTTPError) throw error
      return post()
    }
  }
  return { request, json, submit }
}
type Client = ReturnType<typeof client>

export class Execution {
  private readonly path: string
  constructor(readonly id: string, box: string, private readonly api: Client, private readonly initial?: ExecutionInfo) {
    this.path = box + '/executions/' + validID(id)
  }
  status() { return this.api.json<ExecutionInfo>('GET', this.path) }
  cancel() { return this.api.json<ExecutionInfo>('DELETE', this.path) }
  write(data: string | Uint8Array = '', eof = false) {
    return this.api.json<void>('POST', this.path + '/input', { data: Buffer.from(data).toString('base64'), eof })
  }
  resize(rows: number, cols: number) {
    return this.api.json<void>('POST', this.path + '/input', { rows, cols })
  }
  async *events(after = 0, retries = 2): AsyncGenerator<ExecutionEvent> {
    if (!Number.isSafeInteger(after) || after < 0 || !Number.isInteger(retries) || retries < 0) {
      throw new RangeError('Invalid cursor or retry count')
    }
    for (let attempt = 0; attempt <= retries; attempt++) {
      try {
        const response = await this.api.request('GET', this.path + '/events', undefined,
          { 'Last-Event-ID': String(after) }, 86400)
        if (response.status === 204) return
        if (!response.body) throw new Error('Missing event stream')
        const decoder = new TextDecoder()
        let pending = ''
        for await (const chunk of response.body) {
          const lines = (pending + decoder.decode(chunk, { stream: true })).split('\n')
          pending = lines.pop()!
          for (const line of lines) {
            if (!line.startsWith('data:')) continue
            const { seq, stream, data, result } = JSON.parse(line.slice(5))
            after = seq
            yield { seq, stream, data: Buffer.from(data ?? '', 'base64'), result }
            if (stream === 'result') return
          }
        }
      } catch (error) {
        if (error instanceof HTTPError && ![404, 409, 429, 502, 503, 504].includes(error.status)) throw error
      }
      if (attempt < retries) await sleep(100 * (attempt + 1))
    }
    throw new StreamError(this.id, after)
  }
  async wait(maxOutputBytes = 1 << 20): Promise<Result> {
    if (!Number.isSafeInteger(maxOutputBytes) || maxOutputBytes < 0) throw new RangeError('Invalid output limit')
    let result = this.initial ?? await this.status()
    const stdout: Uint8Array[] = [], stderr: Uint8Array[] = []
    let outputTruncated = false
    if (result.state !== 'rejected' && result.state !== 'unknown') {
      try {
        for await (const event of this.events()) {
          if (event.stream === 'gap') outputTruncated = true
          if (event.stream === 'stdout' || event.stream === 'stderr') {
            const part = event.data.subarray(0, maxOutputBytes)
            if (part.length) (event.stream === 'stdout' ? stdout : stderr).push(part)
            maxOutputBytes -= part.length
            if (part.length < event.data.length) outputTruncated = true
          }
          if (event.result) { result = event.result; break }
        }
      } catch (error) {
        if (!(error instanceof StreamError)) throw error
        result = await this.status().catch(() => { throw error })
        if (result.state === 'running' || result.state === 'dispatching') throw error
        outputTruncated = true
      }
    }
    if (result.state === 'running' || result.state === 'dispatching') throw new StreamError(this.id, 0)
    return { id: this.id, state: result.state, exitCode: result.exit_code ?? null, reason: result.reason,
      stdout: Buffer.concat(stdout).toString(), stderr: Buffer.concat(stderr).toString(), outputTruncated }
  }
}

export class Sandbox {
  private readonly path: string
  private constructor(readonly id: string, private readonly api: Client) {
    this.path = '/sandboxes/' + validID(id)
  }
  static async connect(id: string, options: Connection = {}) {
    const box = new Sandbox(id, client(options))
    await box.info()
    return box
  }
  static async create(options: SandboxOptions = {}) {
    return this.open(client(options), options)
  }
  private static async open(api: Client, { profile = 'python', ttlSeconds = 300, workspace, idempotencyKey }: SandboxOptions) {
    const info = await api.submit<SandboxInfo>('/sandboxes', { profile, ttl_seconds: ttlSeconds, workspace }, idempotencyKey)
    const box = new Sandbox(info.id, api)
    if (info.state === 'Ready' || info.state === 'Paused') return box
    try {
      await box.wait('Ready', 130)
      return box
    } catch (error) {
      if (idempotencyKey === undefined) await box.close().catch(() => {})
      throw error
    }
  }
  private async wait(target: string, seconds: number) {
    const deadline = Date.now() + seconds * 1000
    let delay = 50
    while (Date.now() < deadline) {
      const info = await this.info()
      if (info.state === target) return
      if (info.state === 'Terminated') throw new Error('Sandbox terminated: ' + info.reason)
      await sleep(delay)
      delay = Math.min(delay * 2, 500)
    }
    throw new Error(`Sandbox ${this.id} did not reach ${target}`)
  }
  info() { return this.api.json<SandboxInfo>('GET', this.path) }
  budget() {
    return this.api.json<{ execution_limit: number, executions_remaining: number }>('GET', this.path + '/budget')
  }
  async renew(ttlSeconds = 300) {
    if (!Number.isInteger(ttlSeconds) || ttlSeconds <= 0) throw new RangeError('Positive TTL required')
    const info = await this.info()
    const expires_at = Math.max(info.expires_at, Math.floor(Date.now() / 1000) + ttlSeconds)
    return this.api.json<SandboxInfo>('POST', this.path + '/renew', { version: info.version, expires_at })
  }
  async pause() {
    return this.api.json<SandboxInfo>('POST', this.path + '/pause', { version: (await this.info()).version })
  }
  async resume() {
    return this.api.json<SandboxInfo>('POST', this.path + '/resume', { version: (await this.info()).version })
  }
  execution(id: string) { return new Execution(id, this.path, this.api) }
  async start(argv: string[], options: CommandOptions | number = {}) {
    const { timeoutSeconds = 30, cwd, env, stdin, interactive, pty, idempotencyKey }: CommandOptions =
      typeof options === 'number' ? { timeoutSeconds: options } : options
    const run = await this.api.submit<ExecutionInfo>(this.path + '/executions', {
      argv, timeout_seconds: timeoutSeconds, cwd, env, interactive, pty,
      stdin: stdin === undefined ? undefined : Buffer.from(stdin).toString('base64'),
    }, idempotencyKey)
    return new Execution(run.id, this.path, this.api, run)
  }
  async run(argv: string[], options: RunOptions | number = {}) {
    const limit = typeof options === 'number' ? undefined : options.maxOutputBytes
    if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) throw new RangeError('Invalid output limit')
    const job = await this.start(argv, options)
    return job.wait(limit)
  }
  runCode(code: string, options: RunOptions | number = {}) {
    return this.run(['python', '-c', code], options)
  }
  async writeFile(path: string, data: Uint8Array) {
    await (await this.api.request('PUT', this.path + '/files?path=' + encodeURIComponent(path), data, {}, 125)).text()
  }
  async readFile(path: string, limit = Infinity): Promise<Uint8Array> {
    const response = await this.api.request('GET', this.path + '/files?path=' + encodeURIComponent(path), undefined, {}, 125)
    const chunks: Uint8Array[] = []
    if (response.body) for await (const chunk of response.body) {
      limit -= chunk.length
      if (limit < 0) throw new Error('File exceeds remaining snapshot capacity')
      chunks.push(chunk)
    }
    return new Uint8Array(Buffer.concat(chunks))
  }
  async listFiles(path = '.') {
    const listing = await this.api.json<{ entries?: FileEntry[] }>('GET', this.path + '/entries?path=' + encodeURIComponent(path))
    return listing.entries ?? []
  }
  removeFile(path: string) {
    return this.api.json<void>('DELETE', this.path + '/files?path=' + encodeURIComponent(path))
  }
  async releaseWorkspace(timeout = 30) {
    const { workspace, workspace_id } = await this.info()
    if (!workspace || !workspace_id) throw new Error('No retained workspace')
    const deadline = Date.now() + timeout * 1000
    while (true) {
      try {
        return await this.api.json<void>('DELETE', '/workspaces/' + encodeURIComponent(workspace),
          undefined, { 'If-Match': '"' + validID(workspace_id) + '"' })
      } catch (error) {
        if (!(error instanceof HTTPError) || error.status !== 409 || error.code !== 'pending' || Date.now() >= deadline) throw error
        await sleep(500)
      }
    }
  }
  async close() {
    await this.api.json('DELETE', this.path)
    await this.wait('Terminated', 30)
  }
  async snapshot(path = '.'): Promise<Snapshot> {
    const files: Snapshot = new Map(), stack = ['']
    let count = 0, left = 64 << 20
    while (stack.length) {
      const prefix = stack.pop()!
      for (const entry of await this.listFiles(remote(path, prefix))) {
        if (++count > 1000 || entry.special || entry.name.includes('/')) throw new Error('Unsupported snapshot entry')
        const key = remote(prefix, entry.name)
        if (entry.directory) stack.push(key)
        else {
          const data = await this.readFile(remote(path, key), left)
          left -= data.length
          files.set(key, data)
        }
      }
    }
    return files
  }
  async restore(files: Snapshot, path = '.') {
    if (files.size > 1000 || [...files.values()].reduce((n, v) => n + v.length, 0) > 64 << 20) {
      throw new Error('Snapshot too large')
    }
    for (const [key, data] of files) await this.writeFile(remote(path, key), data)
  }
  async uploadDir(local: string, path = '.') {
    if (!(await lstat(local)).isDirectory()) throw new Error('Expected a local directory')
    for (const entry of await readdir(local, { withFileTypes: true })) {
      const file = join(local, entry.name), key = remote(path, entry.name)
      if (entry.isDirectory()) await this.uploadDir(file, key)
      else if (entry.isFile() && (await lstat(file)).size <= 64 << 20) await this.writeFile(key, await readFile(file))
      else throw new Error('Unsupported directory entry')
    }
  }
  async downloadDir(local: string, path = '.') {
    const files = await this.snapshot(path)
    await mkdir(local, { mode: 0o700 })
    for (const [key, data] of files) {
      const target = join(local, key)
      await mkdir(dirname(target), { recursive: true, mode: 0o700 })
      await writeFile(target, data, { flag: 'wx', mode: 0o600 })
    }
  }
  async clone(ttlSeconds = 300): Promise<Sandbox> {
    const files = await this.snapshot()
    const box = await Sandbox.open(this.api, { profile: (await this.info()).profile, ttlSeconds })
    try {
      await box.restore(files)
      return box
    } catch (error) {
      await box.close().catch(() => {})
      throw error
    }
  }
}

function remote(parent: string, key: string) {
  if (!key) return parent || '.'
  if (key.split('/').some(p => !p || p === '.' || p === '..') || /[\\:]/.test(key)) {
    throw new Error('Unsafe relative path')
  }
  return parent && parent !== '.' ? parent + '/' + key : key
}

/** A finite, explicitly refilled pool. A claimed sandbox is never returned. */
export class SandboxPool {
  private idle: Sandbox[] = []
  private readonly options: SandboxOptions
  constructor(private readonly size = 1,
    { profile, ttlSeconds, baseUrl, token }: Omit<SandboxOptions, 'workspace' | 'idempotencyKey'> = {}) {
    if (!Number.isInteger(size) || size < 1 || size > 16) throw new RangeError('Pool size must be 1–16')
    this.options = { profile, ttlSeconds, baseUrl, token }
  }
  async fill() {
    while (this.idle.length < this.size) this.idle.push(await Sandbox.create(this.options))
    return this
  }
  async take() {
    for (;;) {
      const box = this.idle.pop()
      if (!box) return Sandbox.create(this.options)
      try {
        const info = await box.info()
        if (info.state === 'Ready' && info.expires_at > Date.now() / 1000 + 5) return box
      } catch (error) {
        await box.close().catch(() => {})
        throw error
      }
      await box.close()
    }
  }
  async close() {
    const results = await Promise.allSettled(this.idle.splice(0).map(box => box.close()))
    for (const result of results) if (result.status === 'rejected') throw result.reason
  }
}
