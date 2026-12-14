import { randomUUID } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'

export interface SandboxOptions {
  baseUrl?: string
  token?: string
  profile?: string
  ttlSeconds?: number
}

export interface Result {
  id: string
  state: 'exited' | 'failed' | 'timed_out' | 'canceled' | 'rejected' | 'unknown'
  exitCode: number | null
  stdout: string
  stderr: string
}

function client(baseUrl: string, token: string) {
  const url = baseUrl.replace(/\/+$/, '') + '/v1/sandboxes'
  return async (method: string, path: string, data?: object, seconds = 30) => {
    const headers: Record<string, string> = { Authorization: 'Bearer ' + token }
    let body
    if (method === 'POST') {
      headers['Content-Type'] = 'application/json'
      headers['Idempotency-Key'] = randomUUID()
      body = JSON.stringify(data)
    } else if (data instanceof Uint8Array) {
      headers['Content-Type'] = 'application/octet-stream'
      body = data
    }
    const response = await fetch(url + path, {
      method, headers, body, redirect: 'error', signal: AbortSignal.timeout(seconds * 1000),
    })
    if (!response.ok) throw new Error(`KiteBox HTTP ${response.status}: ${await response.text()}`)
    return response
  }
}

export class Sandbox {
  private constructor(readonly id: string, private readonly request: ReturnType<typeof client>) {}

  static async create({
    baseUrl = process.env.KITEBOX_URL ?? 'http://127.0.0.1:8090',
    token = process.env.KITEBOX_TOKEN, profile = 'python', ttlSeconds = 300,
  }: SandboxOptions = {}): Promise<Sandbox> {
    if (!token) throw new Error('Set KITEBOX_TOKEN or pass token')
    const request = client(baseUrl, token)
    const response = await request('POST', '', { profile, ttl_seconds: ttlSeconds })
    const { id } = await response.json() as { id: string }
    const box = new Sandbox(id, request)
    try {
      await box.wait('Ready', 130)
      return box
    } catch (error) {
      await box.close().catch(() => {})
      throw error
    }
  }

  private async wait(target: string, seconds: number) {
    const deadline = Date.now() + seconds * 1000
    while (Date.now() < deadline) {
      const response = await this.request('GET', '/' + this.id)
      const info = await response.json() as { state: string, reason?: string }
      if (info.state === target) return
      if (info.state === 'Terminated') throw new Error('Sandbox terminated: ' + info.reason)
      await sleep(500)
    }
    throw new Error(`Sandbox ${this.id} did not reach ${target}`)
  }

  async run(argv: string[], timeoutSeconds = 30): Promise<Result> {
    const path = `/${this.id}/executions`
    const response = await this.request('POST', path, { argv, timeout_seconds: timeoutSeconds })
    const { id, state } = await response.json() as { id: string, state: string }
    if (state === 'rejected') return { id, state, exitCode: null, stdout: '', stderr: '' }

    const events = await this.request('GET', `${path}/${id}/events`, undefined, timeoutSeconds + 30)
    const stdout: Buffer[] = [], stderr: Buffer[] = []
    const decoder = new TextDecoder()
    let pending = ''
    // Each SSE data line holds one JSON object and can span network chunks.
    if (!events.body) throw new Error('Missing KiteBox event stream')
    for await (const chunk of events.body) {
      const lines = (pending + decoder.decode(chunk, { stream: true })).split('\n')
      pending = lines.pop()!
      for (const line of lines) {
        if (!line.startsWith('data:')) continue
        const { stream, data, result } = JSON.parse(line.slice(5))
        if (stream === 'gap') throw new Error('KiteBox dropped part of the output')
        if (stream === 'stdout') stdout.push(Buffer.from(data, 'base64'))
        if (stream === 'stderr') stderr.push(Buffer.from(data, 'base64'))
        if (stream === 'result') {
          return {
            id, state: result.state, exitCode: result.exit_code ?? null,
            stdout: Buffer.concat(stdout).toString(), stderr: Buffer.concat(stderr).toString(),
          }
        }
      }
    }
    throw new Error('KiteBox stream ended before the result')
  }

  runCode(code: string, timeoutSeconds = 30): Promise<Result> {
    return this.run(['python', '-c', code], timeoutSeconds)
  }

  async writeFile(path: string, data: Uint8Array): Promise<void> {
    const response = await this.request('PUT', `/${this.id}/files?path=${encodeURIComponent(path)}`, data, 125)
    await response.text()
  }

  async readFile(path: string): Promise<Uint8Array> {
    const response = await this.request('GET', `/${this.id}/files?path=${encodeURIComponent(path)}`, undefined, 125)
    return new Uint8Array(await response.arrayBuffer())
  }

  async close(): Promise<void> {
    const response = await this.request('DELETE', '/' + this.id)
    await response.text()
    await this.wait('Terminated', 30)
  }
}
