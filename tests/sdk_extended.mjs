import assert from 'node:assert/strict'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { Sandbox, SandboxPool } from '../sdk/typescript/dist/index.js'

const box = await Sandbox.create({ workspace: 'ts', idempotencyKey: 'ts-create' })
try {
  const [attached] = await Sandbox.listWorkspaces()
  assert.equal(attached.state, 'attached')
  await assert.rejects(Sandbox.deleteWorkspace(attached.name, attached.workspace_id), e => e.status === 409)
  assert((await Sandbox.list({ limit: 100 })).some(info => info.id === box.id))
  assert((await Sandbox.metrics()).includes(`sandbox="${box.id}"`))
  assert.deepEqual(await Sandbox.list({ offset: 100 }), [])
  assert.equal(box.portUrl(4500), `${process.env.KITEBOX_URL}/v1/sandboxes/${box.id}/ports/4500/`)
  const connected = await Sandbox.connect(box.id)
  assert.equal((await Sandbox.create({ workspace: 'ts', idempotencyKey: 'ts-create' })).id, box.id)
  assert.equal((await connected.renew(500)).state, 'Ready')
  await box.writeFile('dir/data', Buffer.from('1'))
  assert.equal((await box.listFiles('dir'))[0].name, 'data')
  const result = await connected.run(['sh', '-c', 'cat data; printf "%s" "$X"; cat'],
    { cwd: 'dir', env: { X: 'hello' }, stdin: '2' })
  assert.equal(result.stdout, '1hello2')
  const prefix = await box.run(['sh', '-c', 'printf abcd; printf 1234 >&2'], { maxOutputBytes: 5 })
  assert(prefix.outputTruncated && prefix.stdout.length + prefix.stderr.length === 5 && prefix.exitCode === 0)
  await box.removeFile('dir/data')
  const command = ['sh', '-c', 'head -c 1048576 /dev/zero; echo done >> marker; exit 7']
  const job = await box.start(command, { idempotencyKey: 'ts-big' })
  for (let i = 0; i < 100 && (await job.status()).state !== 'exited'; i++) await sleep(20)
  for await (const event of job.events()) {
    assert.equal(event.stream, 'gap')
    break
  }
  const big = await connected.execution(job.id).wait(1000)
  assert.equal(big.exitCode, 7)
  assert(big.outputTruncated && big.stdout.length <= 1000)
  assert.equal((await box.start(command, { idempotencyKey: 'ts-big' })).id, job.id)
  assert.equal(Buffer.from(await box.readFile('marker')).toString(), 'done\n')
  const live = await box.start(['sh', '-c', 'echo start; cat'], { interactive: true })
  let after = 0
  for await (const event of live.events()) {
    assert.equal(event.data.toString(), 'start\n')
    after = event.seq
    break
  }
  await connected.execution(live.id).write('tail', true)
  const tail = []
  for await (const event of live.events(after)) tail.push(event)
  assert.equal(Buffer.concat(tail.map(e => e.data)).toString(), 'tail')
  assert.equal(tail.at(-1).result.exit_code, 0)
  const tty = await box.start(['sh', '-c', 'read a; stty size; echo got-$a'], { pty: true })
  await tty.resize(30, 90)
  await tty.write('hello\n')
  const output = (await tty.wait()).stdout
  assert(output.includes('30 90') && output.includes('got-hello'), output)
  const long = await box.start(['sh', '-c', 'echo ready; sleep 20'])
  for await (const event of long.events()) {
    assert.equal(event.data.toString(), 'ready\n')
    break
  }
  assert.equal((await box.pause()).state, 'Paused')
  await assert.rejects(box.start(['true']), e => e.status === 409)
  await long.cancel()
  assert.equal((await long.wait()).state, 'canceled')
  assert.equal((await box.resume()).state, 'Ready')
  const tmp = await mkdtemp(join(tmpdir(), 'kitebox-sdk-'))
  try {
    await writeFile(join(tmp, 'input'), 'hello')
    await box.uploadDir(tmp, 'sample')
    await box.downloadDir(join(tmp, 'out'), 'sample')
    assert.equal(await readFile(join(tmp, 'out/input'), 'utf8'), 'hello')
    const clone = await box.clone()
    try {
      assert.equal(Buffer.from(await clone.readFile('sample/input')).toString(), 'hello')
      assert.equal((await clone.run(['ln', '-s', 'input', 'sample/link'])).exitCode, 0)
      await assert.rejects(clone.snapshot(), /Unsupported snapshot entry/)
    } finally { await clone.close() }
  } finally { await rm(tmp, { recursive: true }) }
} finally {
  await box.close()
  const [idle] = await Sandbox.listWorkspaces()
  assert.equal(idle.state, 'idle')
  assert(idle.idle_since > 0 && !idle.expires_at)
  await Sandbox.deleteWorkspace(idle.name, idle.workspace_id)
  await box.releaseWorkspace()
  assert.deepEqual(await Sandbox.listWorkspaces(), [])
}
const pool = new SandboxPool(1, { profile: 'tiny' })
try {
  await pool.fill()
  const small = await pool.take()
  try {
    assert.equal((await small.budget()).executions_remaining, 2)
    await small.run(['true'])
    await small.run(['true'])
    assert.equal((await small.budget()).executions_remaining, 0)
    assert.equal((await small.run(['true'])).reason, 'execution_limit')
  } finally { await small.close() }
} finally { await pool.close() }
console.log('Verified TypeScript execution recovery, interactive jobs, workspace, clone and pool')
