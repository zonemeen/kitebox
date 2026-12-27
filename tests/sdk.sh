#!/bin/sh
# Run with both release packages installed and a local controller running.
set -eu
: "${KITEBOX_TOKEN:?Set KITEBOX_TOKEN for the test controller}"

python3 - <<'PY'
from kitebox import Sandbox

with Sandbox.create() as box:
    path = "测试 +#.bin"
    box.write_file(path, b"\x00\xff")
    assert box.read_file(path) == b"\x00\xff"
    result = box.run_code("print('你好' * 20000)")
    assert result.stdout == "你好" * 20000 + "\n" and result.exit_code == 0
    result = box.run(["sh", "-c", "echo error >&2; exit 7"])
    assert result.stderr == "error\n" and result.exit_code == 7
    assert box.run(["sleep", "5"], timeout_seconds=1).state == "timed_out"
PY

pnpm --dir sdk/typescript exec node --input-type=module <<'JS'
import assert from 'node:assert/strict'
const { Sandbox } = await import(process.env.KITEBOX_SDK_MODULE ?? '@kitebox/sdk')

const box = await Sandbox.create()
try {
  const path = '测试 +#.bin'
  const bytes = new Uint8Array([0, 255])
  await box.writeFile(path, bytes)
  assert.deepEqual(await box.readFile(path), bytes)
  const result = await box.runCode("print('你好' * 20000)")
  assert.equal(result.stdout, '你好'.repeat(20000) + '\n')
  assert.equal(result.exitCode, 0)
  const error = await box.run(['sh', '-c', 'echo error >&2; exit 7'])
  assert.equal(error.stderr, 'error\n')
  assert.equal(error.exitCode, 7)
  assert.equal((await box.run(['sleep', '5'], 1)).state, 'timed_out')
} finally {
  await box.close()
}
JS
