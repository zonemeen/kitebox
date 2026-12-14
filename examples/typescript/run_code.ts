import { Sandbox } from '@kitebox/sdk'

// Pass the Python source returned by your agent as the first argument.
const code = process.argv[2] ?? 'print(sum(n**2 for n in range(1, 6)))'

async function main() {
  const box = await Sandbox.create()
  try {
    const result = await box.runCode(code, 10)
    if (result.exitCode !== 0) {
      throw new Error(result.stderr || `Execution ${result.state}, exit code ${result.exitCode}`)
    }
    process.stdout.write(result.stdout)
  } finally {
    await box.close()
  }
}

main()
