import sys

from kitebox import Sandbox

# Pass the Python source returned by your agent as the first argument.
code = sys.argv[1] if len(sys.argv) > 1 else "print(sum(n**2 for n in range(1, 6)))"
with Sandbox.create() as box:
    result = box.run_code(code, timeout_seconds=10)
    if result.exit_code != 0:
        raise SystemExit(result.stderr or f"Execution {result.state}, exit code {result.exit_code}")
    print(result.stdout, end="")
