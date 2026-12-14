import { Sandbox } from '@kitebox/sdk'

const orders = 'item,quantity,price\npen,2,5\nnotebook,3,4\n'

async function main() {
  const box = await Sandbox.create()
  try {
    await box.writeFile('orders.csv', new TextEncoder().encode(orders))
    const result = await box.runCode(`
import csv
import json
from pathlib import Path

with open("orders.csv") as f:
    total = sum(int(row["quantity"]) * int(row["price"]) for row in csv.DictReader(f))
Path("summary.json").write_text(json.dumps({"total": total}))
`)
    if (result.exitCode !== 0) throw new Error(result.stderr || result.state)
    console.log(new TextDecoder().decode(await box.readFile('summary.json')))
  } finally {
    await box.close()
  }
}

main()
