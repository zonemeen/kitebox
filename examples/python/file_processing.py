from kitebox import Sandbox

orders = b"item,quantity,price\npen,2,5\nnotebook,3,4\n"
with Sandbox.create() as box:
    box.write_file("orders.csv", orders)
    result = box.run_code("""
import csv
import json
from pathlib import Path

with open("orders.csv") as f:
    total = sum(int(row["quantity"]) * int(row["price"]) for row in csv.DictReader(f))
Path("summary.json").write_text(json.dumps({"total": total}))
""")
    if result.exit_code != 0:
        raise SystemExit(result.stderr or result.state)
    print(box.read_file("summary.json").decode())
