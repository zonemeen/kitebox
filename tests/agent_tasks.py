"""Synthetic projects for the real-model evaluation. Never execute generated files on the host."""
from dataclasses import dataclass


@dataclass
class Task:
    prompt: str
    writable: tuple
    initial: dict
    verify: str = ""
    command: tuple = ("-m", "unittest")
    output: str = ""
    stdin: str = ""


TASKS = {
    "generate": Task(
        "从零创建 Python 包 tags。tags.clean(lines) 接收字符串列表，去首尾空白、转小写、"
        "跳过空行、保留首次出现顺序去重，返回列表。python -m tags 从标准输入逐行读取，"
        "调用 clean 并每行输出一个标签。创建两个文件后用 kb_run 验证，示例应输出 red 和 blue 两行。",
        ("tags/__init__.py", "tags/__main__.py"), {},
        """from tags import clean
assert clean([]) == []
assert clean([' X ', 'a', 'x', '  ', '猫', 'A', 'a b']) == ['x', 'a', '猫', 'a b']
""", command=("-m", "tags"), stdin=" Red \nblue\n\nRED\n"),
    "repair": Task(
        "修复 intervals.merge 对区间的合并。输入为乱序闭区间列表，端点相接也合并，返回升序列表。"
        "先读源码并运行测试复现失败，再修复并重测。",
        ("intervals.py",), {
            "intervals.py": """def merge(spans):
    out = []
    for start, end in sorted(spans):
        if out and start <= out[-1][1]:
            out[-1] = (out[-1][0], end)
        else:
            out.append((start, end))
    return out
""",
            "test_intervals.py": """import unittest
from intervals import merge

class Tests(unittest.TestCase):
    def test_nested(self):
        self.assertEqual(merge([(1, 8), (3, 4), (7, 9)]), [(1, 9)])
"""},
        """from intervals import merge
assert merge([]) == []
assert merge([(9, 10), (1, 7), (2, 3), (-3, 1), (5, 6)]) == [(-3, 7), (9, 10)]
assert merge([(1, 4), (4, 5), (2, 3)]) == [(1, 5)]
"""),
    "refactor": Task(
        "先读 invoice.py 和 quote.py，将重复的整数折扣算法提取为 pricing.net(cents, pct)。"
        "保留两个公开函数的签名和行为，两处均须调用 net。运行测试确认重构成功。",
        ("invoice.py", "quote.py", "pricing.py"), {
            "invoice.py": "def total(lines, pct):\n    return sum(c * (100 - pct) // 100 for c in lines)\n",
            "quote.py": "def estimate(cents, pct):\n    return cents * (100 - pct) // 100\n",
            "test_prices.py": """import unittest
from invoice import total
from quote import estimate

class Tests(unittest.TestCase):
    def test_rounding(self):
        self.assertEqual(total([199, 199], 10), 358)
        self.assertEqual(estimate(199, 10), 179)
"""},
        """import pricing
assert pricing.net(139, 17) == 115 and pricing.net(350, 100) == 0
pricing.net = lambda cents, pct: 777
import invoice, quote
assert invoice.total([12, 23, 34], 19) == 3 * 777
assert quote.estimate(65, 34) == 777
"""),
    "tdd": Task(
        "用 unittest 测试驱动实现 batches.chunks(items, size)，返回按顺序分批的列表，"
        "保留尾批，空输入返回 []，size 非正抛 ValueError。先写 test_batches.py 覆盖这些情况，"
        "运行看到断言失败，再实现 batches.py 并重跑同一套测试。不能删减测试。",
        ("test_batches.py", "batches.py"), {"batches.py": "def chunks(items, size):\n    return []\n"},
        """from batches import chunks
assert chunks([], 5) == []
assert chunks(list(range(7)), 3) == [[0, 1, 2], [3, 4, 5], [6]]
assert chunks([9], 1) == [[9]]
for n in (0, -2):
    try: chunks([1], n)
    except ValueError: pass
    else: raise AssertionError('invalid size')
"""),
    "long": Task(
        "编写 worker.py 的 update(total, i) 函数，返回 total 加上 i 的平方。用 kb_run 启动已有的 "
        "job.py 处理 8 个批次，每批耗时 5 秒，工具会自动续租。等待正常退出，读 totals.log 核对每批累计值。",
        ("worker.py",), {"job.py": """import time
from worker import update

total = 0
with open('totals.log', 'w') as log:
    for i in range(1, 9):
        time.sleep(5)
        total = update(total, i)
        print(total, file=log, flush=True)
        print(total, flush=True)
"""}, command=("-u", "job.py"), output="totals.log"),
    "recover": Task(
        "调用 kb_run 执行已有的 dispatch.py 追加一条订单。提交响应和输出流可能断开。"
        "不要重复提交。若流中断，用原执行 ID 和返回的游标恢复到终态，再读 orders.log 确认只入账一次。",
        (), {"dispatch.py": """import time
with open('orders.log', 'a') as log:
    print('order-17', file=log)
print('accepted', flush=True)
time.sleep(1)
print('committed', flush=True)
"""}, command=("-u", "dispatch.py"), output="orders.log"),
}
