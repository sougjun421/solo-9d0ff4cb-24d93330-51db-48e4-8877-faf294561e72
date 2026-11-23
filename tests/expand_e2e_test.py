"""在线扩容演练端到端脚本：通过真实 HTTP 请求验证扩容规则与并发安全。

覆盖场景：
  A. 盘池登记
     - 登记量必须覆盖节点全部 PV 已划出容量，不足则拒绝并说明差额
     - 重复登记即更新；扩容/录入 PV 后余量实时变化
  B. 扩容单全流程
     - 未绑定 PV、未登记盘池、目标值不大于当前容量均被拒绝
     - 余量不足整笔拒绝：不划空间、不出单、余量不变
     - 余量足：划出差额、PV 容量抬升、文件系统容量暂不动
     - 模拟成功：文件系统容量抬到单据目标；模拟失败：空间与文件系统容量保留、可补做
     - 乱序上报：先大额后小额，文件系统容量只增不减
     - 等待文件系统扩容期间可继续加大 PV（多单 pending 叠加）
     - 成功单重复上报幂等
  C. 并发
     - 多笔扩容并发抢同一份余量：成功单划出总和不超过初始余量，其余整笔拒绝
     - 扩容与新 PV 录入并发：两类写入共用余量，总量绝不超额
用法：python tests/expand_e2e_test.py [base_url]
"""
import json
import sys
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlencode

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5000"
PASS, FAIL = 0, 0


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None  # 302 由 HTTPError 捕获


_OPENER = urllib.request.build_opener(_NoRedirect)


def post(path, data=None):
    body = urlencode(data or {}, doseq=True).encode()
    req = urllib.request.Request(BASE + path, data=body, method="POST")
    try:
        with _OPENER.open(req, timeout=30) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def get_state():
    with urllib.request.urlopen(BASE + "/state", timeout=10) as resp:
        return json.loads(resp.read().decode())


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name}  {detail}")


def section(title):
    print("\n=== " + title + " ===")


def wait_server():
    for _ in range(50):
        try:
            urllib.request.urlopen(BASE + "/", timeout=2)
            return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError("server not reachable: " + BASE)


def pool_map(st):
    return {x["node"]: x for x in st["pools"]}


def pv_map(st):
    return {x["name"]: x for x in st["pvs"]}


def order_by_id(st):
    return {x["id"]: x for x in st["orders"]}


def bind(pv, pvc, node="n1"):
    post("/pvs", {"name": pv, "node": node, "capacity_gib": 10})
    post("/pvcs", {"name": pvc, "request_gib": 5})
    post("/schedule", {"pod_name": f"pod-{pv}", "candidate_nodes": node,
                       "required_pvcs": [pvc]})


def expand(pv, target):
    return post("/expand", {"pv_name": pv, "target_gib": target})


def report(order_id, outcome, note=""):
    return post(f"/expand/{order_id}/report",
                {"outcome": outcome, "note": note})


# --------------------------------------------------------------------------- #
wait_server()
print("目标服务：", BASE)
post("/reset", {})

section("A1. 盘池登记必须覆盖已划出容量：先有 PV 后登记，总量不足被拒")
bind("pv1", "c1", "n1")  # pv1 = 10Gi
st = get_state()
check("未登记盘池时 PV 列表显示未登记",
      pv_map(st)["pv1"]["node"] == "n1" and len(st["pools"]) == 0)
code, _ = post("/pools", {"node": "n1", "total_gib": 9})
st = get_state()
check("9Gi 覆盖不了已划出的 10Gi → 拒绝，盘池未建立",
      len(st["pools"]) == 0, f"pools={st['pools']}")
code, _ = post("/pools", {"node": "n1", "total_gib": 30})
st = get_state()
p = pool_map(st)["n1"]
check("登记 30Gi 成功：已划出 10、余量 20",
      p["total_gib"] == 30 and p["used_gib"] == 10 and p["free_gib"] == 20,
      str(p))

section("A2. 盘池登记校验对录入 PV 同样生效：余量不够录不进")
code, _ = post("/pvs", {"name": "pv-too-big", "node": "n1", "capacity_gib": 25})
st = get_state()
check("余量 20 录 25 的 PV 被拒，PV 数不增加",
      "pv-too-big" not in pv_map(st), str([x["name"] for x in st["pvs"]]))
check("拒绝后余量仍是 20", pool_map(st)["n1"]["free_gib"] == 20)
code, _ = post("/pvs", {"name": "pv2", "node": "n1", "capacity_gib": 8})
st = get_state()
check("余量 20 录 8 的 PV 成功，余量降到 12",
      "pv2" in pv_map(st) and pool_map(st)["n1"]["free_gib"] == 12)

section("B1. 扩容前置校验：未绑定 / 目标值不大于当前容量 / 未登记盘池节点")
code, _ = expand("pv2", 20)
st = get_state()
check("未绑定 PV 扩容被拒、不出单",
      st["order_count"] == 0 and pv_map(st)["pv2"]["capacity_gib"] == 8)
bind("pv3", "c3", "n2")  # n2 未登记盘池
code, _ = expand("pv3", 12)
st = get_state()
check("节点未登记盘池 → 拒绝扩容、不出单",
      st["order_count"] == 0 and pv_map(st)["pv3"]["capacity_gib"] == 10)
code, _ = expand("pv1", 10)
st = get_state()
check("目标值等于当前容量 → 拒绝", st["order_count"] == 0)
code, _ = expand("pv1", 6)
st = get_state()
check("目标值小于当前容量 → 拒绝", st["order_count"] == 0)

section("B2. 余量不足整笔拒绝：不划空间、不出单、余量不变")
# n1 余量 12；pv1 当前 10，要扩到 30 需划 20
code, _ = expand("pv1", 30)
st = get_state()
check("需划 20 > 余量 12 → 整笔拒绝",
      st["order_count"] == 0
      and pv_map(st)["pv1"]["capacity_gib"] == 10
      and pool_map(st)["n1"]["free_gib"] == 12,
      str(pv_map(st)["pv1"]))

section("B3. 正常出单：划差额、卷容量抬升、文件系统容量先不动")
code, _ = expand("pv1", 16)  # 划 6，余量 12→6
st = get_state()
check("生成 1 张 pending 扩容单",
      st["order_count"] == 1 and st["orders"][0]["status"] == "pending")
o = st["orders"][0]
check("单据记录 from=10 target=16 delta=6",
      o["from_gib"] == 10 and o["target_gib"] == 16 and o["delta_gib"] == 6, str(o))
pv1 = pv_map(st)["pv1"]
check("PV 卷容量抬到 16、文件系统容量仍是首单前的 10",
      pv1["capacity_gib"] == 16 and pv1["fs_gib"] == 10, str(pv1))
check("盘池余量 12→6", pool_map(st)["n1"]["free_gib"] == 6)

section("B4. 等待文件系统扩容期间继续加大 PV：第二张单叠加，文件系统仍不动")
code, _ = expand("pv1", 20)  # 再划 4，余量 6→2
st = get_state()
check("第二张单 pending，共 2 单",
      st["order_count"] == 2 and st["orders"][0]["status"] == "pending")
pv1 = pv_map(st)["pv1"]
check("卷容量 20、文件系统仍 10", pv1["capacity_gib"] == 20 and pv1["fs_gib"] == 10)
check("盘池余量 6→2", pool_map(st)["n1"]["free_gib"] == 2)
# 余量 2：再划 3 被拒
code, _ = expand("pv1", 23)
st = get_state()
check("余量 2 划 3 → 拒绝，容量与单据数不变",
      st["order_count"] == 2 and pv_map(st)["pv1"]["capacity_gib"] == 20)

section("B5. 模拟失败：保留划出空间与文件系统容量，可按原单补做")
orders = order_by_id(st)
first_order = [o for o in orders.values() if o["target_gib"] == 16][0]["id"]
report(first_order, "failure", "模拟 resize2fs 失败")
st = get_state()
o = order_by_id(st)[first_order]
pv1 = pv_map(st)["pv1"]
check("单据置 failed", o["status"] == "failed" and "失败" in (o["result_message"] or ""))
check("卷容量保留 20、文件系统保留 10",
      pv1["capacity_gib"] == 20 and pv1["fs_gib"] == 10, str(pv1))
check("盘池余量不变（2）", pool_map(st)["n1"]["free_gib"] == 2)

section("B6. 乱序上报：先确认大额单（#2 目标20），再补做小额单（#1 目标16）")
second_order = [o for o in orders.values() if o["target_gib"] == 20][0]["id"]
report(second_order, "success")
st = get_state()
pv1 = pv_map(st)["pv1"]
check("大额单成功：文件系统 10→20",
      order_by_id(st)[second_order]["status"] == "succeeded"
      and pv1["fs_gib"] == 20, str(pv1))
report(first_order, "success")  # 失败单按原单补做成功
st = get_state()
pv1 = pv_map(st)["pv1"]
check("小额单补做成功，但乱序下文件系统只增不减：仍为 20（不是 16）",
      order_by_id(st)[first_order]["status"] == "succeeded"
      and pv1["fs_gib"] == 20, str(pv1))
check("两张单均 succeeded",
      all(o["status"] == "succeeded" for o in st["orders"]))

section("B7. 成功单重复上报幂等")
code, _ = report(second_order, "success")
st = get_state()
check("重复成功上报后文件系统容量仍 20、无新单",
      pv_map(st)["pv1"]["fs_gib"] == 20 and st["order_count"] == 2)

section("B8. 失败单也可重复上报失败，状态与容量保持")
# 构造一张新单再失败两次
post("/pools", {"node": "n1", "total_gib": 40})  # 余量抬到 20
expand("pv1", 24)  # 划 4
st = get_state()
new_id = st["orders"][0]["id"]
report(new_id, "failure")
report(new_id, "failure")
st = get_state()
o = order_by_id(st)[new_id]
check("两次失败上报：单据仍 failed、卷 24 / 文件系统 20",
      o["status"] == "failed"
      and pv_map(st)["pv1"]["capacity_gib"] == 24
      and pv_map(st)["pv1"]["fs_gib"] == 20, str(o))
# 补做成功
report(new_id, "success")
st = get_state()
check("补做成功：文件系统抬到 24",
      order_by_id(st)[new_id]["status"] == "succeeded"
      and pv_map(st)["pv1"]["fs_gib"] == 24)

# --------------------------------------------------------------------------- #
section("C1. 并发扩容抢同一份余量：10 单各划 5，初始余量恰 20 → 恰好 4 单成功")
post("/reset", {})
post("/pools", {"node": "n1", "total_gib": 100})
# 10 个已绑定 PV，各 10Gi，共划出 100... 调整：盘池 150，10 个 PV 各 10 → 余量 50
post("/pools", {"node": "n1", "total_gib": 150})
for i in range(10):
    bind(f"rv{i}", f"rc{i}", "n1")
st = get_state()
base_free = pool_map(st)["n1"]["free_gib"]
check("准备：10 个 10Gi PV，盘池余量 50", base_free == 50, str(base_free))
# 每单 10→15，划 5；并发 10 单，只有 10 单 * 5 = 50 中能成 10? 余量50/5=10 单全成
# 改为制造稀缺：再把盘池总量降到 120 → 余量 20，只够 4 单
post("/pools", {"node": "n1", "total_gib": 120})
st = get_state()
check("盘池收紧后余量 20", pool_map(st)["n1"]["free_gib"] == 20)
before_orders = st["order_count"]
with ThreadPoolExecutor(max_workers=10) as pool:
    outs = list(pool.map(
        lambda i: expand(f"rv{i}", 15), range(10)))
st = get_state()
new_orders = [o for o in st["orders"] if o["id"] > before_orders]
check("10 个并发请求均正常 302（无 500）", all(c == 302 for c, _ in outs))
check("恰好 4 单成交（20 / 5 = 4），其余整笔拒绝无单据",
      len(new_orders) == 4, f"got {len(new_orders)}")
check("成交单全部 pending 且各划 5Gi",
      all(o["status"] == "pending" and o["delta_gib"] == 5 for o in new_orders))
check("盘池余量精确归零，绝不超额（负值不可能出现）",
      pool_map(st)["n1"]["free_gib"] == 0, str(pool_map(st)["n1"]))
grown = [pv_map(st)[f"rv{i}"] for i in range(10) if pv_map(st)[f"rv{i}"]["capacity_gib"] == 15]
check("恰好 4 个 PV 容量抬到 15，其余仍是 10",
      len(grown) == 4
      and all(pv_map(st)[f"rv{i}"]["capacity_gib"] in (10, 15) for i in range(10)))
check("所有未扩容 PV 的文件系统容量保持 10（起算值不变）",
      all(pv_map(st)[f"rv{i}"]["fs_gib"] == 10 for i in range(10)))

section("C2. 并发扩容与新 PV 录入混用：两类写入共用余量，总划出不超额")
post("/reset", {})
post("/pools", {"node": "n1", "total_gib": 60})
bind("hv", "hc", "n1")  # 10Gi 已绑定，余量 50
st = get_state()
check("初始余量 50", pool_map(st)["n1"]["free_gib"] == 50)
# 8 笔扩容各划 8（10→18）+ 8 个新 PV 各 8Gi，共 16 笔抢 50 余量


def mixed_job(i):
    if i % 2 == 0:
        return ("expand",) + expand("hv", 10 + 8 * (i // 2 + 1))
    return ("pv",) + post("/pvs", {"name": f"np{i}", "node": "n1",
                                   "capacity_gib": 8})


with ThreadPoolExecutor(max_workers=16) as pool:
    outs = list(pool.map(mixed_job, range(16)))
st = get_state()
check("16 个并发请求无 500", all(code == 302 for _, code, _ in outs))
p = pool_map(st)["n1"]
check("盘池余量 ≥ 0 且 < 单笔额度 8（无一超额）",
      0 <= p["free_gib"] < 8, str(p))
# 余量守恒：登记总量 = 全部 PV 容量之和 + 余量
total_cap = sum(x["capacity_gib"] for x in st["pvs"] if x["node"] == "n1")
check("余量守恒：PV 容量总和 + 余量 = 登记总量 60",
      total_cap + p["free_gib"] == 60, f"{total_cap}+{p['free_gib']}")
# 同一 PV 的多笔扩容：并发下目标被后来者超过的单据会被整笔拒绝（不出单），
# 成交单按单号（提单顺序）必须目标严格递增，且每张单 from→target 与划出量自洽
hv_orders = sorted(
    (o for o in st["orders"] if o["pv_name"] == "hv"), key=lambda o: o["id"]
)
targets = [o["target_gib"] for o in hv_orders]
froms = [o["from_gib"] for o in hv_orders]
check("hv 成交扩容单按单号目标严格递增、首尾相接且 from+delta=target",
      targets == sorted(set(targets))
      and froms[1:] == targets[:-1]
      and all(o["delta_gib"] > 0 and o["from_gib"] + o["delta_gib"] == o["target_gib"]
              for o in hv_orders),
      str([(o["id"], o["from_gib"], o["target_gib"], o["delta_gib"]) for o in hv_orders]))
hv = pv_map(st)["hv"]
check("hv 文件系统容量仍为起算值 10（未上报成功前不动）",
      hv["fs_gib"] == 10 and hv["capacity_gib"] >= 10, str(hv))

section("C3. 并发上报同一扩容单：只成功一次，文件系统容量与单据状态一致")
post("/reset", {})
post("/pools", {"node": "n1", "total_gib": 30})
bind("sv", "sc", "n1")
expand("sv", 20)  # 划 10
st = get_state()
oid = st["orders"][0]["id"]
with ThreadPoolExecutor(max_workers=8) as pool:
    rep_outs = list(pool.map(lambda _: report(oid, "success"), range(8)))
st = get_state()
check("8 个并发上报无 500", all(c == 302 for c, _ in rep_outs))
check("单据唯一且 succeeded，文件系统容量 = 目标 20",
      st["order_count"] == 1
      and order_by_id(st)[oid]["status"] == "succeeded"
      and pv_map(st)["sv"]["fs_gib"] == 20, str(pv_map(st)["sv"]))

print("\n========================================")
print(f"断言通过 {PASS} / 失败 {FAIL}")
print("========================================")
sys.exit(1 if FAIL else 0)
