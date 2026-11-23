"""Kubernetes 本地卷调度 + 在线扩容演练页（Flask + SQLite）。

业务规则
--------
1. 页面录入带节点的本地 PV（含容量）和待用 PVC（含容量）。
2. 为 Pod 选择候选节点和所需 PVC 后提交一次调度：
   - 已绑定的 PVC 沿用原卷，使用它的 Pod 只能调度到该卷所在节点。
   - 对每个候选节点，尝试用该节点上仍空闲、且容量足够的 PV 满足全部未绑定 PVC
     （降序贪心 + 最小适配），只要有一个候选节点可行即选定该节点并落库新绑定。
   - 所有候选节点都凑不齐 → 说明卡点，保留原有绑定，本次不新增任何绑定。
3. 并发安全：
   - SQLite 写事务以 BEGIN IMMEDIATE 开启，提交串行化；
   - binding 表 pv_id / pvc_id 均为 UNIQUE，数据库层面兜底，
     同一 PVC 只绑定一次、同一 PV 只分给一个 PVC。

在线扩容演练
------------
1. 值班员按节点登记共享盘池总量；登记量必须覆盖该节点全部 PV 已划出容量，
   否则拒绝登记并说明差额。
2. 盘池余量 = 登记总量 - 该节点全部 PV 当前容量之和。录入新 PV 与 PV 扩容
   共用同一份余量；任一写入在 IMMEDIATE 事务内复核余量，并发提交也不会超额。
3. 对已绑定 PVC 的 PV 提交扩容单：目标容量必须大于当前 PV 容量；
   余量足 → 划出差额（PV 容量立即抬升）并生成 pending 扩容单；
   余量不足 → 整笔拒绝、不划空间、不出单。
4. 文件系统容量从首次扩容前的 PV 容量起算（即首单提单时的卷容量快照），
   等待文件系统扩容期间可以继续加大 PV（再出新单）。
5. 值班员按单号模拟文件系统扩容结果：
   - 成功：fs_gib = max(fs_gib, 单据目标)，单据置 succeeded；乱序上报也只增不减。
   - 失败：保留已划出空间与当前文件系统容量，单据置 failed，可按原单补做。
6. 全部数据落 SQLite 命名卷，重启后扩容单仍可查看并续办。
"""

import os
import sqlite3

from flask import (
    Flask,
    flash,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("SCHED_DB_PATH", os.path.join(BASE_DIR, "data", "sched.db"))
SCHEMA_PATH = os.path.join(BASE_DIR, "schema.sql")

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "local-drill-secret-key")


# --------------------------------------------------------------------------- #
# 数据库连接
# --------------------------------------------------------------------------- #
def get_db():
    """每请求一条连接（g 按应用上下文隔离，teardown 时关闭）。

    关键：统一 isolation_level=None（autocommit 模式），所有写操作都用
    显式 BEGIN IMMEDIATE / COMMIT 管理事务。否则 sqlite3 默认的隐式事务会
    在 INSERT 后悄悄开启事务，与显式 BEGIN 混用并在连接跨请求复用时丢写入。
    """
    if "db" not in g:
        os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
        conn = sqlite3.connect(DB_PATH, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.isolation_level = None  # autocommit：事务边界完全由代码控制
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 30000")
        g.db = conn
    return g.db


class ImmediateTx:
    """显式写事务上下文：BEGIN IMMEDIATE 拿写锁，异常自动回滚。

    用法：
        with ImmediateTx(db) as tx:
            ...  # 多条写语句
        # 离开 with 块且无异常 → COMMIT；抛异常 → ROLLBACK 后继续抛
    早退（如校验失败）用 tx.rollback() 显式回滚。
    """

    def __init__(self, db):
        self.db = db
        self._closed = False

    def __enter__(self):
        self.db.execute("BEGIN IMMEDIATE")
        return self

    def rollback(self):
        if not self._closed:
            _rollback_quietly(self.db)
            self._closed = True

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None and not self._closed:
            self.db.execute("COMMIT")
            self._closed = True
        elif exc_type is not None and not self._closed:
            _rollback_quietly(self.db)
            self._closed = True
        return False  # 不吞异常


@app.teardown_appcontext
def close_db(exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def init_db():
    """建表（幂等，容器启动时执行），并完成旧库到扩容模型的列迁移。"""
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        with open(SCHEMA_PATH, "r", encoding="utf-8") as f:
            conn.executescript(f.read())
        # 旧库迁移：pv 表可能没有 fs_gib 列（CREATE TABLE IF NOT EXISTS 不会补列）
        cols = {row[1] for row in conn.execute("PRAGMA table_info(pv)").fetchall()}
        if "fs_gib" not in cols:
            # 旧 PV 没有文件系统容量概念，以当前卷容量作为起算值
            conn.execute(
                "ALTER TABLE pv ADD COLUMN fs_gib INTEGER NOT NULL DEFAULT 0"
            )
            conn.execute("UPDATE pv SET fs_gib = capacity_gib WHERE fs_gib = 0")
        conn.commit()
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
def _parse_csv(raw):
    """把表单里的逗号/空白分隔文本解析成去重、去空、保序的列表。"""
    seen = set()
    items = []
    for part in raw.replace("，", ",").split(","):
        name = part.strip()
        if name and name not in seen:
            seen.add(name)
            items.append(name)
    return items


def _parse_int(raw, field):
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        raise ValueError(f"{field}必须是正整数（GiB）")
    if value <= 0:
        raise ValueError(f"{field}必须大于 0")
    return value


def _rollback_quietly(db):
    """回滚事务；连接已不在事务态时忽略错误，保证异常路径不二次抛错。"""
    try:
        db.execute("ROLLBACK")
    except sqlite3.Error:
        pass


def _load_snapshot(db):
    """读取当前盘池 / PV / PVC / 绑定 / 扩容单 / 最近调度记录，供页面渲染。"""
    pvs = db.execute(
        "SELECT * FROM pv ORDER BY node, name"
    ).fetchall()
    pvcs = db.execute(
        "SELECT * FROM pvc ORDER BY name"
    ).fetchall()
    bindings = db.execute(
        """
        SELECT b.id, b.pv_id, b.pvc_id, b.run_id, b.created_at,
               p.name AS pv_name, p.node AS pv_node, p.capacity_gib, p.fs_gib,
               c.name AS pvc_name, c.request_gib
          FROM binding b
          JOIN pv p  ON p.id = b.pv_id
          JOIN pvc c ON c.id = b.pvc_id
         ORDER BY b.id
        """
    ).fetchall()
    pools = _load_pools(db)
    orders = db.execute(
        """
        SELECT o.id, o.pv_id, o.pvc_id, o.from_gib, o.target_gib, o.delta_gib,
               o.status, o.result_message, o.created_at, o.reported_at,
               p.name AS pv_name, p.node AS pv_node, p.capacity_gib, p.fs_gib,
               c.name AS pvc_name
          FROM expand_order o
          JOIN pv p  ON p.id = o.pv_id
          JOIN pvc c ON c.id = o.pvc_id
         ORDER BY o.id DESC
         LIMIT 50
        """
    ).fetchall()
    runs = db.execute(
        "SELECT * FROM pod_run ORDER BY id DESC LIMIT 20"
    ).fetchall()
    return pvs, pvcs, bindings, pools, orders, runs


def _load_pools(db):
    """盘池清单，并实时算出每个节点已划出容量与余量。"""
    rows = db.execute(
        """
        SELECT pp.id, pp.node, pp.total_gib, pp.updated_at,
               COALESCE(ps.used_gib, 0) AS used_gib,
               pp.total_gib - COALESCE(ps.used_gib, 0) AS free_gib,
               COALESCE(ps.pv_count, 0) AS pv_count
          FROM pool pp
          LEFT JOIN (
              SELECT node, SUM(capacity_gib) AS used_gib, COUNT(*) AS pv_count
                FROM pv GROUP BY node
          ) ps ON ps.node = pp.node
         ORDER BY pp.node
        """
    ).fetchall()
    return rows


def _pool_free(db, node):
    """返回某节点盘池 (登记总量, 已划出, 余量)；未登记返回 None。"""
    row = db.execute(
        """
        SELECT pp.total_gib,
               COALESCE(ps.used_gib, 0) AS used_gib,
               pp.total_gib - COALESCE(ps.used_gib, 0) AS free_gib
          FROM pool pp
          LEFT JOIN (
              SELECT node, SUM(capacity_gib) AS used_gib
                FROM pv GROUP BY node
          ) ps ON ps.node = pp.node
         WHERE pp.node = ?
        """,
        (node,),
    ).fetchone()
    return None if row is None else (row["total_gib"], row["used_gib"], row["free_gib"])


def _try_node(node, pvc_rows, pv_by_id, bound_by_pvc, bound_pv_ids):
    """判断某节点能否满足本次全部 PVC。

    返回 (plan, reason)：
      plan   —— 可行时为 {pvc_id: pv_id} 的新绑定方案（只含未绑定 PVC）
      reason —— 不可行时的人类可读卡点说明
    纯读操作，不写库；调用方在 IMMEDIATE 事务里串行调用。
    """
    plan = {}

    # 1) 已绑定 PVC：沿用原卷，原卷不在本节点即否决
    for pvc in pvc_rows:
        existing = bound_by_pvc.get(pvc["id"])
        if existing is None:
            continue
        pv = pv_by_id[existing["pv_id"]]
        if pv["node"] != node:
            return None, (
                f"PVC {pvc['name']} 已绑定卷 {pv['name']}（节点 {pv['node']}），"
                f"Pod 只能去 {pv['node']}，候选节点 {node} 不满足"
            )

    # 2) 未绑定 PVC：申请量大的先挑，同容量按名字稳定排序
    unbound = [p for p in pvc_rows if p["id"] not in bound_by_pvc]
    unbound.sort(key=lambda p: (-p["request_gib"], p["name"]))

    # 3) 该节点上仍空闲的本地卷：排除全局已绑定的卷；
    #    plan.values() 再排除本次方案内已占用的卷
    free_pvs = [
        pv for pv in pv_by_id.values()
        if pv["node"] == node and pv["id"] not in bound_pv_ids
    ]

    for pvc in unbound:
        candidates = [
            pv for pv in free_pvs
            if pv["id"] not in plan.values()
            and pv["capacity_gib"] >= pvc["request_gib"]
        ]
        if not candidates:
            free_on_node = [
                pv for pv in free_pvs if pv["id"] not in plan.values()
            ]
            if not free_on_node:
                reason = (
                    f"节点 {node} 上已无空闲本地卷可分配给 "
                    f"PVC {pvc['name']}（申请 {pvc['request_gib']} GiB）"
                )
            else:
                detail = "、".join(
                    f"{pv['name']} {pv['capacity_gib']}GiB" for pv in free_on_node
                )
                reason = (
                    f"节点 {node} 上没有容量 ≥ {pvc['request_gib']} GiB 的空闲卷"
                    f"可分配给 PVC {pvc['name']}（剩余空闲卷：{detail}）"
                )
            return None, reason
        # 最小适配：能装下的卷里选容量最小的，给大 PVC 留大卷
        chosen = min(candidates, key=lambda pv: (pv["capacity_gib"], pv["name"]))
        plan[pvc["id"]] = chosen["id"]

    return plan, None


def _do_schedule(db, pod_name, candidate_nodes, pvc_rows, pv_by_id,
                 bound_by_pvc, bound_pv_ids):
    """在已开启的 IMMEDIATE 事务内执行调度，返回 (status, node, message, run_id)。"""
    # 已绑定 PVC 会把候选节点收敛到原卷所在节点
    forced_nodes = {
        pv_by_id[bound_by_pvc[pvc["id"]]["pv_id"]]["node"]
        for pvc in pvc_rows
        if pvc["id"] in bound_by_pvc
    }
    effective_nodes = [
        n for n in candidate_nodes
        if not forced_nodes or n in forced_nodes
    ]

    failure_reasons = []
    for node in effective_nodes:
        plan, reason = _try_node(
            node, pvc_rows, pv_by_id, bound_by_pvc, bound_pv_ids
        )
        if plan is not None:
            cur = db.execute(
                "INSERT INTO pod_run (pod_name, candidate_nodes, required_pvcs,"
                " status, selected_node, message) VALUES (?, ?, ?, 'success', ?, ?)",
                (
                    pod_name,
                    ",".join(candidate_nodes),
                    ",".join(p["name"] for p in pvc_rows),
                    node,
                    f"已选定节点 {node}，新增 {len(plan)} 条绑定"
                    + ("，其余 PVC 沿用原卷" if len(plan) < len(pvc_rows) else ""),
                ),
            )
            run_id = cur.lastrowid
            for pvc_id, pv_id in plan.items():
                # UNIQUE(pv_id)/UNIQUE(pvc_id) 兜底：并发下撞车即 IntegrityError，
                # 由上层回滚整笔事务，原有绑定不受影响
                db.execute(
                    "INSERT INTO binding (pv_id, pvc_id, run_id) VALUES (?, ?, ?)",
                    (pv_id, pvc_id, run_id),
                )
            return "success", node, "调度成功", run_id
        failure_reasons.append(f"[{node}] {reason}")

    reason_text = "；".join(failure_reasons)
    if forced_nodes and not effective_nodes:
        reason_text = (
            f"候选节点 {candidate_nodes} 与已绑定 PVC 强制要求的节点 "
            f"{sorted(forced_nodes)} 无交集"
        )
    db.execute(
        "INSERT INTO pod_run (pod_name, candidate_nodes, required_pvcs,"
        " status, selected_node, message) VALUES (?, ?, ?, 'failed', NULL, ?)",
        (
            pod_name,
            ",".join(candidate_nodes),
            ",".join(p["name"] for p in pvc_rows),
            f"所有候选节点都凑不齐，未新增任何绑定。{reason_text}",
        ),
    )
    return "failed", None, reason_text, None


# --------------------------------------------------------------------------- #
# 路由
# --------------------------------------------------------------------------- #
@app.route("/")
def index():
    db = get_db()
    pvs, pvcs, bindings, pools, orders, runs = _load_snapshot(db)
    pool_by_node = {row["node"]: row for row in pools}
    return render_template(
        "index.html",
        pvs=pvs,
        pvcs=pvcs,
        bindings=bindings,
        pools=pools,
        pool_by_node=pool_by_node,
        orders=orders,
        runs=runs,
    )


@app.route("/state")
def state():
    """JSON 快照，供自动化试跑脚本核对库内状态。"""
    db = get_db()
    pvs, pvcs, bindings, pools, orders, runs = _load_snapshot(db)
    return jsonify(
        {
            "pools": [dict(row) for row in pools],
            "pvs": [dict(row) for row in pvs],
            "pvcs": [dict(row) for row in pvcs],
            "bindings": [dict(row) for row in bindings],
            "orders": [dict(row) for row in orders],
            "runs": [dict(row) for row in runs],
            "order_count": db.execute(
                "SELECT COUNT(*) FROM expand_order"
            ).fetchone()[0],
            "run_count": db.execute(
                "SELECT COUNT(*) FROM pod_run"
            ).fetchone()[0],
            "run_success": db.execute(
                "SELECT COUNT(*) FROM pod_run WHERE status='success'"
            ).fetchone()[0],
            "run_failed": db.execute(
                "SELECT COUNT(*) FROM pod_run WHERE status='failed'"
            ).fetchone()[0],
        }
    )


@app.route("/pvs", methods=["POST"])
def create_pv():
    name = request.form.get("name", "").strip()
    node = request.form.get("node", "").strip()
    try:
        capacity = _parse_int(request.form.get("capacity_gib"), "容量")
        if not name:
            raise ValueError("PV 名称不能为空")
        if not node:
            raise ValueError("节点不能为空")
        db = get_db()
        # 与扩容共用盘池余量：在 IMMEDIATE 事务内复核，并发提交不会超额
        with ImmediateTx(db) as tx:
            pool = _pool_free(db, node)
            if pool is not None:
                total_gib, used_gib, free_gib = pool
                if free_gib < capacity:
                    tx.rollback()
                    flash(
                        f"节点 {node} 盘池余量不足：登记总量 {total_gib} GiB，"
                        f"已划出 {used_gib} GiB，余量仅 {free_gib} GiB，"
                        f"无法再录入 {capacity} GiB 的 PV {name}",
                        "error",
                    )
                    return redirect(url_for("index"))
            db.execute(
                "INSERT INTO pv (name, node, capacity_gib, fs_gib)"
                " VALUES (?, ?, ?, ?)",
                (name, node, capacity, capacity),
            )
        if pool is None:
            flash(
                f"已录入本地 PV {name}（节点 {node}，{capacity} GiB）。"
                f"注意：节点 {node} 尚未登记盘池，该容量暂未纳入盘池余量核算",
                "success",
            )
        else:
            flash(
                f"已录入本地 PV {name}（节点 {node}，{capacity} GiB），"
                f"盘池余量剩余 {free_gib - capacity} GiB",
                "success",
            )
    except sqlite3.IntegrityError:
        flash(f"PV 名称 {name} 已存在，未重复录入", "error")
    except ValueError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index"))


@app.route("/pvcs", methods=["POST"])
def create_pvc():
    name = request.form.get("name", "").strip()
    try:
        request_gib = _parse_int(request.form.get("request_gib"), "申请容量")
        if not name:
            raise ValueError("PVC 名称不能为空")
        db = get_db()
        with ImmediateTx(db):
            db.execute(
                "INSERT INTO pvc (name, request_gib) VALUES (?, ?)",
                (name, request_gib),
            )
        flash(f"已录入 PVC {name}（申请 {request_gib} GiB）", "success")
    except sqlite3.IntegrityError:
        flash(f"PVC 名称 {name} 已存在，未重复录入", "error")
    except ValueError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index"))


@app.route("/schedule", methods=["POST"])
def schedule():
    pod_name = request.form.get("pod_name", "").strip() or "未命名Pod"
    candidate_nodes = _parse_csv(request.form.get("candidate_nodes", ""))
    # 复选框同名多值，必须用 getlist
    pvc_names = _parse_csv(",".join(request.form.getlist("required_pvcs")))

    if not candidate_nodes:
        flash("至少填写一个候选节点", "error")
        return redirect(url_for("index"))
    if not pvc_names:
        flash("至少选择一个所需 PVC", "error")
        return redirect(url_for("index"))

    db = get_db()
    # BEGIN IMMEDIATE：立刻获取写锁，并发调度在这里排队，避免死锁与读后写竞争
    try:
        with ImmediateTx(db) as tx:
            placeholders = ",".join("?" for _ in pvc_names)
            pvc_rows = db.execute(
                f"SELECT * FROM pvc WHERE name IN ({placeholders})", pvc_names
            ).fetchall()
            found_names = {row["name"] for row in pvc_rows}
            missing = [n for n in pvc_names if n not in found_names]
            if missing:
                tx.rollback()
                flash(f"PVC 不存在：{', '.join(missing)}，本次未调度", "error")
                return redirect(url_for("index"))

            # 按表单顺序还原 PVC 列表（IN 查询不保证顺序）
            pvc_by_name = {row["name"]: row for row in pvc_rows}
            pvc_rows = [pvc_by_name[n] for n in pvc_names]

            pv_rows = db.execute("SELECT * FROM pv").fetchall()
            pv_by_id = {row["id"]: row for row in pv_rows}
            bound_rows = db.execute("SELECT * FROM binding").fetchall()
            bound_by_pvc = {row["pvc_id"]: row for row in bound_rows}
            bound_pv_ids = {row["pv_id"] for row in bound_rows}

            # 兜底一致性检查：已绑定卷必须还在
            for row in bound_rows:
                if row["pv_id"] not in pv_by_id:
                    tx.rollback()
                    flash("数据异常：绑定引用的 PV 不存在，已中止", "error")
                    return redirect(url_for("index"))

            status, node, reason, _ = _do_schedule(
                db, pod_name, candidate_nodes, pvc_rows, pv_by_id,
                bound_by_pvc, bound_pv_ids,
            )
            # 失败也提交 pod_run 审计记录；INSERT binding 一条都没执行，
            # 原有绑定原样保留
        if status == "success":
            # 提交后再查一次，展示本次实际落库的绑定
            fresh = db.execute(
                """
                SELECT p.name AS pv_name, p.node, c.name AS pvc_name
                  FROM binding b
                  JOIN pv p ON p.id = b.pv_id
                  JOIN pvc c ON c.id = b.pvc_id
                 WHERE c.name IN ({})
                 ORDER BY c.name
                """.format(",".join("?" for _ in pvc_names)),
                pvc_names,
            ).fetchall()
            detail = "；".join(
                f"PVC {r['pvc_name']} → 卷 {r['pv_name']}（节点 {r['node']}）"
                for r in fresh
            )
            flash(
                f"Pod {pod_name} 调度成功：选定节点 {node}。绑定：{detail}",
                "success",
            )
        else:
            flash(
                f"Pod {pod_name} 调度失败，保留原有绑定、本次不新增。卡点：{reason}",
                "error",
            )
    except sqlite3.IntegrityError as exc:
        # 并发下 UNIQUE(pv_id)/UNIQUE(pvc_id) 撞车：整笔回滚
        flash(
            f"并发冲突：所需卷或 PVC 刚被其他请求占用（{exc}），本次提交已回滚，"
            "原有绑定不受影响，请重试",
            "error",
        )
    return redirect(url_for("index"))


@app.route("/pools", methods=["POST"])
def register_pool():
    """值班员登记/更新节点共享盘池总量，须覆盖该节点全部 PV 已划出容量。"""
    node = request.form.get("node", "").strip()
    try:
        total_gib = _parse_int(request.form.get("total_gib"), "盘池总量")
        if not node:
            raise ValueError("节点不能为空")
        db = get_db()
        with ImmediateTx(db) as tx:
            used = db.execute(
                "SELECT COALESCE(SUM(capacity_gib), 0) AS used_gib,"
                " COUNT(*) AS pv_count FROM pv WHERE node = ?",
                (node,),
            ).fetchone()
            used_gib, pv_count = used["used_gib"], used["pv_count"]
            if total_gib < used_gib:
                tx.rollback()
                flash(
                    f"盘池登记被拒绝：节点 {node} 上 {pv_count} 个 PV 已划出 "
                    f"{used_gib} GiB，登记总量 {total_gib} GiB 无法覆盖，"
                    f"至少需要 {used_gib} GiB（差额 {used_gib - total_gib} GiB）",
                    "error",
                )
                return redirect(url_for("index"))
            db.execute(
                """
                INSERT INTO pool (node, total_gib) VALUES (?, ?)
                ON CONFLICT(node) DO UPDATE SET
                    total_gib = excluded.total_gib,
                    updated_at = datetime('now', 'localtime')
                """,
                (node, total_gib),
            )
        flash(
            f"已登记节点 {node} 盘池总量 {total_gib} GiB：已划出 {used_gib} GiB，"
            f"当前余量 {total_gib - used_gib} GiB",
            "success",
        )
    except ValueError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index"))


@app.route("/expand", methods=["POST"])
def create_expand_order():
    """对已绑定 PVC 的 PV 申请在线扩容：余量足则划差额出单，不足整笔拒绝。"""
    pv_name = request.form.get("pv_name", "").strip()
    try:
        target_gib = _parse_int(request.form.get("target_gib"), "目标容量")
        db = get_db()
        with ImmediateTx(db) as tx:
            pv = db.execute(
                "SELECT * FROM pv WHERE name = ?", (pv_name,)
            ).fetchone()
            if pv is None:
                tx.rollback()
                flash(f"扩容被拒绝：PV {pv_name or '(空)'} 不存在", "error")
                return redirect(url_for("index"))
            binding = db.execute(
                "SELECT * FROM binding WHERE pv_id = ?", (pv["id"],)
            ).fetchone()
            if binding is None:
                tx.rollback()
                flash(
                    f"扩容被拒绝：PV {pv['name']} 尚未绑定 PVC，"
                    "只允许对已绑定的卷做在线扩容",
                    "error",
                )
                return redirect(url_for("index"))
            current = pv["capacity_gib"]
            if target_gib <= current:
                tx.rollback()
                flash(
                    f"扩容被拒绝：PV {pv['name']} 当前容量 {current} GiB，"
                    f"目标值 {target_gib} GiB 必须严格大于当前容量",
                    "error",
                )
                return redirect(url_for("index"))
            delta = target_gib - current
            pool = _pool_free(db, pv["node"])
            if pool is None:
                tx.rollback()
                flash(
                    f"扩容被拒绝：节点 {pv['node']} 尚未登记共享盘池，"
                    "请先登记盘池总量再申请扩容",
                    "error",
                )
                return redirect(url_for("index"))
            total_gib, used_gib, free_gib = pool
            if free_gib < delta:
                tx.rollback()
                flash(
                    f"扩容被拒绝：节点 {pv['node']} 盘池余量不足——"
                    f"登记总量 {total_gib} GiB、已划出 {used_gib} GiB、"
                    f"余量仅 {free_gib} GiB，本单需划出 {delta} GiB"
                    f"（{current}→{target_gib} GiB），整笔申请未生效",
                    "error",
                )
                return redirect(url_for("index"))
            # 余量充足：划出差额，PV 容量立即抬升；fs_gib 保持不变，
            # 等扩容单确认成功后再按目标抬升
            cur = db.execute(
                "INSERT INTO expand_order"
                " (pv_id, pvc_id, from_gib, target_gib, delta_gib, status)"
                " VALUES (?, ?, ?, ?, ?, 'pending')",
                (pv["id"], binding["pvc_id"], current, target_gib, delta),
            )
            order_id = cur.lastrowid
            db.execute(
                "UPDATE pv SET capacity_gib = ? WHERE id = ?",
                (target_gib, pv["id"]),
            )
        flash(
            f"扩容单 #{order_id} 已生成：PV {pv['name']} 划出 {delta} GiB，"
            f"卷容量 {current}→{target_gib} GiB；文件系统容量暂保持 "
            f"{pv['fs_gib']} GiB，等待按单号上报扩容结果。"
            f"盘池余量 {free_gib}→{free_gib - delta} GiB",
            "success",
        )
    except ValueError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index"))


def _finish_expand_order(db, order_id, success, note):
    """在已开启的 IMMEDIATE 事务内上报扩容单结果，返回 (ok, message)。"""
    order = db.execute(
        "SELECT * FROM expand_order WHERE id = ?", (order_id,)
    ).fetchone()
    if order is None:
        return False, f"扩容单 #{order_id} 不存在"
    if order["status"] == "succeeded":
        # 重复成功上报：幂等，无任何变化
        return True, (
            f"扩容单 #{order_id} 已确认成功，重复上报忽略（幂等），"
            f"文件系统容量保持 {order['target_gib']} GiB 口径不变"
        )
    if success:
        pv = db.execute(
            "SELECT * FROM pv WHERE id = ?", (order["pv_id"],)
        ).fetchone()
        if pv is None:
            return False, f"扩容单 #{order_id} 关联的 PV 已不存在"
        # 乱序上报也只增不减：取当前文件系统容量与单据目标的最大值
        new_fs = max(pv["fs_gib"], order["target_gib"])
        db.execute(
            "UPDATE pv SET fs_gib = ? WHERE id = ?", (new_fs, pv["id"])
        )
        db.execute(
            "UPDATE expand_order SET status = 'succeeded',"
            " result_message = ?, reported_at = datetime('now', 'localtime')"
            " WHERE id = ?",
            (note or "值班员模拟文件系统扩容成功", order_id),
        )
        return True, (
            f"扩容单 #{order_id} 确认成功：PV {pv['name']} 文件系统容量 "
            f"{pv['fs_gib']}→{new_fs} GiB（卷容量 {pv['capacity_gib']} GiB）"
        )
    # 失败：保留已划出空间与当前文件系统容量，单据置 failed，可按原单补做
    db.execute(
        "UPDATE expand_order SET status = 'failed',"
        " result_message = ?, reported_at = datetime('now', 'localtime')"
        " WHERE id = ?",
        (note or "值班员模拟文件系统扩容失败", order_id),
    )
    pv = db.execute(
        "SELECT name, capacity_gib, fs_gib FROM pv WHERE id = ?",
        (order["pv_id"],),
    ).fetchone()
    return True, (
        f"扩容单 #{order_id} 上报失败：已划出空间保留"
        f"（PV {pv['name']} 卷容量仍为 {pv['capacity_gib']} GiB），"
        f"文件系统容量保持 {pv['fs_gib']} GiB，可按原单补做"
    )


@app.route("/expand/<int:order_id>/report", methods=["POST"])
def report_expand(order_id):
    """值班员按单号模拟文件系统扩容成败。"""
    outcome = request.form.get("outcome", "").strip()
    note = request.form.get("note", "").strip()
    if outcome not in ("success", "failure"):
        flash("上报参数无效：outcome 必须是 success 或 failure", "error")
        return redirect(url_for("index"))
    db = get_db()
    with ImmediateTx(db):
        ok, message = _finish_expand_order(
            db, order_id, outcome == "success", note
        )
    flash(message, "success" if ok else "error")
    return redirect(url_for("index"))


@app.route("/reset", methods=["POST"])
def reset():
    """清空演练数据（删表重建），方便反复试跑。"""
    db = get_db()
    with ImmediateTx(db):
        db.execute("PRAGMA foreign_keys = OFF")
        db.execute("DELETE FROM expand_order")
        db.execute("DELETE FROM binding")
        db.execute("DELETE FROM pod_run")
        db.execute("DELETE FROM pv")
        db.execute("DELETE FROM pvc")
        db.execute("DELETE FROM pool")
        db.execute("PRAGMA foreign_keys = ON")
    flash("已清空全部盘池、PV、PVC、绑定、扩容单与调度记录", "success")
    return redirect(url_for("index"))


if __name__ == "__main__":
    init_db()
    app.run(host="0.0.0.0", port=5000, threaded=True)
