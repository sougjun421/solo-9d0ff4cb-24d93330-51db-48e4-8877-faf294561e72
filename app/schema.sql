-- Kubernetes 本地卷调度与在线扩容演练：SQLite 表结构
-- 并发安全依赖两层保障：
--   1) binding.pv_id / binding.pvc_id 上的 UNIQUE 约束（硬约束，数据库兜底）
--   2) 所有写事务使用 BEGIN IMMEDIATE 提前拿写锁，让并发提交串行化
--
-- 扩容演练的数据模型：
--   pool    节点级共享盘池总量（值班员登记）；节点盘池余量 =
--           登记总量 - 该节点全部 PV 的当前容量之和（录入 PV 与扩容共用这一份余量）
--   pv.fs_gib  文件系统容量，从首次扩容前的 PV 容量起算，
--              扩容单确认成功时按 max(当前值, 单据目标) 只增不减

PRAGMA journal_mode=WAL;

-- 调度提交记录（先建，binding.run_id 外键引用它）
CREATE TABLE IF NOT EXISTS pod_run (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    pod_name        TEXT    NOT NULL,
    candidate_nodes TEXT    NOT NULL,          -- 候选节点，逗号分隔，保留提交顺序
    required_pvcs   TEXT    NOT NULL,          -- 所需 PVC 名称，逗号分隔
    status          TEXT    NOT NULL,          -- success / failed
    selected_node   TEXT,                      -- 成功时选定节点
    message         TEXT    NOT NULL,          -- 给页面展示的结论/卡点说明
    created_at      TEXT    NOT NULL DEFAULT (datetime('now', 'localtime'))
);

-- 节点共享盘池：每个节点至多登记一条，总量必须覆盖该节点全部 PV 已划出容量
CREATE TABLE IF NOT EXISTS pool (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    node         TEXT    NOT NULL UNIQUE,
    total_gib    INTEGER NOT NULL CHECK (total_gib > 0),
    created_at   TEXT    NOT NULL DEFAULT (datetime('now', 'localtime')),
    updated_at   TEXT    NOT NULL DEFAULT (datetime('now', 'localtime'))
);

-- 本地持久卷：带节点亲和（卷所在节点）与容量（整数 GiB）
-- fs_gib 为文件系统容量：新录入时等于卷容量；首次扩容前不随 PV 变化，
-- 扩容单确认成功后按单据目标抬升（乱序确认也只增不减）
CREATE TABLE IF NOT EXISTS pv (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    name         TEXT    NOT NULL UNIQUE,
    node         TEXT    NOT NULL,
    capacity_gib INTEGER NOT NULL CHECK (capacity_gib > 0),
    fs_gib       INTEGER NOT NULL DEFAULT 0 CHECK (fs_gib >= 0 AND fs_gib <= capacity_gib),
    created_at   TEXT    NOT NULL DEFAULT (datetime('now', 'localtime'))
);

-- 持久卷声明：带申请容量（整数 GiB）
CREATE TABLE IF NOT EXISTS pvc (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    name         TEXT    NOT NULL UNIQUE,
    request_gib  INTEGER NOT NULL CHECK (request_gib > 0),
    created_at   TEXT    NOT NULL DEFAULT (datetime('now', 'localtime'))
);

-- PV-PVC 绑定：一个 PV 最多分给一个 PVC，一个 PVC 最多绑定一次
CREATE TABLE IF NOT EXISTS binding (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    pv_id      INTEGER NOT NULL UNIQUE REFERENCES pv(id),
    pvc_id     INTEGER NOT NULL UNIQUE REFERENCES pvc(id),
    run_id     INTEGER REFERENCES pod_run(id),
    created_at TEXT    NOT NULL DEFAULT (datetime('now', 'localtime'))
);

-- 在线扩容单：划空间（pending）→ 值班员模拟文件系统扩容 → succeeded / failed
-- 一张单只能成功一次；failed 可按原单补做（再次上报成功）
CREATE TABLE IF NOT EXISTS expand_order (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    pv_id              INTEGER NOT NULL REFERENCES pv(id),
    pvc_id             INTEGER NOT NULL REFERENCES pvc(id),
    from_gib           INTEGER NOT NULL CHECK (from_gib > 0),   -- 提单时的 PV 容量
    target_gib         INTEGER NOT NULL CHECK (target_gib > from_gib),
    delta_gib          INTEGER NOT NULL CHECK (delta_gib > 0),  -- 本单从盘池划出的差额
    status             TEXT    NOT NULL DEFAULT 'pending'
                       CHECK (status IN ('pending', 'succeeded', 'failed')),
    result_message     TEXT,                                     -- 上报结论（成功/失败原因）
    created_at         TEXT    NOT NULL DEFAULT (datetime('now', 'localtime')),
    reported_at        TEXT
);

CREATE INDEX IF NOT EXISTS idx_expand_order_pv ON expand_order(pv_id);

