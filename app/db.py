"""SQLite 连接、建表与样例数据。"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

SCHEMA = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS replicasets (
    id            TEXT PRIMARY KEY,
    name          TEXT NOT NULL UNIQUE,
    selector_json TEXT NOT NULL,
    desired       INTEGER NOT NULL CHECK (desired >= 0),
    drill         INTEGER NOT NULL DEFAULT 0,
    note          TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS pods (
    uid         TEXT PRIMARY KEY,          -- 交接 / 重启前后 UID 不变
    name        TEXT NOT NULL UNIQUE,
    labels_json TEXT NOT NULL,
    ready       INTEGER NOT NULL,          -- 当前这次启动的就绪探针是否已成功
    rs_id       TEXT NOT NULL REFERENCES replicasets(id) ON DELETE RESTRICT,
    created_at  TEXT NOT NULL DEFAULT (datetime('now')),
    -- 容器生命周期（时间均为“演练时钟”的 epoch 秒）
    phase       TEXT NOT NULL DEFAULT 'running',  -- running | exited
    startup_id  INTEGER NOT NULL DEFAULT 1,       -- 第几次启动，用于退回旧探针
    fail_count  INTEGER NOT NULL DEFAULT 0,       -- 连续退出次数（用于指数退避）
    started_at  REAL,                             -- 本次启动时刻
    exited_at   REAL,                             -- 最近一次退出时刻
    restart_at  REAL                              -- 已排定的重启时刻（exited 时非空）
);

CREATE TABLE IF NOT EXISTS drill_clock (
    id  INTEGER PRIMARY KEY CHECK (id = 1),
    now REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS services (
    id            TEXT PRIMARY KEY,
    name          TEXT NOT NULL UNIQUE,
    selector_json TEXT NOT NULL,
    note          TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS handovers (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    pod_uid          TEXT NOT NULL,
    pod_name         TEXT NOT NULL,
    from_rs_id       TEXT,
    from_rs_name     TEXT NOT NULL DEFAULT '',
    to_rs_id         TEXT,
    to_rs_name       TEXT NOT NULL DEFAULT '',
    old_labels_json  TEXT NOT NULL DEFAULT '{}',
    new_labels_json  TEXT NOT NULL DEFAULT '{}',
    desired_change   TEXT NOT NULL DEFAULT '',
    created_at       TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS plans (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    rs_id            TEXT NOT NULL REFERENCES replicasets(id) ON DELETE CASCADE,
    status           TEXT NOT NULL DEFAULT 'pending', -- pending | executed | returned
    basis_desired    INTEGER NOT NULL,
    basis_uids_json  TEXT NOT NULL DEFAULT '[]',
    add_count        INTEGER NOT NULL DEFAULT 0,
    delete_uids_json TEXT NOT NULL DEFAULT '[]',
    summary          TEXT NOT NULL DEFAULT '',
    stale_reason     TEXT NOT NULL DEFAULT '',
    result           TEXT NOT NULL DEFAULT '',
    created_at       TEXT NOT NULL DEFAULT (datetime('now')),
    executed_at      TEXT
);

CREATE TABLE IF NOT EXISTS audit_log (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ok         INTEGER NOT NULL DEFAULT 1,
    kind       TEXT NOT NULL,
    message    TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
"""

# --- 固定 ID，方便测试与演练脚本引用 ---------------------------------------

RS_OLD = "rs-v1"
RS_NEW = "rs-v2"
SVC_SHOP = "svc-shop"

# 演练时钟起点：epoch 秒 0，页面统一用相对秒数展示。
CLOCK_EPOCH = 0.0

UID_V1_READY_1 = "10000000-0000-4000-8000-000000000001"
UID_V1_READY_2 = "10000000-0000-4000-8000-000000000002"
UID_V1_NOTREADY_3 = "10000000-0000-4000-8000-000000000003"
UID_V2_READY_1 = "20000000-0000-4000-8000-000000000004"
UID_V2_READY_2 = "20000000-0000-4000-8000-000000000005"

CONFLICT_APP_RS = "rs-conflict-app"
CONFLICT_OVERLAP_RS = "rs-conflict-overlap"


def connect(db_path: str | Path) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(str(path))
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys = ON")
    return db


def init_schema(db: sqlite3.Connection) -> None:
    db.executescript(SCHEMA)
    _migrate_pod_lifecycle_columns(db)
    db.commit()


_POD_LIFECYCLE_COLUMNS = {
    "phase": "TEXT NOT NULL DEFAULT 'running'",
    "startup_id": "INTEGER NOT NULL DEFAULT 1",
    "fail_count": "INTEGER NOT NULL DEFAULT 0",
    "started_at": "REAL",
    "exited_at": "REAL",
    "restart_at": "REAL",
}


def _migrate_pod_lifecycle_columns(db: sqlite3.Connection) -> None:
    """老库升级：为已存在的 pods 表补上容器生命周期列。

    命名卷里的 SQLite 可能来自旧版本；``CREATE TABLE IF NOT EXISTS`` 不会改已有表。
    """
    existing = {row["name"] for row in db.execute("PRAGMA table_info(pods)").fetchall()}
    for name, ddl in _POD_LIFECYCLE_COLUMNS.items():
        if name not in existing:
            db.execute(f"ALTER TABLE pods ADD COLUMN {name} {ddl}")
    if "started_at" not in existing:
        db.execute("UPDATE pods SET started_at = ? WHERE started_at IS NULL", (CLOCK_EPOCH,))
    # 时钟表若为空，补一行起点。
    db.execute(
        "INSERT OR IGNORE INTO drill_clock(id, now) VALUES (1, ?)",
        (CLOCK_EPOCH,),
    )


def _seed_data(db: sqlite3.Connection) -> None:
    """写入固定样例。

    web-v1 故意设成期望 4 / 现有归属 3，使“生成增容计划”一步即可看到动作；
    交接 1 个就绪 Pod 后变成期望 3 / 归属 2，旧计划依据失效，必须重算。
    """
    replicasets = [
        (
            RS_OLD,
            "web-v1",
            {"app": "shop", "release": "blue"},
            4,
            0,
            "旧 ReplicaSet（蓝组），值班员要把正在接流量的 Pod 移交给新控制器",
        ),
        (
            RS_NEW,
            "web-v2",
            {"app": "shop", "release": "green"},
            2,
            0,
            "新 ReplicaSet（绿组），交接目标",
        ),
    ]
    db.executemany(
        "INSERT INTO replicasets(id, name, selector_json, desired, drill, note)"
        " VALUES (?,?,?,?,?,?)",
        [(rid, name, json.dumps(sel, ensure_ascii=False), desired, drill, note)
         for rid, name, sel, desired, drill, note in replicasets],
    )

    pods = [
        ("web-v1-a1", UID_V1_READY_1,
         {"app": "shop", "release": "blue", "zone": "a"}, 1, RS_OLD),
        ("web-v1-b2", UID_V1_READY_2,
         {"app": "shop", "release": "blue", "zone": "b"}, 1, RS_OLD),
        ("web-v1-c3", UID_V1_NOTREADY_3,
         {"app": "shop", "release": "blue", "zone": "a"}, 0, RS_OLD),
        ("web-v2-d4", UID_V2_READY_1,
         {"app": "shop", "release": "green", "zone": "b"}, 1, RS_NEW),
        ("web-v2-e5", UID_V2_READY_2,
         {"app": "shop", "release": "green", "zone": "a"}, 1, RS_NEW),
    ]
    db.executemany(
        "INSERT INTO pods(name, uid, labels_json, ready, rs_id,"
        " phase, startup_id, fail_count, started_at)"
        " VALUES (?,?,?,?,?,'running',1,0,?)",
        [(name, uid, json.dumps(labels, ensure_ascii=False), ready, rs_id, CLOCK_EPOCH)
         for name, uid, labels, ready, rs_id in pods],
    )

    # 演练时钟从 0 开始；页面上的“当前时刻”均以此为基准。
    db.execute("INSERT OR REPLACE INTO drill_clock(id, now) VALUES (1, ?)", (CLOCK_EPOCH,))

    db.execute(
        "INSERT INTO services(id, name, selector_json, note) VALUES (?,?,?,?)",
        (
            SVC_SHOP,
            "shop-svc",
            json.dumps({"app": "shop"}, ensure_ascii=False),
            "原 Service：只用等值标签 app=shop 选择 Pod，就绪 Pod 才进入 endpoints 名单",
        ),
    )

    db.execute(
        "INSERT INTO audit_log(ok, kind, message) VALUES (1, 'seed', ?)",
        ("已载入初始样例：2 个 ReplicaSet、5 个 Pod（4 个就绪）、1 个 Service",),
    )
    db.commit()


def seed_if_empty(db: sqlite3.Connection) -> bool:
    count = db.execute("SELECT COUNT(*) AS c FROM replicasets").fetchone()["c"]
    if count:
        return False
    _seed_data(db)
    return True


def reset_to_seed(db: sqlite3.Connection) -> None:
    """清空全部演练数据并恢复初始样例（供页面“重置”和测试使用）。"""
    db.executescript(
        """
        DROP TABLE IF EXISTS audit_log;
        DROP TABLE IF EXISTS plans;
        DROP TABLE IF EXISTS handovers;
        DROP TABLE IF EXISTS services;
        DROP TABLE IF EXISTS pods;
        DROP TABLE IF EXISTS replicasets;
        DROP TABLE IF EXISTS drill_clock;
        """
    )
    init_schema(db)
    _seed_data(db)
