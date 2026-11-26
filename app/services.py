"""用例层：交接、期望数调整、副本计划生成/执行、页面快照。

Web 路由和 JSON API 都调用这里的函数，保证两条入口行为一致。
"""

from __future__ import annotations

import json
import math
import sqlite3
import uuid
from typing import Any

from .db import (
    CONFLICT_APP_RS,
    CONFLICT_OVERLAP_RS,
)
from .domain import (
    HandoverImpossible,
    backoff_wait_seconds,
    choose_delete_uids,
    exit_backoff_decision,
    matches,
    plan_handover_labels,
    plan_is_stale,
    restart_started_at,
    selector_text,
    short_uid,
    STABLE_RUN_SECONDS,
)


class UseCaseError(Exception):
    def __init__(self, code: str, message: str, status: int = 409, extra: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.extra = extra or {}


# ---------------------------------------------------------------------------
# 行 -> dict
# ---------------------------------------------------------------------------

def _rs_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["selector"] = json.loads(data.pop("selector_json"))
    data["desired"] = int(data["desired"])
    data["drill"] = bool(data.get("drill", 0))
    return data


def _pod_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["labels"] = json.loads(data.pop("labels_json"))
    data["ready"] = bool(data["ready"])
    data["startup_id"] = int(data.get("startup_id") or 1)
    data["fail_count"] = int(data.get("fail_count") or 0)
    for key in ("started_at", "exited_at", "restart_at"):
        value = data.get(key)
        data[key] = float(value) if value is not None else None
    return data


def _svc_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["selector"] = json.loads(data.pop("selector_json"))
    return data


def _audit(db: sqlite3.Connection, ok: bool, kind: str, message: str) -> None:
    db.execute(
        "INSERT INTO audit_log(ok, kind, message) VALUES (?,?,?)",
        (1 if ok else 0, kind, message),
    )


# ---------------------------------------------------------------------------
# 演练时钟
# ---------------------------------------------------------------------------

def clock_now(db: sqlite3.Connection) -> float:
    row = db.execute("SELECT now FROM drill_clock WHERE id = 1").fetchone()
    if row is None:
        raise UseCaseError("clock_missing", "演练时钟未初始化，请重置样例。", 500)
    return float(row["now"])


def set_clock(db: sqlite3.Connection, value: Any) -> dict[str, Any]:
    """把演练时钟设置到某个绝对时刻，并落地已经到期的重启。"""
    try:
        now = float(value)
    except (TypeError, ValueError):
        raise UseCaseError("bad_clock", "演练时钟必须是数字（秒，可为小数）。", 400)
    if not math.isfinite(now):
        raise UseCaseError("bad_clock", "演练时钟必须是有限数字。", 400)
    if now < 0:
        raise UseCaseError("bad_clock", "演练时钟不能为负。", 400)
    with db:
        db.execute("UPDATE drill_clock SET now = ? WHERE id = 1", (now,))
        _audit(db, True, "clock_set", f"演练时钟推进/设置为 {now:g}s")
    restarted = apply_due_restarts(db)
    return {"now": clock_now(db), "restarted": restarted}


def advance_clock(db: sqlite3.Connection, seconds: Any) -> dict[str, Any]:
    """把演练时钟向前推进若干秒；一次跨过重启时刻时按原定时刻起算运行时长。"""
    try:
        delta = float(seconds)
    except (TypeError, ValueError):
        raise UseCaseError("bad_advance", "推进秒数必须是数字。", 400)
    if not math.isfinite(delta):
        raise UseCaseError("bad_advance", "推进秒数必须是有限数字。", 400)
    if delta < 0:
        raise UseCaseError("bad_advance", "只能向前推进时钟。", 400)
    return set_clock(db, clock_now(db) + delta)


# ---------------------------------------------------------------------------
# 快照（首页 + /api/state 共用）
# ---------------------------------------------------------------------------

def build_snapshot(db: sqlite3.Connection) -> dict[str, Any]:
    rs_rows = db.execute("SELECT * FROM replicasets ORDER BY rowid").fetchall()
    rs_list = [_rs_dict(r) for r in rs_rows]
    rs_by_id = {r["id"]: r for r in rs_list}

    now = clock_now(db)
    pod_rows = db.execute("SELECT p.*, p.rowid AS seq FROM pods p ORDER BY p.rowid").fetchall()
    pods = [_pod_dict(p) for p in pod_rows]

    svc_rows = db.execute("SELECT * FROM services ORDER BY rowid").fetchall()
    services = [_svc_dict(s) for s in svc_rows]

    for pod in pods:
        pod["owner_name"] = rs_by_id.get(pod["rs_id"], {}).get("name", pod["rs_id"])
        pod["matched_rs_ids"] = [
            rs["id"] for rs in rs_list if matches(pod["labels"], rs["selector"])
        ]
        pod["matched_rs_names"] = [
            rs["name"] for rs in rs_list if rs["id"] in pod["matched_rs_ids"]
        ]
        pod["matched_service_ids"] = [
            svc["id"] for svc in services if matches(pod["labels"], svc["selector"])
        ]
        pod["short_uid"] = short_uid(pod["uid"], 13)

        # 容器生命周期派生字段
        pod["phase_cn"] = {"running": "运行中", "exited": "已退出"}.get(pod["phase"], pod["phase"])
        pod["is_running"] = pod["phase"] == "running"
        pod["in_service"] = pod["is_running"] and pod["ready"]
        pod["waiting_seconds"] = (
            max(0.0, pod["restart_at"] - now)
            if pod["phase"] == "exited" and pod["restart_at"] is not None
            else None
        )
        pod["running_seconds"] = (
            max(0.0, now - pod["started_at"])
            if pod["is_running"] and pod["started_at"] is not None
            else None
        )
        # 下一次退出时的等待秒数预览（稳定运行满 10 分钟会重新从 10s 起算）
        preview_reset = (
            pod["running_seconds"] is not None
            and pod["running_seconds"] >= STABLE_RUN_SECONDS
        )
        pod["next_exit_wait_seconds"] = backoff_wait_seconds(
            0 if preview_reset else pod["fail_count"]
        )

    owned_uids: dict[str, list[str]] = {rs["id"]: [] for rs in rs_list}
    owned_pods: dict[str, list[dict]] = {rs["id"]: [] for rs in rs_list}
    for pod in pods:
        owned_uids.setdefault(pod["rs_id"], []).append(pod["uid"])
        owned_pods.setdefault(pod["rs_id"], []).append(pod)

    for rs in rs_list:
        owned = owned_pods.get(rs["id"], [])
        rs["owned_count"] = len(owned)
        rs["ready_count"] = sum(1 for p in owned if p["in_service"])
        rs["owned_uids"] = owned_uids.get(rs["id"], [])
        rs["selector_text"] = selector_text(rs["selector"])

    for svc in services:
        # 只有“本次启动就绪（探针成功）且在运行”的 Pod 才在就绪名单里；
        # 容器一退出就立即摘下，不等重启。
        eps = [p for p in pods if p["in_service"] and matches(p["labels"], svc["selector"])]
        matching_all = [p for p in pods if matches(p["labels"], svc["selector"])]
        svc["endpoints"] = eps
        svc["endpoint_uids"] = [p["uid"] for p in eps]
        svc["not_ready_matching"] = [p for p in matching_all if p not in eps]
        svc["selector_text"] = selector_text(svc["selector"])

    # 计划 + 实时过期判定
    plan_rows = db.execute("SELECT * FROM plans ORDER BY id DESC").fetchall()
    plans: list[dict[str, Any]] = []
    plans_by_rs: dict[str, list[dict]] = {rs["id"]: [] for rs in rs_list}
    for row in plan_rows:
        plan = dict(row)
        plan["basis_uids"] = json.loads(plan.pop("basis_uids_json"))
        plan["delete_uids"] = json.loads(plan.pop("delete_uids_json"))
        plan["delete_pods"] = [
            next((p for p in pods if p["uid"] == uid), {"uid": uid, "name": uid, "ready": False})
            for uid in plan["delete_uids"]
        ]
        plan["stale"] = False
        plan["stale_changes"] = []
        rs = rs_by_id.get(plan["rs_id"])
        if rs is not None and plan["status"] == "pending":
            stale, changes = plan_is_stale(
                basis_desired=plan["basis_desired"],
                basis_uids=plan["basis_uids"],
                current_desired=rs["desired"],
                current_uids=rs["owned_uids"],
            )
            plan["stale"] = stale
            plan["stale_changes"] = changes
        plans.append(plan)
        plans_by_rs.setdefault(plan["rs_id"], []).append(plan)

    for rs in rs_list:
        rs["plans"] = plans_by_rs.get(rs["id"], [])

    handover_rows = db.execute("SELECT * FROM handovers ORDER BY id DESC LIMIT 10").fetchall()
    handovers = []
    for row in handover_rows:
        item = dict(row)
        item["old_labels"] = json.loads(item.pop("old_labels_json"))
        item["new_labels"] = json.loads(item.pop("new_labels_json"))
        handovers.append(item)

    audit_rows = db.execute("SELECT * FROM audit_log ORDER BY id DESC LIMIT 15").fetchall()
    audit = [dict(r) for r in audit_rows]

    return {
        "clock": {"now": now},
        "replicasets": rs_list,
        "pods": pods,
        "services": services,
        "plans": plans,
        "handovers": handovers,
        "audit": audit,
        "counts": {
            "pods": len(pods),
            "ready": sum(1 for p in pods if p["in_service"]),
            "running": sum(1 for p in pods if p["is_running"]),
            "exited": sum(1 for p in pods if p["phase"] == "exited"),
            "service_endpoints": sum(len(s["endpoints"]) for s in services),
        },
    }


# ---------------------------------------------------------------------------
# Pod 交接
# ---------------------------------------------------------------------------

def handover(db: sqlite3.Connection, pod_uid: str, target_rs_id: str) -> dict[str, Any]:
    pod_row = db.execute(
        "SELECT p.*, p.rowid AS seq FROM pods p WHERE uid = ?", (pod_uid,)
    ).fetchone()
    if pod_row is None:
        raise UseCaseError("pod_not_found", f"找不到 Pod：{pod_uid}", 404)
    pod = _pod_dict(pod_row)

    target_row = db.execute("SELECT * FROM replicasets WHERE id = ?", (target_rs_id,)).fetchone()
    if target_row is None:
        raise UseCaseError("rs_not_found", f"找不到目标 ReplicaSet：{target_rs_id}", 404)
    target = _rs_dict(target_row)

    source_row = db.execute(
        "SELECT * FROM replicasets WHERE id = ?", (pod["rs_id"],)
    ).fetchone()
    source = _rs_dict(source_row)

    # 规则：只能选就绪 Pod 交接（未就绪/已退出的 Pod 不在 Service 名单上）。
    if not pod["ready"] or pod["phase"] != "running":
        if pod["phase"] != "running":
            reason = "容器已退出，尚未重启并完成就绪探针"
        else:
            reason = "当前未就绪"
        message = (
            f"Pod {pod['name']} {reason}，不能作为“正在接流量的 Pod”交接。"
            "UID、标签、归属和期望副本数均未改动。"
        )
        _audit(db, False, "handover_denied", f"拒绝交接 {pod['name']}：{reason}")
        db.commit()
        raise UseCaseError("pod_not_ready", message, 409)

    if source["id"] == target["id"]:
        message = f"Pod {pod['name']} 已归属 {target['name']}，无需交接；状态未改动。"
        _audit(db, False, "handover_denied", message)
        db.commit()
        raise UseCaseError("same_replicaset", message, 409)

    # 旧组期望数要 -1；已经是 0 时不能变成负数，按“办不到”保留原状。
    if source["desired"] <= 0:
        message = (
            f"旧 ReplicaSet {source['name']} 的期望副本数已经是 0，"
            "无法按“旧组减一、新组加一”联动变更，故保留原状并拒绝交接。"
        )
        _audit(db, False, "handover_denied", message)
        db.commit()
        raise UseCaseError("desired_floor", message, 409)

    all_rs = [_rs_dict(r) for r in db.execute("SELECT * FROM replicasets").fetchall()]
    all_services = [_svc_dict(r) for r in db.execute("SELECT * FROM services").fetchall()]

    # 纯计算：无解时抛 HandoverImpossible，此时尚未做任何写入。
    try:
        new_labels = plan_handover_labels(
            pod["labels"],
            source=source,
            target=target,
            replicasets=all_rs,
            services=all_services,
        )
    except HandoverImpossible as exc:
        _audit(
            db, False, "handover_conflict",
            f"标签冲突，交接 {pod['name']} -> {target['name']} 未执行：{exc.code} {exc.message}",
        )
        db.commit()
        raise UseCaseError(exc.code, exc.message, 409) from exc

    old_desired_source = source["desired"]
    old_desired_target = target["desired"]

    # 归属 + 两边期望数 + 标签在同一个事务里联动提交。UID/ready 两列完全不更新。
    with db:
        db.execute(
            "UPDATE pods SET labels_json = ?, rs_id = ? WHERE uid = ?",
            (json.dumps(new_labels, ensure_ascii=False), target["id"], pod["uid"]),
        )
        cur = db.execute(
            "UPDATE replicasets SET desired = desired - 1 WHERE id = ? AND desired > 0",
            (source["id"],),
        )
        if cur.rowcount != 1:
            raise UseCaseError("desired_floor", "旧组期望数扣减失败（可能已被并发修改），已回滚。", 409)
        db.execute(
            "UPDATE replicasets SET desired = desired + 1 WHERE id = ?",
            (target["id"],),
        )
        change_text = (
            f"{source['name']} desired {old_desired_source}→{old_desired_source - 1}；"
            f"{target['name']} desired {old_desired_target}→{old_desired_target + 1}"
        )
        db.execute(
            "INSERT INTO handovers(pod_uid, pod_name, from_rs_id, from_rs_name,"
            " to_rs_id, to_rs_name, old_labels_json, new_labels_json, desired_change)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (
                pod["uid"], pod["name"], source["id"], source["name"],
                target["id"], target["name"],
                json.dumps(pod["labels"], ensure_ascii=False),
                json.dumps(new_labels, ensure_ascii=False),
                change_text,
            ),
        )
        _audit(
            db, True, "handover_ok",
            f"交接成功：{pod['name']}（UID {pod['uid']}，就绪状态保留）"
            f"{source['name']} → {target['name']}；{change_text}",
        )

    return {
        "pod_uid": pod["uid"],
        "pod_name": pod["name"],
        "from_rs_id": source["id"],
        "to_rs_id": target["id"],
        "old_labels": pod["labels"],
        "new_labels": new_labels,
        "source_desired": old_desired_source - 1,
        "target_desired": old_desired_target + 1,
    }


# ---------------------------------------------------------------------------
# 期望副本数
# ---------------------------------------------------------------------------

def set_desired(db: sqlite3.Connection, rs_id: str, desired: Any) -> dict[str, Any]:
    try:
        desired_int = int(desired)
    except (TypeError, ValueError):
        raise UseCaseError("bad_desired", "期望副本数必须是 0~50 的整数。", 400)
    if not 0 <= desired_int <= 50:
        raise UseCaseError("bad_desired", "期望副本数必须在 0~50 之间。", 400)

    row = db.execute("SELECT * FROM replicasets WHERE id = ?", (rs_id,)).fetchone()
    if row is None:
        raise UseCaseError("rs_not_found", f"找不到 ReplicaSet：{rs_id}", 404)
    rs = _rs_dict(row)

    with db:
        db.execute("UPDATE replicasets SET desired = ? WHERE id = ?", (desired_int, rs_id))
        _audit(
            db, True, "desired_change",
            f"{rs['name']} 期望副本数 {rs['desired']}→{desired_int}"
            "（此前生成的计划若依据已变，执行时会被退回）",
        )
    return {"rs_id": rs_id, "desired": desired_int}


# ---------------------------------------------------------------------------
# 副本增删计划
# ---------------------------------------------------------------------------

def _owned_pods(db: sqlite3.Connection, rs_id: str) -> list[dict[str, Any]]:
    rows = db.execute(
        "SELECT p.*, p.rowid AS seq FROM pods p WHERE rs_id = ? ORDER BY p.rowid",
        (rs_id,),
    ).fetchall()
    return [_pod_dict(r) for r in rows]


def generate_plan(db: sqlite3.Connection, rs_id: str) -> dict[str, Any]:
    row = db.execute("SELECT * FROM replicasets WHERE id = ?", (rs_id,)).fetchone()
    if row is None:
        raise UseCaseError("rs_not_found", f"找不到 ReplicaSet：{rs_id}", 404)
    rs = _rs_dict(row)
    owned = _owned_pods(db, rs_id)

    add_count = max(0, rs["desired"] - len(owned))
    delete_uids = choose_delete_uids(owned, max(0, len(owned) - rs["desired"]))
    delete_pods = [p for p in owned if p["uid"] in set(delete_uids)]
    delete_names = [p["name"] for p in delete_pods]

    if add_count == 0 and not delete_uids:
        summary = f"无需增删：期望 {rs['desired']} = 现有归属 {len(owned)}"
    else:
        bits = []
        if add_count:
            bits.append(f"新增 {add_count} 个 Pod（标签 {selector_text(rs['selector'])}，就绪）")
        if delete_uids:
            bits.append("删除 " + "、".join(delete_names))
        summary = "；".join(bits)

    cur = db.execute(
        "INSERT INTO plans(rs_id, status, basis_desired, basis_uids_json, add_count,"
        " delete_uids_json, summary) VALUES (?, 'pending', ?, ?, ?, ?, ?)",
        (
            rs_id,
            rs["desired"],
            json.dumps(sorted(p["uid"] for p in owned)),
            add_count,
            json.dumps(delete_uids),
            summary,
        ),
    )
    plan_id = cur.lastrowid
    _audit(
        db, True, "plan_generated",
        f"为 {rs['name']} 生成计划 #{plan_id}：{summary}"
        f"（依据：期望 {rs['desired']}，归属 {len(owned)} 个 UID）",
    )
    db.commit()
    return {"plan_id": plan_id, "summary": summary, "add_count": add_count,
            "delete_uids": delete_uids}


def execute_plan(db: sqlite3.Connection, plan_id: int) -> dict[str, Any]:
    row = db.execute("SELECT * FROM plans WHERE id = ?", (plan_id,)).fetchone()
    if row is None:
        raise UseCaseError("plan_not_found", f"找不到计划 #{plan_id}", 404)
    plan = dict(row)

    if plan["status"] == "executed":
        raise UseCaseError(
            "plan_already_executed", f"计划 #{plan_id} 已经执行过，不能重复执行。", 409
        )
    if plan["status"] == "returned":
        raise UseCaseError(
            "plan_returned",
            f"计划 #{plan_id} 已被退回，请按当前期望副本数和现有归属重新生成计划。",
            409,
        )

    rs_row = db.execute("SELECT * FROM replicasets WHERE id = ?", (plan["rs_id"],)).fetchone()
    rs = _rs_dict(rs_row)
    owned = _owned_pods(db, rs["id"])
    current_uids = sorted(p["uid"] for p in owned)
    basis_uids = sorted(json.loads(plan["basis_uids_json"]))

    stale, changes = plan_is_stale(
        basis_desired=plan["basis_desired"],
        basis_uids=basis_uids,
        current_desired=rs["desired"],
        current_uids=current_uids,
    )
    if stale:
        reason = (
            f"计划 #{plan_id} 生成后，{rs['name']} 的期望副本数或 Pod 归属已改变，"
            f"情况已变化（{'；'.join(changes)}）。为避免误增删，旧计划已退回，"
            "请按当前期望数和现有归属重新生成计划后再执行。"
        )
        with db:
            db.execute(
                "UPDATE plans SET status = 'returned', stale_reason = ?, executed_at = datetime('now')"
                " WHERE id = ?",
                (reason, plan_id),
            )
            _audit(db, False, "plan_returned", reason)
        raise UseCaseError("stale_plan", reason, 409, {"plan_id": plan_id, "changes": changes})

    delete_uids = json.loads(plan["delete_uids_json"])
    add_count = int(plan["add_count"])
    created_names: list[str] = []

    with db:
        # 扩容：按 RS 选择器生成最小标签集的新 Pod（演练中直接置为就绪）。
        now = clock_now(db)
        for _ in range(add_count):
            uid = str(uuid.uuid4())
            name = f"{rs['name']}-{uuid.uuid4().hex[:5]}"
            db.execute(
                "INSERT INTO pods(uid, name, labels_json, ready, rs_id,"
                " phase, startup_id, fail_count, started_at)"
                " VALUES (?,?,?,1,?,'running',1,0,?)",
                (uid, name, json.dumps(rs["selector"], ensure_ascii=False), rs["id"], now),
            )
            created_names.append(name)

        for uid in delete_uids:
            cur = db.execute(
                "DELETE FROM pods WHERE uid = ? AND rs_id = ?", (uid, rs["id"])
            )
            if cur.rowcount != 1:
                raise UseCaseError(
                    "plan_delete_failed",
                    f"计划中的 Pod {uid} 已不属于 {rs['name']}，执行中止，事务回滚。",
                    409,
                )

        result_parts = []
        if created_names:
            result_parts.append("已新增 " + "、".join(created_names))
        if delete_uids:
            result_parts.append(f"已删除 {len(delete_uids)} 个 Pod")
        if not result_parts:
            result_parts.append("计划为空操作，副本数已一致")
        result = "；".join(result_parts)

        db.execute(
            "UPDATE plans SET status = 'executed', result = ?, executed_at = datetime('now')"
            " WHERE id = ?",
            (result, plan_id),
        )
        _audit(db, True, "plan_executed", f"计划 #{plan_id}（{rs['name']}）执行完成：{result}")

    return {"plan_id": plan_id, "result": result,
            "created_names": created_names, "deleted_uids": delete_uids}


def discard_plan(db: sqlite3.Connection, plan_id: int) -> None:
    row = db.execute("SELECT * FROM plans WHERE id = ?", (plan_id,)).fetchone()
    if row is None:
        raise UseCaseError("plan_not_found", f"找不到计划 #{plan_id}", 404)
    with db:
        db.execute("DELETE FROM plans WHERE id = ? AND status = 'pending'", (plan_id,))
        _audit(db, True, "plan_discarded", f"待执行计划 #{plan_id} 已丢弃")


# ---------------------------------------------------------------------------
# 容器退出 / 重启 / 就绪探针
# ---------------------------------------------------------------------------

def _pod_row(db: sqlite3.Connection, pod_uid: str) -> sqlite3.Row:
    row = db.execute("SELECT p.*, p.rowid AS seq FROM pods p WHERE uid = ?", (pod_uid,)).fetchone()
    if row is None:
        raise UseCaseError("pod_not_found", f"找不到 Pod：{pod_uid}", 404)
    return row


def exit_container(db: sqlite3.Connection, pod_uid: str) -> dict[str, Any]:
    """模拟容器退出：立即摘出 Service，并按指数退避排定重启时刻。"""
    now = clock_now(db)
    pod = _pod_dict(_pod_row(db, pod_uid))
    if pod["phase"] == "exited":
        remaining = (
            max(0.0, pod["restart_at"] - now) if pod["restart_at"] is not None else 0.0
        )
        raise UseCaseError(
            "pod_already_exited",
            f"Pod {pod['name']} 的容器已经退出，正在等待 {remaining:.0f}s 后重启"
            + (
                f"（计划重启时刻 {pod['restart_at']:g}s）。"
                if pod["restart_at"] is not None
                else "。"
            ),
            409,
        )

    decision = exit_backoff_decision(
        now=now, started_at=pod["started_at"], fail_count=pod["fail_count"]
    )
    restart_at = now + decision["wait_seconds"]

    with db:
        # ready 在同一条 UPDATE 里清掉：退出瞬间就不再进就绪名单。
        # UID 与 name 完全不改；重启时仍是同一个 Pod。
        db.execute(
            "UPDATE pods SET phase = 'exited', ready = 0, exited_at = ?, restart_at = ?,"
            " fail_count = ? WHERE uid = ?",
            (now, restart_at, decision["next_fail_count"], pod_uid),
        )
        detail = (
            f"Pod {pod['name']}（UID {pod['uid']}）容器退出："
            f"立即移出 Service 就绪名单；"
        )
        if decision["reset"]:
            detail += (
                f"此前已稳定运行 {decision['running_seconds']:.0f}s（≥{STABLE_RUN_SECONDS}s），"
                "连续退出计数清零，等待重新从 10s 起算；"
            )
        else:
            detail += (
                f"连续退出第 {decision['next_fail_count']} 次，"
                f"等待 {decision['wait_seconds']}s；"
            )
        detail += f"演练时钟 {now:g}s → 计划重启于 {restart_at:g}s。"
        _audit(db, True, "container_exit", detail)

    return {
        "pod_uid": pod_uid,
        "pod_name": pod["name"],
        "exited_at": now,
        "restart_at": restart_at,
        "wait_seconds": decision["wait_seconds"],
        "fail_count": decision["next_fail_count"],
        "reset": decision["reset"],
        "running_seconds": decision["running_seconds"],
    }


def apply_due_restarts(db: sqlite3.Connection) -> list[dict[str, Any]]:
    """把时钟已经走到的重启排期落地。

    重启的含义：同一个 Pod（UID 不变）进入新的启动，``ready`` 先置 0，
    必须等本次启动的就绪探针成功才重新回到 Service 名单。
    时钟一次跨过重启时刻时，``started_at`` 记为**原定重启时刻**而不是当前时刻。
    只 UPDATE 已存在的行，因此缩容删掉的 Pod 不会被“加回来”。
    """
    now = clock_now(db)
    rows = db.execute(
        "SELECT * FROM pods WHERE phase = 'exited' AND restart_at IS NOT NULL"
        " AND restart_at <= ? ORDER BY restart_at, rowid",
        (now,),
    ).fetchall()
    restarted: list[dict[str, Any]] = []
    if not rows:
        return restarted

    with db:
        for row in rows:
            pod = _pod_dict(row)
            planned = float(pod["restart_at"])
            new_startup = pod["startup_id"] + 1
            cur = db.execute(
                "UPDATE pods SET phase = 'running', ready = 0, startup_id = ?,"
                " started_at = ?, exited_at = NULL, restart_at = NULL"
                " WHERE uid = ? AND phase = 'exited'",
                (new_startup, restart_started_at(planned), pod["uid"]),
            )
            if cur.rowcount != 1:
                continue
            restarted.append(
                {
                    "pod_uid": pod["uid"],
                    "pod_name": pod["name"],
                    "planned_restart_at": planned,
                    "started_at": restart_started_at(planned),
                    "startup_id": new_startup,
                    "clock_overshoot": now - planned,
                }
            )
            overshoot = now - planned
            _audit(
                db, True, "container_restart",
                f"Pod {pod['name']}（UID {pod['uid']}，第 {new_startup} 次启动）已重启；"
                f"原定重启 {planned:g}s，演练时钟 {now:g}s"
                + (f"（一次跨过 {overshoot:g}s，运行时长从原定时刻算起）" if overshoot > 0 else "")
                + "；就绪探针尚未成功，暂不接流量。",
            )
    return restarted


def report_probe_success(
    db: sqlite3.Connection, pod_uid: str, startup_id: Any = None
) -> dict[str, Any]:
    """为页面所示的那次启动上报就绪探针成功。

    - 旧启动（``startup_id`` 小于当前启动）的探针结果必须退回；
    - 退回时当前 ``ready`` 状态照旧，不会被旧结果改写；
    - 只有运行中且本次启动的探针成功，Pod 才回到 Service 就绪名单。
    """
    pod = _pod_dict(_pod_row(db, pod_uid))
    current_startup = pod["startup_id"]

    if startup_id is None:
        reported = current_startup
    else:
        try:
            reported = int(startup_id)
        except (TypeError, ValueError):
            raise UseCaseError("bad_startup_id", "startup_id 必须是整数。", 400)

    if reported != current_startup:
        message = (
            f"Pod {pod['name']} 的探针结果属于旧启动（startup_id={reported}，"
            f"当前为 {current_startup}），已退回；当前就绪状态保持不变"
            f"（ready={'是' if pod['ready'] else '否'}）。"
        )
        _audit(db, False, "probe_returned", message)
        db.commit()
        raise UseCaseError(
            "stale_probe", message, 409,
            {"current_startup_id": current_startup, "reported_startup_id": reported},
        )

    if pod["phase"] != "running":
        message = (
            f"Pod {pod['name']} 的容器当前已退出，不能为第 {current_startup} 次启动"
            "上报就绪探针；请等重启完成后再试，就绪状态未改动。"
        )
        _audit(db, False, "probe_denied", message)
        db.commit()
        raise UseCaseError("pod_not_running", message, 409)

    was_ready = pod["ready"]
    with db:
        db.execute("UPDATE pods SET ready = 1 WHERE uid = ?", (pod_uid,))
        if was_ready:
            message = f"Pod {pod['name']} 第 {current_startup} 次启动的就绪探针已成功（原本就绪），状态未变。"
            kind = "probe_ok"
        else:
            message = (
                f"Pod {pod['name']} 第 {current_startup} 次启动的就绪探针成功，"
                "已重新加入 Service 就绪名单。"
            )
            kind = "probe_ok"
        _audit(db, True, kind, message)

    return {
        "pod_uid": pod_uid,
        "pod_name": pod["name"],
        "startup_id": current_startup,
        "was_ready": was_ready,
        "ready": True,
    }


# ---------------------------------------------------------------------------
# 冲突演练用 RS
# ---------------------------------------------------------------------------

CONFLICT_PRESETS: dict[str, dict[str, str]] = {
    "app_key": {
        "id": CONFLICT_APP_RS,
        "name": "web-canary-conflict",
        "selector_json": json.dumps({"app": "canary"}, ensure_ascii=False),
        "note": "演练用标签冲突：选择器 app=canary 与 shop-svc 的 app=shop 无法同时满足",
    },
    "overlap": {
        "id": CONFLICT_OVERLAP_RS,
        "name": "web-v1-copy",
        "selector_json": json.dumps({"app": "shop", "release": "blue"}, ensure_ascii=False),
        "note": "演练用选择器重叠：与 web-v1 完全相同，交接后无法做到只命中新组",
    },
}


def create_conflict_rs(db: sqlite3.Connection, kind: str) -> dict[str, str]:
    preset = CONFLICT_PRESETS.get(kind)
    if preset is None:
        raise UseCaseError("bad_conflict_kind", f"未知冲突演练类型：{kind}", 400)
    db.execute(
        "INSERT OR IGNORE INTO replicasets(id, name, selector_json, desired, drill, note)"
        " VALUES (?,?,?,0,1,?)",
        (preset["id"], preset["name"], preset["selector_json"], preset["note"]),
    )
    db.commit()
    _audit(db, True, "drill_setup", f"已构造冲突演练 ReplicaSet：{preset['name']}")
    db.commit()
    return {"id": preset["id"], "name": preset["name"]}


def remove_drill_rs(db: sqlite3.Connection, rs_id: str) -> None:
    row = db.execute("SELECT * FROM replicasets WHERE id = ?", (rs_id,)).fetchone()
    if row is None:
        raise UseCaseError("rs_not_found", f"找不到 ReplicaSet：{rs_id}", 404)
    rs = _rs_dict(row)
    if not rs["drill"]:
        raise UseCaseError("not_drill_rs", "只能移除演练用 ReplicaSet。", 400)
    count = db.execute(
        "SELECT COUNT(*) AS c FROM pods WHERE rs_id = ?", (rs_id,)
    ).fetchone()["c"]
    if count:
        raise UseCaseError(
            "drill_rs_not_empty",
            f"{rs['name']} 仍有 {count} 个归属 Pod，请先处理后再移除（或直接重置样例）。",
            409,
        )
    with db:
        db.execute("DELETE FROM plans WHERE rs_id = ?", (rs_id,))
        db.execute("DELETE FROM replicasets WHERE id = ?", (rs_id,))
        _audit(db, True, "drill_teardown", f"已移除演练 ReplicaSet：{rs['name']}")
