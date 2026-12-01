"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction.

调度时段（窗口）的消费额度在这里真正约束租约领取：
- 窗口先登记目标队列、起止时刻与消费额度；
- 领取前必须申请与窗口队列一致、且在窗口起止内的「窗口放行凭证」；
- 只有目标队列与窗口一致的领取才占用该窗口额度，队列之间不能挪借；
- 回执在 done 0→1 的唯一一次结算中归还额度，重复回执幂等、不重复退款；
- 凭证、占额、结算都留痕，值班人可追到同一业务编号在哪个窗口用谁的额度办理。
"""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

LEASE_SECONDS = 60


class Delivery(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    queue: str | None = Field(default=None, alias="目标队列", max_length=100)


class WindowDefinition(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    code: str = Field(alias="窗口编号", min_length=1, max_length=100)
    queue: str = Field(alias="目标队列", min_length=1, max_length=100)
    starts_at: float = Field(alias="窗口起点")
    ends_at: float = Field(alias="窗口终点")
    quota: int = Field(alias="消费额度", ge=1)

    @model_validator(mode="after")
    def _check_range(self):
        if self.ends_at <= self.starts_at:
            raise ValueError("窗口终点必须晚于窗口起点")
        return self


class WindowPassRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    window_code: str = Field(alias="窗口编号", min_length=1, max_length=100)
    queue: str = Field(alias="目标队列", min_length=1, max_length=100)


class Lease(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    permit: str | None = Field(default=None, alias="窗口凭证", max_length=100)


class Receipt(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    token: str = Field(min_length=1, max_length=100)
    window_code: str | None = Field(default=None, alias="窗口编号", max_length=100)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS dispatch_windows (id INTEGER PRIMARY KEY, code TEXT UNIQUE NOT NULL, queue TEXT NOT NULL, starts_at REAL NOT NULL, ends_at REAL NOT NULL, quota INTEGER NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS window_permits (code TEXT PRIMARY KEY, window_id INTEGER NOT NULL, window_code TEXT NOT NULL, queue TEXT NOT NULL, issued_at REAL NOT NULL, status TEXT NOT NULL, used_by_delivery INTEGER, used_at REAL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS quota_settlements (id INTEGER PRIMARY KEY, delivery_id INTEGER NOT NULL, window_id INTEGER NOT NULL, token TEXT NOT NULL, settled_at REAL NOT NULL, UNIQUE(delivery_id, window_id))"
            )
            # 旧库补列：新库无此列时安全加上，重复列忽略。
            for column in ("queue TEXT", "window_id INTEGER"):
                try:
                    conn.execute(f"ALTER TABLE deliveries ADD COLUMN {column}")
                except sqlite3.OperationalError as exc:
                    if "duplicate column" not in str(exc).lower():
                        raise
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def window_state(row, now):
    if now < row["starts_at"]:
        return "未开始"
    if now >= row["ends_at"]:
        return "已关窗"
    return "开放中"


def window_usage(conn, window_id):
    """返回 (额度, 占额中租约数, 已结算次数)。占额只数本窗口未完成的领取。"""
    quota = conn.execute(
        "SELECT quota FROM dispatch_windows WHERE id=?", (window_id,)
    ).fetchone()[0]
    used = conn.execute(
        "SELECT COUNT(*) FROM deliveries WHERE window_id=? AND done=0", (window_id,)
    ).fetchone()[0]
    settled = conn.execute(
        "SELECT COUNT(*) FROM quota_settlements WHERE window_id=?", (window_id,)
    ).fetchone()[0]
    return quota, used, settled


def window_public(conn, row, now):
    quota, used, settled = window_usage(conn, row["id"])
    return {
        "窗口编号": row["code"],
        "目标队列": row["queue"],
        "窗口起点": row["starts_at"],
        "窗口终点": row["ends_at"],
        "消费额度": quota,
        "占额中": used,
        "已结算": settled,
        "状态": window_state(row, now),
    }


def locate_window(conn, code):
    return conn.execute(
        "SELECT * FROM dispatch_windows WHERE code=?", (code,)
    ).fetchone()


def require_open_window(conn, code, now):
    window = locate_window(conn, code)
    if window is None:
        raise HTTPException(404, f"调度时段 {code} 尚未登记")
    if not (window["starts_at"] <= now < window["ends_at"]):
        raise HTTPException(
            409,
            f"调度时段 {code} 当前状态为{window_state(window, now)}，窗口起止条件不满足",
        )
    return window


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
        **{
            key: row[key]
            for key in ("目标队列", "窗口编号")
            if key in row.keys() and row[key] is not None
        },
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message,queue) VALUES (?,?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, item.queue),
        )
        row = conn.execute(
            "SELECT d.*, w.code AS 窗口编号, d.queue AS 目标队列 "
            "FROM deliveries d LEFT JOIN dispatch_windows w ON w.id=d.window_id "
            "WHERE d.reference=?",
            (item.reference,),
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        if item.queue is not None and row["queue"] != item.queue:
            raise HTTPException(409, "该业务编号已登记到另一目标队列，不能改投")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT d.*, w.code AS 窗口编号, d.queue AS 目标队列 "
                "FROM deliveries d LEFT JOIN dispatch_windows w ON w.id=d.window_id "
                "ORDER BY d.id DESC LIMIT 100"
            )
        ]


@router.post("/windows")
def register_window(item: WindowDefinition):
    with database() as conn:
        existing = locate_window(conn, item.code)
        if existing is not None:
            active = conn.execute(
                "SELECT COUNT(*) FROM deliveries WHERE window_id=? AND done=0",
                (existing["id"],),
            ).fetchone()[0]
            if active:
                raise HTTPException(409, "窗口仍有占额中的租约，不能变更登记")
        conn.execute(
            "INSERT INTO dispatch_windows(code,queue,starts_at,ends_at,quota) VALUES (?,?,?,?,?) "
            "ON CONFLICT(code) DO UPDATE SET queue=excluded.queue, starts_at=excluded.starts_at, "
            "ends_at=excluded.ends_at, quota=excluded.quota",
            (item.code, item.queue, item.starts_at, item.ends_at, item.quota),
        )
        window = locate_window(conn, item.code)
        return window_public(conn, window, time.time())


@router.get("/windows")
def list_windows():
    now = time.time()
    with database() as conn:
        return [
            window_public(conn, row, now)
            for row in conn.execute(
                "SELECT * FROM dispatch_windows ORDER BY starts_at, id"
            )
        ]


@router.post("/windows/pass")
def issue_pass(item: WindowPassRequest):
    """签发窗口放行凭证：队列必须与窗口登记一致，且当前处于窗口起止之内。"""
    now = time.time()
    with database() as conn:
        window = require_open_window(conn, item.window_code, now)
        if window["queue"] != item.queue:
            raise HTTPException(
                409,
                f"凭证目标队列 {item.queue} 与窗口 {item.window_code} 登记队列 "
                f"{window['queue']} 不一致，不能占用该窗口额度",
            )
        _, used, _ = window_usage(conn, window["id"])
        if used >= window["quota"]:
            raise HTTPException(
                409, f"窗口 {item.window_code} 消费额度 {window['quota']} 已占满"
            )
        permit_code = uuid4().hex
        conn.execute(
            "INSERT INTO window_permits(code,window_id,window_code,queue,issued_at,status) "
            "VALUES (?,?,?,?,?,?)",
            (
                permit_code,
                window["id"],
                window["code"],
                window["queue"],
                now,
                "有效",
            ),
        )
        return {
            "窗口凭证": permit_code,
            "窗口编号": window["code"],
            "目标队列": window["queue"],
            "签发时刻": now,
            "状态": "有效",
        }


@router.get("/windows/pass")
def list_passes(window_code: str | None = None):
    with database() as conn:
        sql = (
            "SELECT code,window_code,queue,issued_at,status,used_by_delivery,used_at "
            "FROM window_permits"
        )
        params = ()
        if window_code is not None:
            sql += " WHERE window_code=?"
            params = (window_code,)
        sql += " ORDER BY issued_at, rowid"
        return [
            {
                "窗口凭证": row["code"],
                "窗口编号": row["window_code"],
                "目标队列": row["queue"],
                "签发时刻": row["issued_at"],
                "状态": row["status"],
                "使用投递": row["used_by_delivery"],
                "使用时刻": row["used_at"],
            }
            for row in conn.execute(sql, params)
        ]


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        if item.permit is None:
            # 无窗口队列的历史投递保留原领取路径；带目标队列的投递必须凭凭证领取。
            row = conn.execute(
                "SELECT id FROM deliveries WHERE done=0 AND queue IS NULL "
                "AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                raise HTTPException(409, "暂时没有可领取的投递")
            token = uuid4().hex
            conn.execute(
                "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
                (item.worker, token, now + LEASE_SECONDS, row["id"]),
            )
            return dict(id=row["id"], token=token, expires=now + LEASE_SECONDS)

        permit = conn.execute(
            "SELECT * FROM window_permits WHERE code=?", (item.permit,)
        ).fetchone()
        if permit is None:
            raise HTTPException(409, "窗口放行凭证不存在，不能发放租约")
        if permit["status"] != "有效":
            raise HTTPException(
                409, f"窗口放行凭证已是{permit['status']}状态，不能重复领取"
            )
        window = require_open_window(conn, permit["window_code"], now)
        if window["id"] != permit["window_id"] or window["queue"] != permit["queue"]:
            raise HTTPException(409, "凭证与窗口登记的队列条件不一致")
        _, used, _ = window_usage(conn, window["id"])
        if used >= window["quota"]:
            raise HTTPException(
                409,
                f"窗口 {window['code']} 额度已占满，请等待本窗口回执释放额度",
            )
        row = conn.execute(
            "SELECT id FROM deliveries WHERE done=0 AND queue=? "
            "AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
            (window["queue"], now),
        ).fetchone()
        if row is None:
            raise HTTPException(
                409,
                f"目标队列 {window['queue']} 暂时没有可领取的投递，凭证保留有效",
            )
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=?,window_id=? WHERE id=?",
            (item.worker, token, now + LEASE_SECONDS, window["id"], row["id"]),
        )
        conn.execute(
            "UPDATE window_permits SET status='已使用', used_by_delivery=?, used_at=? "
            "WHERE code=?",
            (row["id"], now, item.permit),
        )
        return {
            "id": row["id"],
            "token": token,
            "expires": now + LEASE_SECONDS,
            "窗口凭证": item.permit,
            "窗口编号": window["code"],
            "目标队列": window["queue"],
        }


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute(
            "SELECT d.*, w.code AS window_code FROM deliveries d "
            "LEFT JOIN dispatch_windows w ON w.id=d.window_id WHERE d.id=?",
            (job_id,),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        if receipt.window_code is not None and (
            row["window_code"] is None or row["window_code"] != receipt.window_code
        ):
            raise HTTPException(
                409,
                f"回执窗口编号 {receipt.window_code} 与该租约占额时段 "
                f"{row['window_code']} 不一致",
            )
        if row["done"]:
            # 回执重试：结算早已完成，幂等返回，绝不二次归还窗口额度。
            return {
                "id": job_id,
                "state": "已完成",
                "结算": "重复回执已忽略，窗口额度未重复归还",
                "窗口编号": row["window_code"],
            }
        now = time.time()
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        settlement = None
        if row["window_id"] is not None:
            conn.execute(
                "INSERT INTO quota_settlements(delivery_id,window_id,token,settled_at) "
                "VALUES (?,?,?,?)",
                (job_id, row["window_id"], receipt.token, now),
            )
            settlement = "额度已归还窗口"
        return {
            "id": job_id,
            "state": "已完成",
            "结算": settlement or "投递已完成",
            "窗口编号": row["window_code"],
        }
