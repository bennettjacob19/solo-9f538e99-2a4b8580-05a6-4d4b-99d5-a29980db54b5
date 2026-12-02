"""开环压测调度引擎。

核心语义：
- 按固定间隔（1/速率）在持续时间内排出全部计划时刻，后续计划时刻不受发送情况影响（开环）；
- 到点有空位就发；满了按策略 skip（直接漏发）或 wait（在本间隔内等空位，等不到漏发）；
- 发出后在响应时限内未收完响应记超时；HTTP 调用继续，结束才归还名额，迟到的响应仍算超时；
- 成功请求分开记录发前等待（实发时刻-计划时刻）和响应耗时（实发到收完响应）。

起跑流程（POST /runs 的修复点）：
- ``Run`` 创建后立即登记并可返回 ``id`` / ``planned_count``，状态为 ``preparing``；
- 后台起跑任务先在**工作线程**中物化整轮计划（几十万条记录的 CPU 构造不阻塞事件循环，
  因此同进程内其他轮次的时间轴不受影响）；
- 计划就绪后，以**实际起跑时刻**锚定全部拍点（``started_at`` / ``_start_mono``），
  准备耗时不计入任何计划时刻；发前等待一律从各拍的计划时刻算起；
- 明细接口在准备期间也能按序号返回整轮计划（未物化部分按配置合成 pending 视图），
  起跑后则返回真实记录：既包含未到点的 pending 计划，也包含已产生的结果。
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from statistics import fmean

import httpx

from .schemas import OnFullPolicy, RunConfig

logger = logging.getLogger("loadgen.engine")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _r(value: float | None, ndigits: int = 3) -> float | None:
    return round(value, ndigits) if value is not None else None


def _stats(values: list[float]) -> dict | None:
    if not values:
        return None
    return {
        "count": len(values),
        "min": round(min(values), 3),
        "avg": round(fmean(values), 3),
        "max": round(max(values), 3),
    }


# 轮次生命周期状态
STATE_PREPARING = "preparing"  # 已受理，正在物化计划，尚未锚定起跑时刻
STATE_RUNNING = "running"  # 已按实际起跑时刻排定各拍，调度循环进行中
STATE_FINISHED = "finished"  # 全部计划处理完毕且所有 HTTP 调用彻底结束
STATE_FAILED = "failed"  # 起跑/调度发生未预期异常


class SlotPool:
    """在途名额池。名额只在 HTTP 调用彻底结束时归还。"""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self.in_use = 0
        self.peak = 0
        self._cond = asyncio.Condition()

    def _take(self) -> None:
        self.in_use += 1
        self.peak = max(self.peak, self.in_use)

    def try_acquire_now(self) -> bool:
        """到点立即抢名额：有空位就占，没有就返回 False。"""
        if self.in_use < self.capacity:
            self._take()
            return True
        return False

    async def acquire_within(self, timeout: float) -> bool:
        """在 timeout 秒内等一个空位：等到就占名额，超时返回 False。"""
        if self.try_acquire_now():
            return True
        if timeout <= 0:
            return False
        try:
            async with self._cond:
                await asyncio.wait_for(
                    self._cond.wait_for(lambda: self.in_use < self.capacity),
                    timeout,
                )
                self._take()
                return True
        except asyncio.TimeoutError:
            return False

    async def release(self) -> None:
        async with self._cond:
            self.in_use -= 1
            self._cond.notify()


@dataclass
class HttpOutcome:
    ok: bool
    latency_ms: float
    status_code: int | None = None
    error: str | None = None


@dataclass
class RequestRecord:
    """单次计划请求的记录。"""

    seq: int
    planned_offset: float  # 计划时刻，相对轮次实际起跑时刻的秒数
    planned_at: datetime | None = None  # 计划时刻（墙钟）；到拍时回填，未来拍由序列化按锚点推导
    planned_mono: float = 0.0  # 计划时刻（单调钟，内部调度用）；到拍时回填
    status: str = "pending"  # pending/in_flight/success/timeout/error/missed
    actual_send_offset: float | None = None  # 实发时刻，相对实际起跑时刻的秒数
    actual_send_at: datetime | None = None
    wait_before_send_ms: float | None = None  # 发前等待 = 实发时刻 - 计划时刻
    response_latency_ms: float | None = None  # 响应耗时 = 实发到收完响应
    status_code: int | None = None
    error: str | None = None
    # 超时后 HTTP 调用仍在继续，迟到结果只作信息记录，状态保持 timeout
    late_response_received: bool | None = None
    late_response_latency_ms: float | None = None
    late_status_code: int | None = None
    late_error: str | None = None

    def to_dict(self, planned_at: datetime | None = None) -> dict:
        """序列化明细。``planned_at`` 可由 Run 按实际起跑锚点统一推导。"""
        pa = planned_at if planned_at is not None else self.planned_at
        return {
            "seq": self.seq,
            "planned_offset_seconds": round(self.planned_offset, 6),
            "planned_at": pa.isoformat() if pa is not None else None,
            "status": self.status,
            "actual_send_offset_seconds": _r(self.actual_send_offset, 6),
            "actual_send_at": self.actual_send_at.isoformat() if self.actual_send_at else None,
            "wait_before_send_ms": _r(self.wait_before_send_ms),
            "response_latency_ms": _r(self.response_latency_ms),
            "status_code": self.status_code,
            "error": self.error,
            "late_response_received": self.late_response_received,
            "late_response_latency_ms": _r(self.late_response_latency_ms),
            "late_status_code": self.late_status_code,
            "late_error": self.late_error,
        }


class Run:
    """一次压测：受理即返回，后台准备并按实际起跑时刻调度全部记录。"""

    def __init__(self, config: RunConfig) -> None:
        self.id = uuid.uuid4().hex[:12]
        self.config = config
        self.interval = 1.0 / config.rate
        self.planned_count = max(1, int(round(config.duration_seconds * config.rate)))
        self.slots = SlotPool(config.max_in_flight)
        self.state = STATE_PREPARING  # preparing -> running -> finished / failed
        self.error: str | None = None
        self.created_at = _utcnow()
        self.started_at: datetime | None = None  # 实际起跑（锚定各拍）的墙钟
        self.finished_at: datetime | None = None
        self.scheduler_done = False
        # 计划记录：准备阶段在工作线程中整体构造后一次性赋值
        self.records: list[RequestRecord] = []
        self._start_mono = 0.0  # 实际起跑锚点（单调钟）
        # 硬超时兜底：防止目标永不响应导致名额永不归还
        self.hard_timeout = config.http_timeout_seconds or max(
            30.0, 4.0 * config.response_timeout_seconds
        )
        # HTTP 客户端在后台准备阶段于工作线程构造（SSL 上下文加载是几十毫秒的同步 CPU 工作，
        # 不能放在 POST 处理/事件循环线程上，否则会顶慢同进程其他轮次的拍点）
        self._client: httpx.AsyncClient | None = None
        self._task: asyncio.Task | None = None

    def _make_client(self) -> httpx.AsyncClient:
        """构造 HTTP 客户端（纯同步初始化，可在工作线程执行）。

        连接池/锁在首次异步使用时才绑定到运行中的事件循环，因此跨线程构造、
        在事件循环线程上使用与关闭是安全的。
        """
        return httpx.AsyncClient(
            timeout=httpx.Timeout(self.hard_timeout),
            limits=httpx.Limits(
                max_connections=max(100, self.config.max_in_flight),
                max_keepalive_connections=max(100, self.config.max_in_flight),
            ),
        )

    # ---- 起跑流程 -------------------------------------------------------

    def start(self) -> None:
        """启动后台起跑任务（兼容旧调用名）。"""
        self._task = asyncio.create_task(self._startup())

    def _build_plan(self) -> list[RequestRecord]:
        """在工作线程中物化整轮计划骨架（仅序号与计划偏移，不含时钟/结果）。

        几十万条记录的 dataclass 构造是纯 CPU 工作；放到线程里执行，
        事件循环线程上其他轮次的调度与 HTTP 收发不会被卡住。
        """
        interval = self.interval
        return [
            RequestRecord(seq=i, planned_offset=i * interval)
            for i in range(self.planned_count)
        ]

    async def _startup(self) -> None:
        """准备 -> 锚定实际起跑时刻 -> 开环调度 -> 收尾。"""
        # 计划物化与 HTTP 客户端构造都是同步 CPU/初始化工作，一并放到工作线程，
        # 事件循环线程在整个准备窗口内保持空闲，其他轮次的拍点不受影响。
        try:
            records, client = await asyncio.gather(
                asyncio.to_thread(self._build_plan),
                asyncio.to_thread(self._make_client),
            )
        except Exception as exc:  # 准备失败不应拖垮服务进程
            self.state = STATE_FAILED
            self.error = f"prepare failed: {type(exc).__name__}: {exc}"
            logger.exception("run %s preparation failed", self.id)
            await self._aclose_client()
            return

        # 计划就绪：以“此刻”为实际起跑时刻锚定全部拍点。准备耗时不进入时间轴。
        loop = asyncio.get_running_loop()
        self.records = records
        self._client = client
        self.started_at = _utcnow()
        self._start_mono = loop.time()
        self.state = STATE_RUNNING

        in_flight: set[asyncio.Task] = set()
        try:
            for rec in records:
                # 各拍计划时刻一律从实际起跑锚点 + 序号×间隔推导
                planned_mono = self._start_mono + rec.planned_offset
                rec.planned_mono = planned_mono
                rec.planned_at = self.started_at + timedelta(seconds=rec.planned_offset)
                # 睡到计划时刻；若已晚点则立即处理，后续计划时刻照旧（开环）
                remaining = planned_mono - loop.time()
                if remaining > 0:
                    await asyncio.sleep(remaining)
                if await self._take_slot(rec, planned_mono):
                    task = asyncio.create_task(self._execute(rec))
                    in_flight.add(task)
                    task.add_done_callback(in_flight.discard)
                else:
                    rec.status = "missed"
            self.scheduler_done = True
            # 等所有已发请求彻底结束（含超时后仍在进行的 HTTP 调用）
            if in_flight:
                await asyncio.gather(*in_flight, return_exceptions=True)
            self.finished_at = _utcnow()
            self.state = STATE_FINISHED
        except Exception as exc:
            self.state = STATE_FAILED
            self.error = f"schedule failed: {type(exc).__name__}: {exc}"
            logger.exception("run %s scheduler failed", self.id)
        finally:
            await self._aclose_client()

    async def _aclose_client(self) -> None:
        client = self._client
        if client is None:
            return
        try:
            await client.aclose()
        except Exception:
            logger.debug("run %s http client close error", self.id, exc_info=True)

    async def _take_slot(self, rec: RequestRecord, planned_mono: float) -> bool:
        """到点抢名额：有空位就发；满了按策略跳过或在本间隔内等空位。"""
        if self.slots.try_acquire_now():
            return True
        if self.config.on_full == OnFullPolicy.skip:
            return False
        loop = asyncio.get_running_loop()
        deadline = planned_mono + self.interval  # 只在本间隔内等
        return await self.slots.acquire_within(deadline - loop.time())

    async def _execute(self, rec: RequestRecord) -> None:
        loop = asyncio.get_running_loop()
        send_mono = loop.time()
        rec.status = "in_flight"
        rec.actual_send_offset = send_mono - self._start_mono
        rec.actual_send_at = self.started_at + timedelta(seconds=rec.actual_send_offset)
        # 发前等待从该拍的计划时刻算起（计划时刻锚定实际起跑）
        rec.wait_before_send_ms = max(0.0, (send_mono - rec.planned_mono) * 1000.0)
        http_task = asyncio.create_task(self._do_http())
        done, _ = await asyncio.wait(
            {http_task}, timeout=self.config.response_timeout_seconds
        )
        if http_task in done:
            # 时限内收完响应，归还名额
            self._apply(rec, http_task.result())
            await self.slots.release()
            return
        # 到时未收完：记超时；HTTP 调用继续，结束才归还名额，迟到响应仍算超时
        rec.status = "timeout"
        try:
            outcome = await http_task
            rec.late_response_received = outcome.ok
            rec.late_response_latency_ms = outcome.latency_ms
            rec.late_status_code = outcome.status_code
            rec.late_error = outcome.error
        finally:
            await self.slots.release()

    async def _do_http(self) -> HttpOutcome:
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        try:
            resp = await self._client.get(self.config.target_url)
            return HttpOutcome(
                ok=True,
                latency_ms=(loop.time() - t0) * 1000.0,
                status_code=resp.status_code,
            )
        except Exception as exc:  # 连接失败、硬超时等传输层错误
            return HttpOutcome(
                ok=False,
                latency_ms=(loop.time() - t0) * 1000.0,
                error=f"{type(exc).__name__}: {exc}",
            )

    @staticmethod
    def _apply(rec: RequestRecord, outcome: HttpOutcome) -> None:
        rec.response_latency_ms = outcome.latency_ms
        if outcome.ok:
            rec.status = "success"
            rec.status_code = outcome.status_code
        else:
            rec.status = "error"
            rec.error = outcome.error

    # ---- 报告与明细 ----------------------------------------------------

    def _planned_wall_at(self, seq: int, planned_offset: float) -> datetime:
        """推导某拍的墙钟计划时刻：优先实际起跑锚点，准备期回退到创建时刻。"""
        base = self.started_at or self.created_at
        return base + timedelta(seconds=planned_offset)

    def _record_dict(self, rec: RequestRecord) -> dict:
        planned_at = rec.planned_at
        if planned_at is None:
            planned_at = self._planned_wall_at(rec.seq, rec.planned_offset)
        return rec.to_dict(planned_at=planned_at)

    def request_dicts(self, limit: int | None = None, offset: int = 0) -> list[dict]:
        """按序号返回明细字典。

        - 计划已物化：返回真实记录（含未到点 pending 与已产生结果），可按 limit/offset 切片；
        - 仍在准备：按配置合成整轮 pending 计划，保证接口始终列出完整一轮。
        该方法为纯 CPU/序列化工作，应由调用方放到工作线程执行。
        """
        total = self.planned_count
        offset = max(0, offset)
        if limit is not None:
            limit = max(0, min(limit, total - offset))

        records = self.records
        if len(records) >= total:
            chunk = records[offset:] if limit is None else records[offset : offset + limit]
            return [self._record_dict(rec) for rec in chunk]

        # 准备中：合成 [offset, offset+limit) （未指定 limit 即整轮）
        end = total if limit is None else min(total, offset + limit)
        dicts: list[dict] = []
        for seq in range(offset, end):
            planned_offset = seq * self.interval
            skeleton = RequestRecord(seq=seq, planned_offset=planned_offset)
            dicts.append(
                skeleton.to_dict(planned_at=self._planned_wall_at(seq, planned_offset))
            )
        return dicts

    def requests_json_bytes(self, limit: int | None = None, offset: int = 0) -> bytes:
        """把明细序列化为 JSON 字节（在工作线程中调用，避免大轮次阻塞事件循环）。"""
        dicts = self.request_dicts(limit=limit, offset=offset)
        return json.dumps(
            dicts, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")

    def summary(self) -> dict:
        counts: dict[str, int] = {}
        for rec in self.records:
            counts[rec.status] = counts.get(rec.status, 0) + 1
        # 尚未物化的计划全部视为 pending，保证提交瞬间 planned 即等于计划数
        unmaterialized = max(0, self.planned_count - len(self.records))
        if unmaterialized:
            counts["pending"] = counts.get("pending", 0) + unmaterialized
        sent = sum(counts.get(s, 0) for s in ("in_flight", "success", "timeout", "error"))
        latencies = [
            rec.response_latency_ms
            for rec in self.records
            if rec.status == "success" and rec.response_latency_ms is not None
        ]
        waits = [
            rec.wait_before_send_ms
            for rec in self.records
            if rec.wait_before_send_ms is not None
        ]
        return {
            "planned": self.planned_count,
            "sent": sent,
            "missed": counts.get("missed", 0),
            "timeout": counts.get("timeout", 0),
            "success": counts.get("success", 0),
            "error": counts.get("error", 0),
            "in_flight": counts.get("in_flight", 0),
            "pending": counts.get("pending", 0),
            "peak_in_flight": self.slots.peak,
            "response_latency_ms": _stats(latencies),
            "wait_before_send_ms": _stats(waits),
        }

    def brief(self) -> dict:
        return {
            "id": self.id,
            "state": self.state,
            "error": self.error,
            "created_at": self.created_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "planned_count": self.planned_count,
            "interval_seconds": round(self.interval, 6),
            "hard_timeout_seconds": self.hard_timeout,
            "config": self.config.model_dump(),
        }

    def report(self) -> dict:
        rep = self.brief()
        rep["summary"] = self.summary()
        return rep
