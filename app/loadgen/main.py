"""开环压测服务 API。

- POST /runs                发起一次压测：立即返回轮次 ID 与计划数，后台准备并按实际起跑时刻调度
- GET  /runs                列出全部压测及汇总
- GET  /runs/{run_id}       单次压测的配置、状态与汇总（计划/实发/漏发/超时等）
- GET  /runs/{run_id}/requests  按计划时刻（seq）列出整轮明细：未到点计划 + 已产生结果

明细接口支持可选 ``limit`` / ``offset`` 切片（默认返回整轮）；整轮 JSON 在工作线程
序列化，几十万条计划也不会阻塞事件循环、影响其他轮次的发拍时序。
"""
import asyncio

from fastapi import FastAPI, HTTPException, Query, Response

from .engine import Run
from .schemas import RunConfig

app = FastAPI(
    title="开环压测服务",
    description=(
        "按固定间隔排出计划并实发请求的开环压测工具。POST /runs 立即返回轮次 ID 与计划数；"
        "后台准备整轮计划期间不阻塞同进程其他轮次，准备就绪后以实际起跑时刻锚定各拍。"
        "到点有空位就发，满了可跳过或在本间隔内等空位；"
        "发出后到时未收完响应记超时，HTTP 调用继续、结束才归还名额，迟到响应仍算超时。"
    ),
    version="1.1.0",
)

RUNS: dict[str, Run] = {}


def _get_run(run_id: str) -> Run:
    run = RUNS.get(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"run {run_id!r} not found")
    return run


@app.get("/")
def index() -> dict:
    return {
        "service": "open-loop load generator",
        "docs": "/docs",
        "endpoints": ["POST /runs", "GET /runs", "GET /runs/{id}", "GET /runs/{id}/requests"],
    }


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.post("/runs", status_code=201)
async def create_run(config: RunConfig) -> dict:
    """发起一次压测。

    立即返回轮次 ID 与计划数（响应体即轮次报告，``state`` 初始为 ``preparing``）；
    计划物化与调度在后台进行，不等待整轮时长，也不阻塞其他轮次的时间轴。
    """
    run = Run(config)
    RUNS[run.id] = run
    run.start()
    return run.report()


@app.get("/runs")
def list_runs() -> list[dict]:
    return [run.report() for run in RUNS.values()]


@app.get("/runs/{run_id}")
def get_run(run_id: str) -> dict:
    """配置、状态与汇总：计划、实发、漏发、超时、成功数及时延统计。"""
    return _get_run(run_id).report()


@app.get("/runs/{run_id}/requests")
async def get_run_requests(
    run_id: str,
    limit: int | None = Query(
        default=None, ge=1, le=100000, description="可选：最多返回条数（按 seq 顺序）；缺省返回整轮"
    ),
    offset: int = Query(default=0, ge=0, description="可选：从第几条（seq 偏移）开始返回"),
) -> Response:
    """按计划时刻（seq）列出整轮各次结果与实发时刻。

    即使轮次仍在准备中，也会返回与 ``planned_count`` 等长的完整计划视图
    （未到点为 ``pending``）；起跑后其中逐步填入实发与结果。
    """
    run = _get_run(run_id)
    # 序列化/JSON 渲染放到工作线程：36 万条明细约上百 MB，不能卡住事件循环
    body = await asyncio.to_thread(run.requests_json_bytes, limit, offset)
    return Response(content=body, media_type="application/json")
