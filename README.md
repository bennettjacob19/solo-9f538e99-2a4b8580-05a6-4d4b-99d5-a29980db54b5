# 开环压测服务 + 可调时延样例

发版前压测工具：`loadgen` 按固定间隔排出计划并向目标实发请求（开环），`target` 是响应时延可调的本地 HTTP 样例。值班员可分别核算压测端的漏发与目标端的响应耗时。

## 快速开始

```bash
docker compose up --build
# 压测服务:  http://localhost:8000/docs
# 样例服务:  http://localhost:8001/docs
```

无 Docker 时本地直跑（效果与 compose 相同的两条命令）：

```bash
pip install -r requirements.txt
uvicorn app.target.main:app --port 8001 &
uvicorn app.loadgen.main:app --port 8000 &
# 此时 target_url 用 http://localhost:8001/echo（compose 网络内用 http://target:8001/echo）
```

## 从 /docs 试跑

1. 打开 `http://localhost:8000/docs` → `POST /runs` → Try it out。
2. 请求体内置五个示例，直接选用即可：
   - **快响应**：目标 20ms 时延、名额 20 → 预期全部成功，无漏发无超时；
   - **名额占满（skip）**：目标 800ms 时延、名额仅 4、时限 0.3s → 预期大量漏发 + 超时；
   - **名额占满（wait）**：同上但等空位 → 部分请求在本间隔内等到名额后发出；
   - **两轮并发·短轮**：20 rps、30s、快响应 20ms、名额 20（复现“短轮”）；
   - **两轮并发·长轮**：100 rps × 3600s（计划数 360000）、快响应、名额 100（复现“长轮”）。
3. 用返回的 `id` 调 `GET /runs/{id}` 看汇总，`GET /runs/{id}/requests` 看逐次明细。
4. 样例服务的时延可在 `http://localhost:8001/docs` 调：`POST /config` 改全局默认，`GET /echo?delay_ms=X` 逐请求覆盖。

### 两轮并发时序核对（本次修复的场景）

`docker compose up --build` 后，在 `/docs` 先提交“**两轮并发·短轮**”，约 2 秒后再提交“**两轮并发·长轮**”，
然后用短轮返回的 `id` 调 `GET /runs/{短轮id}/requests`，检查 `actual_send_offset_seconds`：
各拍应沿 50ms 原时间轴均匀分布，长轮提交/准备期间不停顿、不集中发包、不漏发。

也可用自带脚本一键核对（仅标准库；compose 网络内默认目标名 `target`，宿主机直跑加 `--target`）：

```bash
# Docker Compose 启动后，在宿主机执行（脚本只访问 8000 端口的压测 API）
python3 scripts/verify_two_rounds.py --full-long-detail
# 本地用 uvicorn 直跑两个服务时：
python3 scripts/verify_two_rounds.py --target 'http://127.0.0.1:8001/echo?delay_ms=20' \
    --full-long-detail --json-out /tmp/two-round.json
```

脚本会断言：POST 立即返回 ID 与计划数（`state=preparing`）、提交瞬间明细即列出整轮、
短轮 400/400 实发且零漏发/超时、最大相邻发间隔 ≤200ms、无 ≥3 连发簇、发前等待 ≤150ms、
长轮前拍贴合实际起跑锚点（seq0 不背准备耗时）、长轮整轮 360000 条明细序号连续且含 pending 与结果。

单场景命令行复跑（仅标准库）：`python3 scripts/run_scenario.py '<target_url>' <rate> <duration> <max_in_flight> <timeout> <skip|wait>`

## POST /runs 起跑流程（修复说明）

**问题现象**：短轮（20 req/s 快响应）运行中，同一进程再提交长轮（100 req/s × 1 小时 = 360000 个计划）后，
短轮会停顿约 1 秒，随后把积压拍点集中发出（同一时刻十几个包的突发簇），并伴随漏发/超时。

**根因**：旧流程在后台调度任务里、以事件循环线程同步构造全部 `RequestRecord`（36 万条实测约 0.6–1.6s 纯 CPU），
期间整个事件循环被占住，同进程所有轮次的定时器与 HTTP 收发都无法推进；循环解封后短轮调度器对已过期拍点
不再 sleep、连续追拍，`_execute` 任务批量落在同一时刻，形成突发与名额挤压。同时计划锚点设在构造之前，
构造耗时被计入前几拍的发前等待；POST 响应里 `summary.planned` 还是 0、明细接口在竞态窗口可能返回空列表。

**修复后的起跑流程**（`app/loadgen/engine.py`、`app/loadgen/main.py`）：

1. `POST /runs` 只做参数校验与 `Run` 登记，**立即返回**轮次 `id`、`planned_count`（及 `state="preparing"` 的完整报告）；
2. 后台起跑任务把**整轮计划物化**（仅序号/计划偏移的轻量记录）与 **httpx 客户端构造**（含 SSL 上下文加载）
   都放到工作线程（`asyncio.to_thread` + `asyncio.gather`），事件循环在准备窗口保持空闲，
   短轮继续沿原时间轴发包；名额占满时仍按 `on_full=skip|wait` 原策略处理；
3. 计划就绪后，以**实际起跑时刻**锚定全部拍点：`planned_mono = 起跑单调钟 + seq×interval`、
   `planned_at = 起跑墙钟 + seq×interval`；准备耗时不进入时间轴，发前等待一律从各拍计划时刻算起；
4. `GET /runs/{id}/requests` 始终按 seq 返回**整轮**：准备期对未物化部分按配置合成 `pending` 视图，
   起跑后返回真实记录（未到点为 `pending`，已处理为 `in_flight/success/timeout/error/missed`）；
   序列化与 JSON 渲染放到工作线程，36 万条（约 130MB）明细也不会卡住事件循环；
   另支持可选 `?limit=&offset=` 切片（缺省仍返回整轮）。
5. 轮次状态机：`preparing → running → finished`，准备/调度异常落 `failed`（报告含 `error`）。
6. `requirements.txt` 显式加入 `sniffio>=1.3`：新版 anyio（4.16）不再传递安装 sniffio，
   而 httpcore 仍在异步锁路径软导入它；缺失时每次调用都走失败导入搜索，会在长轮启动窗口放大抖动。

## 压测参数（POST /runs）

| 字段 | 含义 |
|---|---|
| `target_url` | 目标地址 |
| `rate` | 压测速率（计划请求数/秒），间隔 = 1/rate |
| `duration_seconds` | 持续时间；计划数 = rate × duration |
| `max_in_flight` | 在途上限（并发名额） |
| `response_timeout_seconds` | 响应时限：发出后到时未收完响应即记超时 |
| `on_full` | 名额占满时：`skip` 直接跳过记漏发；`wait` 在本间隔内等空位，等不到记漏发 |
| `http_timeout_seconds` | 可选，底层 HTTP 硬超时兜底，缺省 max(30, 4×响应时限) |

## 语义约定

- **开环**：全部计划按固定间隔一次性排定（准备期物化整轮序号与偏移），各拍以**实际起跑时刻**为锚，发送情况不影响后续计划时刻。
- **起跑**：`POST /runs` 立即返回 ID 与计划数（`state=preparing`）；准备（计划物化/客户端构造）在工作线程进行、不阻塞事件循环；就绪后才锚定起跑并开始发拍。
- **到点处理**：有空位就发；满了按 `on_full` 跳过或只在本间隔内等空位；等到的按实际发出时刻记发前等待（从该拍计划时刻算起）。
- **超时**：发出后 `response_timeout_seconds` 内未收完响应记 `timeout`；HTTP 调用不中断，**结束才归还名额**，迟到的响应仍算超时（结果记入 `late_*` 字段）。
- **名额**：只在 HTTP 调用彻底结束时归还，因此慢目标会真实占住名额、挤压后续计划。
- **计时**：成功请求分开记录 `wait_before_send_ms`（实发−计划）与 `response_latency_ms`（实发→收完响应）。

## 报告

- `POST /runs` 与 `GET /runs/{id}` → 轮次报告：`id / state / planned_count / interval_seconds / started_at ...` 加汇总 `planned / sent / missed / timeout / success / error / in_flight / pending / peak_in_flight`，以及成功请求的响应耗时与发前等待统计（min/avg/max）。
- 轮次状态：`preparing`（已受理、计划准备中）→ `running`（已锚定实际起跑、调度中）→ `finished`（全部 HTTP 彻底结束）；异常为 `failed`（`error` 字段带原因）。
- `GET /runs/{id}/requests` → 按计划时刻（seq）列出**整轮**各次：状态、计划/实发时刻（相对偏移 + 墙钟）、发前等待、响应耗时、状态码、迟到结果；提交后即可见完整计划（未到点为 `pending`）。可选 `?limit=N&offset=M` 切片（默认整轮；大轮次的序列化/渲染在工作线程完成）。
- 明细记录状态取值：`pending`（未到时）、`in_flight`、`success`、`timeout`、`error`（传输层失败）、`missed`（漏发）。
- 恒等式便于核算：`planned = sent + missed`，`sent = success + timeout + error`（运行中另有 `pending/in_flight`）。

## 实测结果（本环境直跑 uvicorn，命令与 compose 完全一致）

单场景回归（修复后代码，2026-12-02 复跑；A–E 与历史基线一致）：

| 场景 | 参数 | 结果 |
|---|---|---|
| A 快响应 | 20ms 时延，rate=50，4s，名额 20，时限 2s，skip | 计划 200 / 实发 200 / 漏发 0 / 超时 0；响应耗时 avg ~24ms；发前等待 avg ~0.3–1ms；在途峰值 2 |
| B 名额占满 skip | 800ms 时延，rate=20，5s，名额 4，时限 0.3s | 计划 100 / 实发 24 / 漏发 76 / 超时 24；在途峰值 4；超时请求迟到响应 ~804–805ms 仍记 timeout（与基线逐项一致） |
| C 名额占满 wait | 同 B，on_full=wait | 实发 28 / 漏发 72 / 超时 28；峰值 4；等到空位的发前等待 max 31ms（< 间隔 50ms） |
| D 目标不可达 | http://localhost:9999，rate=5，1s | 实发 5 / error 5（ConnectError），名额正常归还，峰值 1 |
| E 等待后成功 | 120ms 时延，rate=20，3s，名额 2，时限 2s，wait | 实发 50 全成功 / 漏发 10（边界 ±1 为时序敏感）；响应耗时 avg 122.5ms；发前等待 avg 25.6ms、max 49ms（< 50ms 间隔）；峰值 2 |

两轮并发时序（短轮 20 rps × 20s = 400 计划、20ms 快响应、名额 20、skip；短轮起跑 2s 后同进程提交长轮 100 rps × 3600s = 360000 计划）：

| 指标 | 修复前（基线代码） | 修复后（最终代码） |
|---|---|---|
| 短轮最大相邻实发间隔 | **1010 ms**（正常应 ~50ms） | **97–102 ms**（仅长轮提交瞬间一次性抖动） |
| 突发簇（≥3 个发送间隔 ≤5ms） | 15 个 seq（51–65）同一时刻发出，另有 4 连簇 | **0** |
| 短轮发前等待 max | 936 ms | 61–70 ms（avg ~0.7–3ms） |
| 短轮漏发 / 超时 / 错误 | 漏发 34、超时 14（含突发后名额/循环阻塞连锁） | **0 / 0 / 0，400 全成功** |
| 长轮前拍锚点漂移 / seq0 等待 | 锚点在计划构造前，准备耗时计入前拍（数百 ms 级追拍突发） | 漂移 ≤1–5ms，seq0 等待 0–3ms |
| 长轮整轮明细 | — | 360000 条序号连续；核对时含 ~35.8 万 `pending` 与已产生 `success/in_flight`；129.8MB JSON 经工作线程渲染 ~4.1s，期间服务健康检查 2ms |
| `POST /runs` 延迟 | 响应体 `summary.planned=0`（记录尚未构造） | 26–68ms 返回，`state=preparing`、`planned_count` 与 `summary.planned` 立即正确 |

自动化核对：`scripts/verify_two_rounds.py --full-long-detail` 在最终代码上 **29/29 项通过（退出码 0）**；
另有 5 项 pytest 契约/隔离测试（OpenAPI 示例、立即返回与整轮明细、分页、404/422、准备期合成视图、
TestClient 同进程两轮隔离）全部通过。对照实验还确认：缺少 `sniffio` 时同样场景会复现 ~220–274ms
抖动与小突发（33/36），安装/声明 `sniffio` 后恢复 36/36——故 `requirements.txt` 已显式加入该依赖。

核对均通过：`planned = sent + missed`、`sent = success + timeout + error`、`peak_in_flight ≤ max_in_flight`。

## 文件结构

```
app/loadgen/engine.py   调度引擎：受理/准备起跑流程、计划排布、名额池、超时判定、记录与明细序列化
app/loadgen/main.py     压测服务 API（立即返回 ID/计划数；明细线程序列化 + limit/offset）
app/loadgen/schemas.py  参数模型（含 /docs 五个示例，含两轮并发场景）
app/target/main.py      可调时延样例服务
scripts/run_scenario.py       单场景试跑/核对脚本（仅标准库）
scripts/verify_two_rounds.py  两轮并发关键时序与明细核对脚本（仅标准库，退出码即结论）
Dockerfile / docker-compose.yml
```

## 环境与验证说明、待补项

- 本沙箱**没有 Docker 守护进程也无 docker CLI/权限**（`docker: command not found`，容器内 `CapEff=0`、
  无 `/var/run/docker.sock`），因此未能实际 `docker compose up`。已做的等价验证：
  1. 用 Compose v2.32.4 原生解析器执行 `docker compose -f docker-compose.yml config`，退出码 0，
     两个服务的构建上下文、命令、端口、健康检查、`depends_on: service_healthy` 均正确渲染；
  2. 按 `docker-compose.yml` 中**完全相同的 uvicorn 命令**（`--host 0.0.0.0 --port 8000/8001`）
     在本机启动两服务，并按 `requirements.txt` 安装依赖后跑通 A–E 回归与两轮核对脚本；
  3. 建议在有 Docker 的机器上执行 `docker compose up --build`，打开 `/docs` 按五个示例中的
     “短轮/长轮”各提交一次，再用 `scripts/verify_two_rounds.py`（compose 网络默认目标名 `target`）复核。
- 运行历史仅存内存、无保留期与清理；无中途取消接口（DELETE /runs/{id}）；长轮持续一小时会在内存保留 36 万条明细（约百 MB 级）。
- 仅支持 GET、无自定义请求头/请求体；压测目标鉴权、POST 压测需扩展。
- 无速率突变/爬坡（ramp-up）计划，无分位数（p95/p99）统计，目前只有 min/avg/max。
- 高并发（>数千 RPS）未压测过；如需大规模，建议多 worker 或分布式改造（注意多 worker 下内存 Run 注册表不共享）。
- 事件循环仍可能被极端环境（CPU 抢占、GC、宿主内存压力）带来几十毫秒级抖动；当前起跑路径的同步重活
  已全部移出事件循环，若未来计划规模更大，可进一步把明细改为分页/流式存储或把计划构造分块让出 GIL。
