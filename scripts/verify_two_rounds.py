#!/usr/bin/env python3
"""两轮并发时序核对脚本（仅标准库）。

复现并核对本次修复的场景：
  短轮：20 req/s 打到快响应样例（delay_ms=20）；
  间隔 --gap 秒后，同一压测进程再提交长轮：100 req/s × 3600 s（计划 360000 条）。

核对项：
  1. POST /runs 立即返回 id 与 planned_count，初始 state=preparing；
  2. 提交后立刻 GET /runs/{id}/requests 即按 seq 列出整轮计划；
  3. 短轮实发时刻保持 ~1/rate 的原时间轴：无长停顿、无 >=3 连发簇、发前等待有界、零漏发；
  4. 长轮前几拍以实际起跑时刻为锚（实发-计划漂移很小，seq0 不背准备耗时）；
  5. 可选 --full-long-detail：拉取长轮整轮明细，核对 360000 条序号连续且含 pending 与结果。

用法（Docker Compose 启动后，在宿主机执行；compose 网络内目标名是 target）：
  python3 scripts/verify_two_rounds.py
本地直跑 uvicorn 时把目标改成回环地址：
  python3 scripts/verify_two_rounds.py --target http://127.0.0.1:8001/echo?delay_ms=20
退出码 0 表示全部关键核对通过。
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
from collections import Counter


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="核对短轮/长轮并发下的起跑时序与明细")
    p.add_argument("--base", default="http://localhost:8000", help="压测服务地址（默认 %(default)s）")
    p.add_argument(
        "--target",
        default="http://target:8001/echo?delay_ms=20",
        help="目标样例地址；compose 内用 http://target:8001，本地直跑用 http://127.0.0.1:8001",
    )
    p.add_argument("--short-duration", type=float, default=20.0, help="短轮持续秒数（默认 20）")
    p.add_argument("--gap", type=float, default=2.0, help="短轮起跑后多久提交长轮（默认 2s）")
    p.add_argument("--full-long-detail", action="store_true", help="额外拉取长轮 36 万条整轮明细")
    p.add_argument("--json-out", default=None, help="把完整核对结果写入该 JSON 文件")
    p.add_argument("--max-gap-ms", type=float, default=200.0, help="短轮相邻实发最大间隔阈值")
    p.add_argument("--max-wait-ms", type=float, default=150.0, help="短轮发前等待上限阈值")
    return p.parse_args()


class Checker:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.failures: list[str] = []

    def check(self, name: str, ok: bool, detail: object = "") -> None:
        self.checks.append({"name": name, "ok": bool(ok), "detail": str(detail)})
        print(f"[{'PASS' if ok else 'FAIL'}] {name} :: {detail}")
        if not ok:
            self.failures.append(f"{name}: {detail}")


def call(base: str, method: str, path: str, payload: dict | None = None, timeout: int = 120):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    t0 = time.perf_counter()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    return json.loads(raw), (time.perf_counter() - t0) * 1000.0, len(raw)


def wait_health(base: str, timeout_s: float = 30.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            if call(base, "GET", "/healthz", timeout=3)[0].get("status") == "ok":
                return
        except Exception:
            time.sleep(0.5)
    raise SystemExit(f"loadgen not healthy at {base}")


def timeline_stats(reqs: list[dict]) -> dict:
    sends = sorted(
        (r["actual_send_offset_seconds"], r["seq"], r["wait_before_send_ms"])
        for r in reqs
        if r["actual_send_offset_seconds"] is not None
    )
    offsets = [s[0] for s in sends]
    deltas = [(b - a) * 1000.0 for a, b in zip(offsets, offsets[1:])]
    clusters: list[list] = []
    cur = [sends[0]] if sends else []
    for prev, cur_s in zip(sends, sends[1:]):
        if (cur_s[0] - prev[0]) * 1000.0 <= 5.0:
            cur.append(cur_s)
        else:
            clusters.append(cur)
            cur = [cur_s]
    if cur:
        clusters.append(cur)
    bursts = [c for c in clusters if len(c) >= 3]
    return {
        "sends": len(sends),
        "delta_max_ms": round(max(deltas), 2) if deltas else None,
        "delta_avg_ms": round(sum(deltas) / len(deltas), 2) if deltas else None,
        "burst_clusters": [{"size": len(c), "at_s": round(c[0][0], 3), "seqs": [x[1] for x in c]}
                           for c in bursts],
        "max_wait_ms": max((r["wait_before_send_ms"] or 0.0) for r in reqs),
    }


def main() -> int:
    args = parse_args()
    chk = Checker()
    wait_health(args.base)
    interval = 1.0 / 20.0
    short_planned = int(round(args.short_duration * 20))

    short_payload = {
        "target_url": args.target, "rate": 20.0, "duration_seconds": args.short_duration,
        "max_in_flight": 20, "response_timeout_seconds": 2.0, "on_full": "skip",
    }
    long_payload = {
        "target_url": args.target, "rate": 100.0, "duration_seconds": 3600.0,
        "max_in_flight": 100, "response_timeout_seconds": 5.0, "on_full": "skip",
    }

    # 1) 短轮受理
    sr, short_post_ms, _ = call(args.base, "POST", "/runs", short_payload, timeout=30)
    sid = sr["id"]
    chk.check("短轮 POST 返回 id", bool(sid), sid)
    chk.check(f"短轮 planned_count={short_planned}", sr.get("planned_count") == short_planned,
              sr.get("planned_count"))
    chk.check("短轮响应 summary.planned 即计划数", sr["summary"]["planned"] == short_planned,
              sr["summary"]["planned"])
    chk.check("短轮初始 state=preparing", sr.get("state") == "preparing", sr.get("state"))

    reqs0, _, _ = call(args.base, "GET", f"/runs/{sid}/requests")
    chk.check("提交后明细立即列出整轮", len(reqs0) == short_planned, f"n={len(reqs0)}")
    chk.check("明细按 seq 连续排序", [r["seq"] for r in reqs0] == list(range(short_planned)))
    chk.check("计划偏移=seq×间隔",
              all(abs(r["planned_offset_seconds"] - i * interval) < 1e-6 for i, r in enumerate(reqs0)))
    print(f"短轮 id={sid} POST {short_post_ms:.1f}ms；立即明细 {len(reqs0)} 条；"
          f"状态分布 {dict(Counter(r['status'] for r in reqs0))}")

    # 2) 间隔后提交长轮（事故触发点）
    time.sleep(args.gap)
    lr, long_post_ms, _ = call(args.base, "POST", "/runs", long_payload, timeout=60)
    lid = lr["id"]
    chk.check("长轮 POST 返回 id", bool(lid), lid)
    chk.check("长轮 planned_count=360000", lr.get("planned_count") == 360000, lr.get("planned_count"))
    chk.check("长轮响应 summary.planned=360000", lr["summary"]["planned"] == 360000,
              lr["summary"]["planned"])
    chk.check("长轮提交即返回（state=preparing，未等准备/跑测）",
              lr.get("state") == "preparing" and long_post_ms < 5000,
              f"state={lr.get('state')} post={long_post_ms:.1f}ms")
    print(f"长轮 id={lid} POST {long_post_ms:.1f}ms planned=360000 state={lr.get('state')}")

    # 3) 轮询短轮至结束，顺带采样长轮前 15 条
    long_samples: list[dict] = []
    final_rep = None
    deadline = time.time() + args.short_duration + 30
    last_sample = 0.0
    while time.time() < deadline:
        time.sleep(0.2)
        try:
            rep, _, _ = call(args.base, "GET", f"/runs/{sid}", timeout=10)
            page, pms, _ = call(args.base, "GET", f"/runs/{lid}/requests?limit=15", timeout=30)
            now = time.time()
            if now - last_sample > 2.0:
                last_sample = now
                long_samples.append({"ms": round(pms, 1), "records": page})
        except Exception:
            continue
        if rep["state"] in ("finished", "failed"):
            final_rep = rep
            break

    chk.check("短轮正常 finished", final_rep is not None and final_rep["state"] == "finished",
              final_rep["state"] if final_rep else "poll deadline")
    srep = final_rep or call(args.base, "GET", f"/runs/{sid}")[0]
    reqs, _, _ = call(args.base, "GET", f"/runs/{sid}/requests")
    s = srep["summary"]
    tl = timeline_stats(reqs)
    print("\n短轮汇总：", json.dumps(s, ensure_ascii=False))
    print("短轮时序：", json.dumps(tl, ensure_ascii=False))

    chk.check("恒等式 planned=sent+missed", s["planned"] == s["sent"] + s["missed"], json.dumps(s))
    chk.check("短轮全部实发", tl["sends"] == short_planned, f"sends={tl['sends']}")
    chk.check("短轮零漏发", s["missed"] == 0, s["missed"])
    chk.check("短轮零超时/错误", s["timeout"] == 0 and s["error"] == 0,
              f"timeout={s['timeout']} error={s['error']}")
    chk.check("在途峰值不超过上限", s["peak_in_flight"] <= 20, s["peak_in_flight"])
    chk.check(f"短轮无长停顿（最大间隔<{args.max_gap_ms}ms）",
              (tl["delta_max_ms"] or 1e9) <= args.max_gap_ms, f"max={tl['delta_max_ms']}ms")
    chk.check("短轮无 >=3 连发簇", len(tl["burst_clusters"]) == 0,
              json.dumps(tl["burst_clusters"], ensure_ascii=False))
    chk.check(f"短轮发前等待有界（max<{args.max_wait_ms}ms）",
              tl["max_wait_ms"] <= args.max_wait_ms, f"max={tl['max_wait_ms']}ms")

    # 4) 长轮锚点核对（前几拍采样）
    early = [r for samp in long_samples for r in samp["records"]
             if r["actual_send_offset_seconds"] is not None and r["seq"] < 15]
    if early:
        max_drift = max(abs(r["actual_send_offset_seconds"] - r["planned_offset_seconds"]) * 1000
                        for r in early)
        max_wait = max(r["wait_before_send_ms"] or 0 for r in early)
        seq0 = [r for r in early if r["seq"] == 0]
        chk.check("长轮前拍贴合实际起跑锚点（漂移<=100ms）", max_drift <= 100, f"{max_drift:.1f}ms")
        chk.check("长轮前拍发前等待<=100ms", max_wait <= 100, f"{max_wait:.1f}ms")
        chk.check("长轮 seq0 不背准备耗时（wait<=50ms）",
                  bool(seq0) and (seq0[-1]["wait_before_send_ms"] or 0) <= 50,
                  json.dumps(seq0[-1] if seq0 else None, ensure_ascii=False))
    else:
        chk.check("采样到长轮早期实发记录", False, "无")

    lrep, _, _ = call(args.base, "GET", f"/runs/{lid}")
    chk.check("长轮运行中且 started_at 已锚定",
              lrep["state"] == "running" and bool(lrep["started_at"]), lrep["state"])

    # 5) 可选：长轮整轮明细
    long_full = None
    if args.full_long_detail:
        t0 = time.perf_counter()
        long_full, fms, nbytes = call(args.base, "GET", f"/runs/{lid}/requests", timeout=300)
        fetch_s = time.perf_counter() - t0
        st = Counter(r["status"] for r in long_full)
        chk.check("长轮整轮明细=360000 条", len(long_full) == 360000, len(long_full))
        chk.check("长轮明细序号连续", [r["seq"] for r in long_full] == list(range(360000)))
        chk.check("长轮明细含大量未到点 pending", st.get("pending", 0) > 100000, dict(st))
        chk.check("长轮明细含已产生结果",
                  sum(st.get(k, 0) for k in ("success", "timeout", "error", "in_flight")) > 0, dict(st))
        chk.check("整轮明细拉取<20s（后台线程序列化）", fetch_s < 20,
                  f"{fetch_s:.1f}s / {nbytes/1e6:.1f}MB / api {fms:.0f}ms")

    result = {"checks": chk.checks, "failures": chk.failures,
              "short_id": sid, "long_id": lid, "short_timeline": tl,
              "short_summary": s, "long_summary": lrep["summary"],
              "long_full_statuses": dict(Counter(r["status"] for r in long_full)) if long_full else None}
    if args.json_out:
        with open(args.json_out, "w") as f:
            json.dump(result, f, ensure_ascii=False, indent=1)
        print(f"\n结果已写入 {args.json_out}")

    print(f"\n==== {len(chk.checks) - len(chk.failures)}/{len(chk.checks)} 项核对通过 ====")
    if chk.failures:
        for x in chk.failures:
            print("FAIL -", x)
        return 1
    print("全部关键时序与明细核对通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
