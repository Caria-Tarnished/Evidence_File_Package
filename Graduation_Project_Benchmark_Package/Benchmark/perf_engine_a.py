# -*- coding: utf-8 -*-
"""Engine A 性能测量脚本

用途：
- 在不依赖 Streamlit 交互的情况下，对 Engine A（快讯分析链路）进行最小可复现的性能测量。
- 输出端到端耗时，以及 `tool_trace` 中关键步骤（`get_market_context` / `sentiment_analysis`）的 P50/P95。

注意：
- 若本机不存在 `models/bert_3cls/best/` 权重目录，脚本仍可运行，但情感分析会走“未加载模型的降级路径”，
  这会显著影响结果口径；输出中的 `engine_note` 会标记该情况。
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


def _project_root() -> Path:
    # 返回仓库根目录（Benchmark/ 的上一级）
    return Path(__file__).resolve().parent.parent


def _ensure_sys_path(project_root: Path) -> None:
    # 确保可以从脚本直接 import app/*
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))


def _percentile(values: List[float], q: float) -> float:
    """计算分位数（线性插值）。"""
    if not values:
        return 0.0

    if q <= 0:
        return min(values)
    if q >= 100:
        return max(values)

    xs = sorted(values)
    k = (len(xs) - 1) * (q / 100.0)
    f = int(k)
    c = min(f + 1, len(xs) - 1)
    if f == c:
        return xs[f]
    d0 = xs[f] * (c - k)
    d1 = xs[c] * (k - f)
    return d0 + d1


def _summarize_ms(values_ms: List[float]) -> Dict[str, Any]:
    """汇总耗时列表，输出 P50/P95/min/max/avg。"""
    if not values_ms:
        return {
            "n": 0,
            "p50_ms": None,
            "p95_ms": None,
            "min_ms": None,
            "max_ms": None,
            "avg_ms": None,
        }

    return {
        "n": len(values_ms),
        "p50_ms": round(_percentile(values_ms, 50), 3),
        "p95_ms": round(_percentile(values_ms, 95), 3),
        "min_ms": round(min(values_ms), 3),
        "max_ms": round(max(values_ms), 3),
        "avg_ms": round(sum(values_ms) / len(values_ms), 3),
    }


def _try_init_sentiment_engine(project_root: Path, device: str) -> Tuple[Optional[Any], str]:
    """尝试初始化情感分析引擎。

    Returns:
        (sentiment_engine, note)
    """
    model_dir = project_root / "models" / "bert_3cls" / "best"
    if not model_dir.exists():
        return None, f"model_dir_not_found: {model_dir}"

    try:
        from app.services.sentiment_analyzer import SentimentAnalyzer

        # 初始化本地 BERT 推理引擎（若模型目录不存在则返回 None）
        engine = SentimentAnalyzer(model_path=str(model_dir), device=device)
        return engine, f"loaded_from: {model_dir}"
    except Exception as e:
        return None, f"load_failed: {e}"


def _get_latest_event_time(db_path: str, ticker: str) -> Optional[datetime]:
    """从 prices_m1 表读取某个 ticker 的最新时间戳，作为 event_time。

    目的：避免使用“当前时间”导致超出数据库覆盖范围，从而使 get_market_context 查询不到数据。
    """
    try:
        conn = sqlite3.connect(db_path)
        cur = conn.cursor()
        row = cur.execute(
            "SELECT MAX(ts_local) FROM prices_m1 WHERE ticker = ?",
            (ticker,),
        ).fetchone()
        conn.close()

        if not row or not row[0]:
            return None

        return datetime.strptime(row[0], "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def _run_once(
    agent: Any,
    query: str,
    ticker: str,
    query_type: str,
    event_time: Optional[datetime],
) -> Dict[str, Any]:
    """执行一次 Engine A 查询并提取耗时信息。"""
    t0 = time.perf_counter()

    # 端到端调用 Agent（强制 news_analysis 路径）
    ans = agent.process_query(
        query,
        ticker=ticker,
        query_type=query_type,
        event_time=event_time,
    )

    total_ms = (time.perf_counter() - t0) * 1000.0

    # 从 tool_trace 中提取关键步骤耗时（ms）
    tool_ms: Dict[str, float] = {}
    tool_trace = getattr(ans, "tool_trace", []) or []

    # 重要：Agent 的 query_cache 命中时会直接返回“历史 AgentAnswer”，并在 tool_trace 前插入 cache_hit。
    # 这意味着 tool_trace 里其它步骤的耗时并非“本次调用”发生的耗时，不能用于本次性能统计。
    cached = False
    if tool_trace:
        first_name = getattr(tool_trace[0], "name", "")
        if first_name == "cache_hit":
            cached = True
            elapsed_ms = getattr(tool_trace[0], "elapsed_ms", 0)
            if isinstance(elapsed_ms, (int, float)):
                tool_ms["cache_hit"] = float(elapsed_ms)

    if not cached:
        for item in tool_trace:
            name = getattr(item, "name", "")
            elapsed_ms = getattr(item, "elapsed_ms", None)
            if name and isinstance(elapsed_ms, (int, float)):
                # 归一化名称：Agent 会将缓存命中的市场上下文标记为 "get_market_context (cached)"
                # 统计时将其统一到 get_market_context，避免因为后缀导致漏统计
                normalized_name = name
                if name.startswith("get_market_context"):
                    normalized_name = "get_market_context"

                # 同名步骤后写会覆盖前值；当前链路每个关键步骤仅出现一次
                tool_ms[normalized_name] = float(elapsed_ms)

    return {
        "total_ms": total_ms,
        "tool_ms": tool_ms,
        "cached": cached,
        "summary": getattr(ans, "summary", None),
        "warnings": getattr(ans, "warnings", None),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Engine A perf benchmark (method-first)")
    parser.add_argument("--db", default="finance_analysis.db", help="SQLite db path")
    parser.add_argument("--n", type=int, default=20, help="repeats")
    parser.add_argument("--warmup", type=int, default=3, help="warmup runs")
    parser.add_argument("--ticker", default="XAUUSD", help="ticker")
    parser.add_argument(
        "--query",
        default="美联储维持利率不变，市场关注后续降息节奏",
        help="news text for Engine A",
    )
    parser.add_argument(
        "--query_type",
        default="news_analysis",
        choices=["news_analysis"],
        help="force query type",
    )
    parser.add_argument(
        "--device",
        default="cpu",
        choices=["cpu", "cuda"],
        help="推理设备：cpu 或 cuda（若本机无 CUDA 将自动失败并在 engine_note 标记）",
    )
    parser.add_argument(
        "--out",
        default="",
        help="optional output json path",
    )
    parser.add_argument(
        "--disable_cache",
        action="store_true",
        help="禁用 Agent 内部缓存，避免 cache_hit 影响性能测量口径",
    )

    parser.add_argument(
        "--avoid_query_cache",
        action="store_true",
        help="通过为每次 query 追加递增后缀，避免 query_cache 命中（用于半热路径：上下文缓存命中，但仍执行推理）",
    )

    args = parser.parse_args()

    project_root = _project_root()
    _ensure_sys_path(project_root)

    # 延迟导入，确保 sys.path 已包含项目根目录
    from app.core.orchestrator.agent import Agent

    sentiment_engine, engine_note = _try_init_sentiment_engine(project_root, device=args.device)

    # 仅测试 Engine A：禁用 rag_engine/llm_client
    agent = Agent(
        sentiment_engine=sentiment_engine,
        rag_engine=None,
        rule_engine=None,
        llm_client=None,
        db_path=args.db,
        enable_cache=not args.disable_cache,
        cache_ttl=300,
    )

    # 自动选择数据库可覆盖的 event_time，避免超出范围导致上下文查询失败
    event_time = _get_latest_event_time(args.db, args.ticker)

    def _make_query(i: int) -> str:
        if not args.avoid_query_cache:
            return args.query

        # 通过追加递增后缀规避 query_cache（cache_key 包含 user_query 字符串）
        # 注意：这里不改变 ticker/event_time，因此 market_context_cache 仍可命中
        return f"{args.query} [run={i}]"

    # 预热：让缓存与惰性初始化进入稳定状态
    for i in range(max(args.warmup, 0)):
        _run_once(agent, _make_query(i), args.ticker, args.query_type, event_time)

    totals_ms: List[float] = []
    market_ms: List[float] = []
    sentiment_ms: List[float] = []

    raw_runs: List[Dict[str, Any]] = []

    for i in range(max(args.n, 1)):
        run = _run_once(agent, _make_query(i + 100000), args.ticker, args.query_type, event_time)
        totals_ms.append(float(run["total_ms"]))

        # 尝试从 tool_trace 里取出关键步骤
        tool_ms = run.get("tool_ms") or {}
        # 缓存命中时，Agent 返回的是历史 tool_trace，本次只统计 cache_hit 与 total_ms
        if not run.get("cached", False):
            if "get_market_context" in tool_ms:
                market_ms.append(float(tool_ms["get_market_context"]))
            if "sentiment_analysis" in tool_ms:
                sentiment_ms.append(float(tool_ms["sentiment_analysis"]))

        raw_runs.append({
            "total_ms": round(float(run["total_ms"]), 3),
            "cached": bool(run.get("cached", False)),
            "tool_ms": {k: round(float(v), 3) for k, v in tool_ms.items()},
        })

    result: Dict[str, Any] = {
        "ts": datetime.now().isoformat(timespec="seconds"),
        "project_root": str(project_root),
        "db": args.db,
        "ticker": args.ticker,
        "event_time": event_time.isoformat(sep=" ") if event_time else None,
        "device": args.device,
        "cache_enabled": not args.disable_cache,
        "avoid_query_cache": bool(args.avoid_query_cache),
        "engine_note": engine_note,
        "n": args.n,
        "warmup": args.warmup,
        "summary": {
            "total": _summarize_ms(totals_ms),
            "get_market_context": _summarize_ms(market_ms),
            "sentiment_analysis": _summarize_ms(sentiment_ms),
        },
        # 每次运行的原始数据（用于排查异常值）
        "runs": raw_runs,
    }

    print(json.dumps(result, ensure_ascii=False, indent=2))

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
