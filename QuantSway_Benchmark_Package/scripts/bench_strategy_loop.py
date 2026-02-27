# -*- coding: utf-8 -*-
from __future__ import annotations

import argparse
import json
import time
import urllib.request


def _post_json(url: str, body: dict, timeout_s: float) -> dict:
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout_s) as r:
        return json.loads(r.read().decode("utf-8", errors="ignore"))


def _post_empty(url: str, timeout_s: float) -> dict:
    req = urllib.request.Request(url, data=b"", method="POST")
    with urllib.request.urlopen(req, timeout=timeout_s) as r:
        return json.loads(r.read().decode("utf-8", errors="ignore"))


def _get_json(url: str, timeout_s: float) -> dict:
    with urllib.request.urlopen(url, timeout=timeout_s) as r:
        return json.loads(r.read().decode("utf-8", errors="ignore"))


def main() -> int:
    parser = argparse.ArgumentParser(description="StrategyRunner loop 指标采样")
    parser.add_argument(
        "--base",
        default="http://127.0.0.1:8002/api/v1",
        help="API base",
    )
    parser.add_argument(
        "--symbol",
        default="BTC/USDT",
        help="symbol",
    )
    parser.add_argument(
        "--interval",
        default="1m",
        help="interval",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=50,
        help="klines limit",
    )
    parser.add_argument(
        "--wait_s",
        type=float,
        default=6.0,
        help="等待采样秒数",
    )
    parser.add_argument(
        "--timeout_s",
        type=float,
        default=20.0,
        help="请求超时",
    )
    args = parser.parse_args()

    base = str(args.base).rstrip("/")
    timeout_s = float(args.timeout_s)

    # 最小策略：永不买卖，仅用于测 loop 执行开销
    code = """\
class Strategy:
    def populate_indicators(self, df):
        return df

    def populate_signals(self, df):
        df['buy'] = False
        df['sell'] = False
        return df
"""

    upsert_body = {
        "name": "bench_loop",
        "account_type": "SPOT",
        "symbols": [str(args.symbol)],
        "interval": str(args.interval),
        "limit": int(args.limit),
        "config": {},
        "code": code,
    }

    upsert = _post_json(f"{base}/strategies", upsert_body, timeout_s)
    strategy_id = str(upsert.get("strategy_id") or "").strip()
    if not strategy_id:
        raise RuntimeError(f"failed to upsert strategy: {upsert}")

    start = _post_empty(f"{base}/strategies/{strategy_id}/start", timeout_s)
    run_id = str(start.get("run_id") or "").strip()
    if not run_id:
        run = start.get("run") if isinstance(start.get("run"), dict) else {}
        run_id = str(run.get("run_id") or "").strip()
    if not run_id:
        raise RuntimeError(f"failed to start run: {start}")

    time.sleep(max(0.1, float(args.wait_s)))

    st = _get_json(f"{base}/strategies/runner/status", timeout_s)
    active = st.get("active") if isinstance(st.get("active"), list) else []
    row = None
    for it in active:
        if isinstance(it, dict) and str(it.get("run_id") or "") == run_id:
            row = it
            break

    if not isinstance(row, dict):
        raise RuntimeError(f"run_id not found in runner status: {run_id}")

    out = {
        "base": base,
        "run_id": run_id,
        "engine": row.get("engine"),
        "poll_interval_s": st.get("poll_interval_s"),
        "loop_last_ms": row.get("loop_last_ms"),
        "loop_p50_ms": row.get("loop_p50_ms"),
        "loop_p95_ms": row.get("loop_p95_ms"),
        "loop_samples_n": row.get("loop_samples_n"),
    }

    # stop
    _post_json(f"{base}/strategies/stop", {"run_id": run_id}, timeout_s)

    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
