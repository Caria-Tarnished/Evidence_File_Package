# -*- coding: utf-8 -*-
from __future__ import annotations

import argparse
import json
import statistics
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from time import perf_counter
from typing import Optional


@dataclass(frozen=True, slots=True)
class Sample:
    status_code: int
    latency_ms: float


def _request_json(
    *,
    method: str,
    url: str,
    body: dict | None,
    timeout_s: float,
) -> Sample:
    data: Optional[bytes]
    data = None
    headers: dict[str, str] = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(
        url,
        data=data,
        headers=headers,
        method=method,
    )

    t0 = perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            _ = resp.read()
            dt_ms = (perf_counter() - t0) * 1000.0
            return Sample(
                status_code=int(resp.status),
                latency_ms=float(dt_ms),
            )
    except urllib.error.HTTPError as e:
        try:
            _ = e.read()
        except Exception:
            pass
        dt_ms = (perf_counter() - t0) * 1000.0
        return Sample(
            status_code=int(e.code),
            latency_ms=float(dt_ms),
        )


def _percentile(
    sorted_vals: list[float],
    p: float,
) -> float | None:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    # 使用线性插值的简单实现，便于口径稳定
    k = (p / 100.0) * (len(sorted_vals) - 1)
    f = int(k)
    c = min(len(sorted_vals) - 1, f + 1)
    if f == c:
        return float(sorted_vals[f])
    d0 = sorted_vals[f] * (c - k)
    d1 = sorted_vals[c] * (k - f)
    return float(d0 + d1)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="QuantSway API 延迟采样（dry_run 验证用）",
    )
    parser.add_argument(
        "--base",
        default="http://127.0.0.1:8001/api/v1",
        help="API base（默认 http://127.0.0.1:8001/api/v1）",
    )
    parser.add_argument(
        "--n",
        type=int,
        default=30,
        help="采样次数（默认30）",
    )
    parser.add_argument(
        "--sleep_ms",
        type=int,
        default=20,
        help="每次采样间隔（默认20ms）",
    )
    parser.add_argument(
        "--timeout_s",
        type=float,
        default=15.0,
        help="单次请求超时（默认15s）",
    )
    args = parser.parse_args()

    base = str(args.base).rstrip("/")
    n = max(1, int(args.n))
    sleep_s = max(0.0, float(args.sleep_ms) / 1000.0)
    timeout_s = max(0.1, float(args.timeout_s))

    # 1) 基础状态接口
    status_sample = _request_json(
        method="GET",
        url=f"{base}/trading/status",
        body=None,
        timeout_s=timeout_s,
    )

    risk_sample = _request_json(
        method="GET",
        url=f"{base}/trading/risk/status?account_type=SPOT",
        body=None,
        timeout_s=timeout_s,
    )

    # 2) 下单接口（dry_run 下主要测：路由/校验/风控/SQLite/事件写入/返回序列化）
    order_body = {
        "account_type": "SPOT",
        "symbol": "BTC/USDT",
        "side": "buy",
        "order_type": "market",
        "qty": 0.001,
    }

    samples: list[Sample] = []
    for _i in range(n):
        s = _request_json(
            method="POST",
            url=f"{base}/trading/orders",
            body=order_body,
            timeout_s=timeout_s,
        )
        samples.append(s)
        if sleep_s > 0:
            time.sleep(sleep_s)

    ok = [x.latency_ms for x in samples if int(x.status_code) == 200]
    err = [x.latency_ms for x in samples if int(x.status_code) != 200]

    ok_sorted = sorted(ok)

    out = {
        "base": base,
        "n": n,
        "status": {
            "endpoint": "/trading/status",
            "status_code": int(status_sample.status_code),
            "latency_ms": float(status_sample.latency_ms),
        },
        "risk": {
            "endpoint": "/trading/risk/status?account_type=SPOT",
            "status_code": int(risk_sample.status_code),
            "latency_ms": float(risk_sample.latency_ms),
        },
        "place_order": {
            "endpoint": "/trading/orders",
            "ok_count": int(len(ok)),
            "err_count": int(len(err)),
            "p50_ms": _percentile(ok_sorted, 50.0),
            "p95_ms": _percentile(ok_sorted, 95.0),
            "min_ms": float(ok_sorted[0]) if ok_sorted else None,
            "max_ms": float(ok_sorted[-1]) if ok_sorted else None,
            "mean_ms": float(statistics.mean(ok_sorted)) if ok_sorted else None,
        },
    }

    print(
        json.dumps(
            out,
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
