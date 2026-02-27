from __future__ import annotations

import asyncio
import json
import logging
import os
import shlex
import sys
import time
import uuid
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter
from typing import Any

import pandas as pd

from app.core.config import AppConfig
from app.domain.enums import AccountType
from app.services.broker import Broker
from app.services.market_data_hub import MarketDataHub
from app.services.risk_manager import RiskRejected, assert_order_risk_allowed
from app.services.strategies_store import (
    cleanup_stale_strategy_runs,
    get_strategy,
    get_strategy_run,
    insert_strategy_run,
    insert_trading_engine_run,
    update_strategy_run,
)
from app.services.trading_store import (
    insert_trading_event,
    insert_trading_order,
    update_trading_order_by_client_order_id,
)
from app.services.subprocess_jsonl import JsonLineSubprocess


logger = logging.getLogger(__name__)


def _load_strategy_from_code(strategy_code: str) -> Any:
    scope: dict[str, Any] = {}
    exec(strategy_code, scope, scope)

    if "Strategy" in scope and isinstance(scope["Strategy"], type):
        return scope["Strategy"]()

    if "strategy" in scope:
        return scope["strategy"]

    raise ValueError(
        "strategy_code must define a class named \"Strategy\" "
        "or a variable named \"strategy\""
    )


def _trading_mode(config: AppConfig) -> str:
    if bool(config.dry_run):
        return "dry_run"
    if bool(config.exchange.use_testnet):
        return "testnet"
    return "live"


def _assert_live_trading_allowed(config: AppConfig) -> None:
    if bool(config.dry_run):
        return
    if bool(config.exchange.use_testnet):
        return
    if not bool(config.allow_live_trading):
        raise ValueError("live trading not allowed by config")


def _demo_cpp_cmd() -> list[str]:
    env_cmd = str(os.environ.get("QS_CPP_STRATEGY_DEMO_CMD") or "").strip()
    if env_cmd:
        parts = [
            str(x)
            for x in shlex.split(env_cmd, posix=False)
            if str(x).strip()
        ]
        if parts:
            return parts

    root_dir = Path(__file__).resolve().parents[3]
    candidates = [
        root_dir / "cpp" / "build" / "Release" / "cpp_strategy_demo.exe",
        root_dir / "cpp" / "build" / "Debug" / "cpp_strategy_demo.exe",
        root_dir / "cpp" / "build" / "cpp_strategy_demo.exe",
        root_dir / "cpp" / "build" / "cpp_strategy_demo",
    ]
    for p in candidates:
        if p.exists():
            return [str(p)]

    build_dir = root_dir / "cpp" / "build"
    if build_dir.exists():
        try:
            for p in build_dir.rglob("cpp_strategy_demo.exe"):
                if p.exists():
                    return [str(p)]
        except Exception:
            pass
        try:
            for p in build_dir.rglob("cpp_strategy_demo"):
                if p.exists():
                    return [str(p)]
        except Exception:
            pass

    raise RuntimeError(
        "cpp strategy demo executable not found; build it under cpp/build"
    )


@dataclass(slots=True)
class _SymbolState:
    last_bar_time: int | None = None
    has_position: bool = False


class StrategyRunnerManager:
    def __init__(
        self,
        *,
        config: AppConfig,
        db_path: str,
        market_data_hub: MarketDataHub,
        spot_broker: Broker,
        um_broker: Broker | None,
        poll_interval_s: float = 2.0,
        watchdog_interval_s: float = 5.0,
        heartbeat_timeout_s: float = 30.0,
        cancel_timeout_s: float = 5.0,
    ) -> None:
        self._config = config
        self._db_path = str(db_path)
        self._hub = market_data_hub
        self._spot_broker = spot_broker
        self._um_broker = um_broker
        self._poll_interval_s = float(poll_interval_s)
        self._watchdog_interval_s = float(watchdog_interval_s)
        self._heartbeat_timeout_s = float(heartbeat_timeout_s)
        self._heartbeat_write_interval_s = float(
            config.strategy_runner.heartbeat_write_interval_s
        )
        self._cancel_timeout_s = float(cancel_timeout_s)

        self._max_active_runs = int(config.strategy_runner.max_active_runs)
        self._max_consecutive_errors = int(
            config.strategy_runner.max_consecutive_errors
        )
        self._error_cooldown_s = float(
            config.strategy_runner.error_cooldown_s
        )

        self._auto_restart_on_heartbeat_timeout = bool(
            config.strategy_runner.auto_restart_on_heartbeat_timeout
        )
        self._auto_restart_max_attempts = int(
            config.strategy_runner.auto_restart_max_attempts
        )
        self._auto_restart_window_s = int(
            config.strategy_runner.auto_restart_window_s
        )
        self._auto_restart_cooldown_s = float(
            config.strategy_runner.auto_restart_cooldown_s
        )
        self._auto_restart_history: dict[str, list[int]] = {}

        # 【核心状态保护锁】
        # 保护下方全部的字典结构，在任何“添加运行记录、删除记录、读取状态”时都需要加此锁。
        self._lock = asyncio.Lock()

        # 储存每个运行策略的协程 Task，如果是 C++ 引擎，这对应的是监控子进程的协程
        self._tasks: dict[str, asyncio.Task[None]] = {}
        # 停止信号字典。每个策略对应一个独立的 asyncio.Event (异步通知事件)
        self._stop_flags: dict[str, asyncio.Event] = {}

        # ... 以下为一系列保存策略运行状态和错误历史的字典 ...
        self._run_to_strategy: dict[str, str] = {}
        self._run_consecutive_errors: dict[str, int] = {}
        self._run_engine: dict[str, str] = {}
        # 保存 C++ 子进程控制对象的字典，用于向子进程 stdin 发送 JSON 并读取 stdout
        self._cpp_procs: dict[str, JsonLineSubprocess] = {}
        self._run_cpp_cmd: dict[str, list[str]] = {}
        self._run_cpp_hello: dict[str, dict[str, Any]] = {}
        self._run_cpp_restart_count: dict[str, int] = {}
        self._run_cpp_last_restart_ts: dict[str, int | None] = {}
        self._run_cpp_next_restart_ts: dict[str, int | None] = {}
        self._run_cpp_last_exit_code: dict[str, int | None] = {}
        self._run_cpp_last_stderr_tail: dict[str, list[str]] = {}
        self._run_cpp_last_error: dict[str, str | None] = {}
        self._run_cpp_last_failure_ts: dict[str, int | None] = {}

        self._run_loop_last_ms: dict[str, float | None] = {}
        self._run_loop_samples_ms: dict[str, deque[float]] = {}

        # 【Watchdog 看门狗全局守护事件】
        # asyncio.Event() 提供了一个跨协程的布尔值标志，调用 .set() 后，
        # 所有正在等待 (await) 的协程都会被唤醒；.is_set() 可用于非阻塞查询状态。
        # 这里用于通知后台的看门狗任务“应用要关闭了，你可以停止循环了”。
        self._watchdog_stop = asyncio.Event()
        self._watchdog_task: asyncio.Task[None] | None = None

        self._watchdog_last_tick: int | None = None
        self._watchdog_tick_count: int = 0
        self._watchdog_last_error: str | None = None
        self._watchdog_done_total: int = 0
        self._watchdog_heartbeat_timeouts_total: int = 0
        self._watchdog_db_update_errors_total: int = 0
        self._watchdog_cancel_timeouts_total: int = 0

    def _log_event(self, level: str, event: str, **fields: Any) -> None:
        try:
            payload = json.dumps(
                fields,
                ensure_ascii=False,
                separators=(",", ":"),
            )
        except Exception:
            payload = str(fields)

        msg = f"{event} {payload}"
        if level == "warning":
            logger.warning(msg)
            return
        if level == "error":
            logger.error(msg)
            return
        logger.info(msg)

    def _cpp_restart_backoff_s(
        self,
        *,
        attempt: int,
        base_s: float,
        max_s: float,
    ) -> float:
        base = max(0.1, float(base_s))
        limit = max(base, float(max_s))
        n = max(0, int(attempt))
        try:
            delay = base * float(2 ** min(n, 20))
        except Exception:
            delay = limit
        if delay > limit:
            delay = limit
        return float(delay)

    async def _handle_cpp_subprocess_error(
        self,
        *,
        run_id: str,
        proc: JsonLineSubprocess,
        config: dict[str, Any],
        error: Exception,
    ) -> None:
        now = int(time.time())

        stderr_tail: list[str] = []
        exit_code: int | None = None
        try:
            stderr_tail = list(proc.stderr_tail())
        except Exception:
            stderr_tail = []
        try:
            exit_code = proc.returncode()
        except Exception:
            exit_code = None

        err_text = str(error)
        try:
            base_s = float(config.get("cpp_restart_base_s") or 1.0)
        except Exception:
            base_s = 1.0
        try:
            max_s = float(config.get("cpp_restart_max_s") or 30.0)
        except Exception:
            max_s = 30.0
        try:
            reset_after_s = float(
                config.get("cpp_restart_reset_after_s") or 300.0
            )
        except Exception:
            reset_after_s = 300.0
        try:
            timeout_s = float(config.get("cpp_timeout_s") or 1.0)
        except Exception:
            timeout_s = 1.0

        async with self._lock:
            self._run_cpp_last_error[run_id] = err_text
            self._run_cpp_last_exit_code[run_id] = exit_code
            self._run_cpp_last_stderr_tail[run_id] = list(stderr_tail)

            last_fail = self._run_cpp_last_failure_ts.get(run_id)
            if (
                last_fail is not None
                and reset_after_s > 0
                and (now - int(last_fail)) >= reset_after_s
            ):
                self._run_cpp_restart_count[run_id] = 0

            self._run_cpp_last_failure_ts[run_id] = now

            next_ts = self._run_cpp_next_restart_ts.get(run_id)
            if next_ts is not None and now < int(next_ts):
                return

            attempt = int(self._run_cpp_restart_count.get(run_id) or 0)
            delay_s = self._cpp_restart_backoff_s(
                attempt=attempt,
                base_s=base_s,
                max_s=max_s,
            )
            next_ts2 = now + int(delay_s)

            self._run_cpp_restart_count[run_id] = int(attempt) + 1
            self._run_cpp_last_restart_ts[run_id] = now
            self._run_cpp_next_restart_ts[run_id] = int(next_ts2)

        self._log_event(
            "warning",
            "strategy_runner.cpp_subprocess_restart",
            run_id=str(run_id),
            attempt=int(attempt) + 1,
            exit_code=exit_code,
            next_restart_ts=int(next_ts2),
            error=str(err_text),
        )

        try:
            await insert_trading_event(
                db_path=self._db_path,
                event_id=str(uuid.uuid4()),
                created_at=int(time.time()),
                run_id=run_id,
                entity_type="strategy",
                entity_id=str(run_id),
                event_type="strategy.cpp_subprocess.restart",
                payload=json.dumps(
                    {
                        "exit_code": exit_code,
                        "error": str(err_text),
                        "stderr_tail": list(stderr_tail),
                        "next_restart_ts": int(next_ts2),
                        "attempt": int(attempt) + 1,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            )
        except Exception:
            pass

        try:
            await proc.restart(timeout_s=2.0)

            try:
                hello_res = await proc.request(
                    payload={"type": "hello"},
                    timeout_s=max(0.1, timeout_s),
                )
                hello_msg = (
                    dict(hello_res.response)
                    if isinstance(hello_res.response, dict)
                    else {"raw": hello_res.response}
                )
                if bool(hello_msg.get("ok")):
                    async with self._lock:
                        self._run_cpp_hello[run_id] = hello_msg
            except Exception:
                pass

            await proc.request(
                payload={"type": "ping"},
                timeout_s=max(0.1, timeout_s),
            )
        except Exception as e:
            err2 = str(e)
            stderr_tail2: list[str] = []
            exit_code2: int | None = None
            try:
                stderr_tail2 = list(proc.stderr_tail())
            except Exception:
                stderr_tail2 = []
            try:
                exit_code2 = proc.returncode()
            except Exception:
                exit_code2 = None

            async with self._lock:
                self._run_cpp_last_error[run_id] = err2
                self._run_cpp_last_exit_code[run_id] = exit_code2
                self._run_cpp_last_stderr_tail[run_id] = list(stderr_tail2)

            self._log_event(
                "error",
                "strategy_runner.cpp_subprocess_restart_failed",
                run_id=str(run_id),
                exit_code=exit_code2,
                error=str(err2),
            )

            try:
                await insert_trading_event(
                    db_path=self._db_path,
                    event_id=str(uuid.uuid4()),
                    created_at=int(time.time()),
                    run_id=run_id,
                    entity_type="strategy",
                    entity_id=str(run_id),
                    event_type="strategy.cpp_subprocess.restart_failed",
                    payload=json.dumps(
                        {
                            "exit_code": exit_code2,
                            "error": str(err2),
                            "stderr_tail": list(stderr_tail2),
                        },
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ),
                )
            except Exception:
                pass

    async def _can_auto_restart(self, *, strategy_id: str, now: int) -> bool:
        if not self._auto_restart_on_heartbeat_timeout:
            return False
        if int(self._auto_restart_max_attempts) <= 0:
            return False
        sid = str(strategy_id).strip()
        if not sid:
            return False

        window_s = max(1, int(self._auto_restart_window_s))
        cutoff = int(now) - window_s
        cooldown_s = max(0.0, float(self._auto_restart_cooldown_s))

        async with self._lock:
            hist = list(self._auto_restart_history.get(sid) or [])
            hist = [t for t in hist if int(t) >= int(cutoff)]
            self._auto_restart_history[sid] = hist

            if len(hist) >= int(self._auto_restart_max_attempts):
                return False
            if hist and (int(now) - int(hist[-1])) < cooldown_s:
                return False

            self._auto_restart_history[sid] = [*hist, int(now)]
            return True

    async def _prune_done_runs(self) -> None:
        done: list[tuple[str, asyncio.Task[None] | None]] = []
        done_run_ids: list[str] = []
        async with self._lock:
            for rid, t in self._tasks.items():
                if t is None or t.done():
                    done.append((rid, t))

            for rid, _t in done:
                self._stop_flags.pop(rid, None)
                self._tasks.pop(rid, None)
                self._run_to_strategy.pop(rid, None)
                self._run_consecutive_errors.pop(rid, None)
                self._run_engine.pop(rid, None)
                self._run_cpp_cmd.pop(rid, None)
                self._run_cpp_hello.pop(rid, None)
                self._run_cpp_restart_count.pop(rid, None)
                self._run_cpp_last_restart_ts.pop(rid, None)
                self._run_cpp_next_restart_ts.pop(rid, None)
                self._run_cpp_last_exit_code.pop(rid, None)
                self._run_cpp_last_stderr_tail.pop(rid, None)
                self._run_cpp_last_error.pop(rid, None)
                self._run_cpp_last_failure_ts.pop(rid, None)
                done_run_ids.append(rid)

            cpp_run_ids = list(done_run_ids)
            cpp_procs = [self._cpp_procs.pop(rid, None) for rid in cpp_run_ids]

        for p in cpp_procs:
            if p is None:
                continue
            try:
                await p.stop()
            except Exception:
                pass

        if not done:
            return

        now = int(time.time())
        for rid, t in done:
            row: dict[str, Any] | None
            try:
                row = await get_strategy_run(db_path=self._db_path, run_id=rid)
            except Exception:
                row = None

            status = "stopped"
            last_error: str | None = None
            cancelled = False

            if t is not None:
                try:
                    cancelled = bool(t.cancelled())
                    if cancelled:
                        status = "stopped"
                    else:
                        exc = t.exception()
                        if exc is not None:
                            status = "error"
                            last_error = str(exc)
                except Exception as e:
                    status = "error"
                    last_error = str(e)

            if row is not None:
                db_status = str(row.get("status") or "").strip()
                db_last_error = row.get("last_error")
                if db_status == "error":
                    status = "error"
                if last_error is None and db_last_error:
                    last_error = str(db_last_error)

            try:
                await update_strategy_run(
                    db_path=self._db_path,
                    run_id=rid,
                    status=status,
                    stopped_at=now,
                    last_heartbeat=now,
                    last_error=last_error,
                )
            except Exception as e:
                self._watchdog_db_update_errors_total += 1
                self._watchdog_last_error = str(e)
                self._log_event(
                    "error",
                    "strategy_runner.db_update_error",
                    source="prune",
                    run_id=rid,
                    error=str(e),
                )

            self._watchdog_done_total += 1
            self._log_event(
                "info",
                "strategy_runner.run_finalized",
                source="prune",
                run_id=rid,
                status=status,
                cancelled=bool(cancelled),
                last_error=last_error,
            )

    # 【启动看门狗服务】
    # 被 `main.py` 的 lifespan 钩子在启动时调用
    async def start(self) -> None:
        if self._watchdog_task is not None and not self._watchdog_task.done():
            return
        
        # 重置关闭事件
        self._watchdog_stop = asyncio.Event()
        self._watchdog_last_tick = None
        self._watchdog_tick_count = 0
        self._watchdog_last_error = None
        
        # 将 Watchdog 守护线程挂载到主事件循环
        self._watchdog_task = asyncio.create_task(self._watchdog_loop())
        self._log_event(
            "info",
            "strategy_runner.watchdog_start",
            watchdog_interval_s=float(self._watchdog_interval_s),
            heartbeat_timeout_s=float(self._heartbeat_timeout_s),
            cancel_timeout_s=float(self._cancel_timeout_s),
        )

    # 【核心超时监控：看门狗死循环】
    # 策略运行过程中可能因为 BUG 导致死循环，或者所在的子进程僵死 (Zombie Process)。
    # Watchdog 会定期扫荡所有正在运行的策略状态。
    async def _watchdog_loop(self) -> None:
        # 只要应用没关闭，就一直扫荡
        while not self._watchdog_stop.is_set():
            try:
                now = int(time.time())
                self._watchdog_last_tick = now
                self._watchdog_tick_count += 1

                done: list[tuple[str, asyncio.Task[None]]] = []
                alive: dict[str, asyncio.Task[None]] = {}
                done_run_ids: list[str] = []
                
                # 1. 揪出所有已经自然结束 (或者抛出严重异常崩溃) 的 Task
                async with self._lock:
                    for rid, t in self._tasks.items():
                        if t is None or t.done():
                            if t is not None:
                                done.append((rid, t))
                        else:
                            alive[rid] = t

                    # 对完成的 Task 清理占用的各种资源
                    for rid, _t in done:
                        self._stop_flags.pop(rid, None)
                        self._tasks.pop(rid, None)
                        self._run_to_strategy.pop(rid, None)
                        self._run_consecutive_errors.pop(rid, None)
                        self._run_engine.pop(rid, None)
                        self._run_cpp_cmd.pop(rid, None)
                        self._run_cpp_hello.pop(rid, None)
                        self._run_cpp_restart_count.pop(rid, None)
                        self._run_cpp_last_restart_ts.pop(rid, None)
                        self._run_cpp_next_restart_ts.pop(rid, None)
                        self._run_cpp_last_exit_code.pop(rid, None)
                        self._run_cpp_last_stderr_tail.pop(rid, None)
                        self._run_cpp_last_error.pop(rid, None)
                        self._run_cpp_last_failure_ts.pop(rid, None)
                        done_run_ids.append(rid)

                    cpp_run_ids = list(done_run_ids)
                    cpp_procs = [
                        self._cpp_procs.pop(rid, None) for rid in cpp_run_ids
                    ]

                for p in cpp_procs:
                    if p is None:
                        continue
                    try:
                        await p.stop()
                    except Exception:
                        pass

                if done:
                    for rid, t in done:
                        row: dict[str, Any] | None
                        try:
                            row = await get_strategy_run(
                                db_path=self._db_path,
                                run_id=rid,
                            )
                        except Exception:
                            row = None

                        status = "stopped"
                        last_error: str | None = None
                        cancelled = False
                        try:
                            cancelled = bool(t.cancelled())
                            if cancelled:
                                status = "stopped"
                            else:
                                exc = t.exception()
                                if exc is not None:
                                    status = "error"
                                    last_error = str(exc)
                        except Exception as e:
                            status = "error"
                            last_error = str(e)

                        if row is not None:
                            db_status = str(row.get("status") or "").strip()
                            db_last_error = row.get("last_error")
                            if db_status == "error":
                                status = "error"
                            if last_error is None and db_last_error:
                                last_error = str(db_last_error)

                        try:
                            await update_strategy_run(
                                db_path=self._db_path,
                                run_id=rid,
                                status=status,
                                stopped_at=now,
                                last_heartbeat=now,
                                last_error=last_error,
                            )
                        except Exception as e:
                            self._watchdog_db_update_errors_total += 1
                            self._watchdog_last_error = str(e)
                            self._log_event(
                                "error",
                                "strategy_runner.db_update_error",
                                source="watchdog.done",
                                run_id=rid,
                                error=str(e),
                            )

                        self._watchdog_done_total += 1
                        self._log_event(
                            "info",
                            "strategy_runner.run_finalized",
                            source="watchdog.done",
                            run_id=rid,
                            status=status,
                            cancelled=bool(cancelled),
                            last_error=last_error,
                        )

                if alive and self._heartbeat_timeout_s > 0:
                    stale_ids: list[str] = []
                    for rid in list(alive.keys()):
                        try:
                            row = await get_strategy_run(
                                db_path=self._db_path,
                                run_id=rid,
                            )
                        except Exception:
                            row = None

                        hb = None
                        if row is not None:
                            hb = row.get("last_heartbeat")

                        if hb is None:
                            continue
                        try:
                            if int(now - int(hb)) > int(
                                self._heartbeat_timeout_s
                            ):
                                stale_ids.append(rid)
                        except Exception:
                            continue

                    if stale_ids:
                        stale_pairs: list[tuple[str, str | None]] = []
                        stale_tasks: list[tuple[str, asyncio.Task[None]]] = []
                        async with self._lock:
                            for rid in stale_ids:
                                stale_pairs.append(
                                    (rid, self._run_to_strategy.get(rid))
                                )
                                t = self._tasks.get(rid)
                                if t is not None:
                                    t.cancel()
                                    stale_tasks.append((rid, t))
                                self._stop_flags.pop(rid, None)
                                self._tasks.pop(rid, None)
                                self._run_to_strategy.pop(rid, None)
                                self._run_consecutive_errors.pop(rid, None)
                                self._run_engine.pop(rid, None)
                                self._run_cpp_cmd.pop(rid, None)
                                self._run_cpp_hello.pop(rid, None)
                                self._run_cpp_restart_count.pop(rid, None)
                                self._run_cpp_last_restart_ts.pop(rid, None)
                                self._run_cpp_next_restart_ts.pop(rid, None)
                                self._run_cpp_last_exit_code.pop(rid, None)
                                self._run_cpp_last_stderr_tail.pop(rid, None)
                                self._run_cpp_last_error.pop(rid, None)
                                self._run_cpp_last_failure_ts.pop(rid, None)

                            cpp_run_ids = list(stale_ids)
                            cpp_procs = [
                                self._cpp_procs.pop(rid, None)
                                for rid in cpp_run_ids
                            ]

                        for p in cpp_procs:
                            if p is None:
                                continue
                            try:
                                await p.stop()
                            except Exception:
                                pass

                        for rid, t in stale_tasks:
                            try:
                                if self._cancel_timeout_s > 0:
                                    await asyncio.wait_for(
                                        t,
                                        timeout=self._cancel_timeout_s,
                                    )
                                else:
                                    await t
                            except asyncio.CancelledError:
                                pass
                            except asyncio.TimeoutError:
                                self._watchdog_cancel_timeouts_total += 1
                                self._log_event(
                                    "warning",
                                    "strategy_runner.cancel_timeout",
                                    source="watchdog.hb_timeout",
                                    run_id=rid,
                                    timeout_s=float(self._cancel_timeout_s),
                                )
                            except Exception:
                                pass

                        self._watchdog_heartbeat_timeouts_total += int(
                            len(stale_ids)
                        )
                        for rid in stale_ids:
                            try:
                                await update_strategy_run(
                                    db_path=self._db_path,
                                    run_id=rid,
                                    status="error",
                                    stopped_at=now,
                                    last_heartbeat=now,
                                    last_error="strategy heartbeat timeout",
                                )
                            except Exception as e:
                                self._watchdog_db_update_errors_total += 1
                                self._watchdog_last_error = str(e)
                                self._log_event(
                                    "error",
                                    "strategy_runner.db_update_error",
                                    source="watchdog.hb_timeout",
                                    run_id=rid,
                                    error=str(e),
                                )

                        self._log_event(
                            "warning",
                            "strategy_runner.heartbeat_timeout",
                            run_ids=list(stale_ids),
                            timeout_s=float(self._heartbeat_timeout_s),
                        )

                        for rid, sid in stale_pairs:
                            strategy_id = str(sid or "").strip()
                            if not strategy_id:
                                continue
                            try:
                                ok = await self._can_auto_restart(
                                    strategy_id=strategy_id,
                                    now=now,
                                )
                            except Exception:
                                ok = False
                            if not ok:
                                continue

                            self._log_event(
                                "warning",
                                "strategy_runner.auto_restart_attempt",
                                source_run_id=rid,
                                strategy_id=strategy_id,
                            )
                            try:
                                out = await self.start_run(
                                    strategy_id=strategy_id
                                )
                                self._log_event(
                                    "warning",
                                    "strategy_runner.auto_restart_started",
                                    source_run_id=rid,
                                    new_run_id=str(out.get("run_id") or ""),
                                    strategy_id=strategy_id,
                                )
                            except Exception as e:
                                self._log_event(
                                    "error",
                                    "strategy_runner.auto_restart_failed",
                                    source_run_id=rid,
                                    strategy_id=strategy_id,
                                    error=str(e),
                                )

            except asyncio.CancelledError:
                raise
            except Exception as e:
                self._watchdog_last_error = str(e)
                self._log_event(
                    "error",
                    "strategy_runner.watchdog_tick_error",
                    error=str(e),
                )

            await asyncio.sleep(self._watchdog_interval_s)

    async def shutdown(self) -> None:
        self._watchdog_stop.set()
        t = self._watchdog_task
        if t is not None:
            t.cancel()
            try:
                if self._cancel_timeout_s > 0:
                    await asyncio.wait_for(t, timeout=self._cancel_timeout_s)
                else:
                    await t
            except asyncio.CancelledError:
                pass
            except asyncio.TimeoutError:
                self._watchdog_cancel_timeouts_total += 1
                self._log_event(
                    "warning",
                    "strategy_runner.watchdog_cancel_timeout",
                    timeout_s=float(self._cancel_timeout_s),
                )
            except Exception:
                pass

        self._log_event(
            "info",
            "strategy_runner.shutdown",
        )

        async with self._lock:
            run_ids = list(self._tasks.keys())

        for rid in run_ids:
            await self.stop_run(run_id=rid)

    async def status(self) -> dict[str, Any]:
        await self._prune_done_runs()
        async with self._lock:
            items = [
                {
                    "run_id": rid,
                    "strategy_id": self._run_to_strategy.get(rid),
                    "task_alive": bool(t and not t.done()),
                    "engine": str(self._run_engine.get(rid) or "python"),
                    "cpp_cmd_resolved": self._run_cpp_cmd.get(rid),
                    "cpp_hello": self._run_cpp_hello.get(rid),
                    "cpp_restart_count": int(
                        self._run_cpp_restart_count.get(rid) or 0
                    ),
                    "cpp_last_restart_ts": self._run_cpp_last_restart_ts.get(
                        rid
                    ),
                    "cpp_next_restart_ts": self._run_cpp_next_restart_ts.get(
                        rid
                    ),
                    "cpp_last_exit_code": self._run_cpp_last_exit_code.get(
                        rid
                    ),
                    "cpp_last_stderr_tail": self._run_cpp_last_stderr_tail.get(
                        rid
                    ),
                    "cpp_last_error": self._run_cpp_last_error.get(rid),
                    "loop_last_ms": self._run_loop_last_ms.get(rid),
                    "consecutive_errors": int(
                        self._run_consecutive_errors.get(rid) or 0
                    ),
                }
                for rid, t in self._tasks.items()
            ]
        wd = self._watchdog_task
        for it in items:
            rid = str(it.get("run_id") or "")
            if not rid:
                continue

            samples = None
            async with self._lock:
                samples = self._run_loop_samples_ms.get(rid)
                if samples:
                    xs = sorted(float(x) for x in samples)
                    n = len(xs)
                    if n:
                        p50 = xs[int(0.50 * (n - 1))]
                        p95 = xs[int(0.95 * (n - 1))]
                        it["loop_p50_ms"] = float(p50)
                        it["loop_p95_ms"] = float(p95)
                        it["loop_samples_n"] = int(n)
            try:
                row = await get_strategy_run(
                    db_path=self._db_path,
                    run_id=rid,
                )
            except Exception:
                row = None
            if row is None:
                continue
            it["db"] = {
                "status": row.get("status"),
                "started_at": row.get("started_at"),
                "stopped_at": row.get("stopped_at"),
                "symbols": row.get("symbols"),
                "interval": row.get("interval"),
                "last_heartbeat": row.get("last_heartbeat"),
                "last_error": row.get("last_error"),
            }

        return {
            "active": items,
            "active_count": int(len(items)),
            "watchdog_task_alive": bool(wd is not None and not wd.done()),
            "watchdog_interval_s": float(self._watchdog_interval_s),
            "heartbeat_timeout_s": float(self._heartbeat_timeout_s),
            "heartbeat_write_interval_s": float(
                self._heartbeat_write_interval_s
            ),
            "cancel_timeout_s": float(self._cancel_timeout_s),
            "poll_interval_s": float(self._poll_interval_s),
            "max_active_runs": int(self._max_active_runs),
            "max_consecutive_errors": int(self._max_consecutive_errors),
            "error_cooldown_s": float(self._error_cooldown_s),
            "auto_restart_on_heartbeat_timeout": bool(
                self._auto_restart_on_heartbeat_timeout
            ),
            "auto_restart_max_attempts": int(self._auto_restart_max_attempts),
            "auto_restart_window_s": int(self._auto_restart_window_s),
            "auto_restart_cooldown_s": float(self._auto_restart_cooldown_s),
            "watchdog_last_tick": self._watchdog_last_tick,
            "watchdog_tick_count": int(self._watchdog_tick_count),
            "watchdog_last_error": self._watchdog_last_error,
            "watchdog_done_total": int(self._watchdog_done_total),
            "watchdog_heartbeat_timeouts_total": int(
                self._watchdog_heartbeat_timeouts_total
            ),
            "watchdog_db_update_errors_total": int(
                self._watchdog_db_update_errors_total
            ),
            "watchdog_cancel_timeouts_total": int(
                self._watchdog_cancel_timeouts_total
            ),
        }

    async def cleanup_stale_runs(self) -> dict[str, Any]:
        async with self._lock:
            exclude = [
                rid
                for rid, t in self._tasks.items()
                if t is not None and not t.done()
            ]
        return await cleanup_stale_strategy_runs(
            db_path=self._db_path,
            exclude_run_ids=exclude,
        )

    async def start_run(
        self,
        *,
        strategy_id: str,
    ) -> dict[str, Any]:
        strategy_id = str(strategy_id).strip()
        if not strategy_id:
            raise ValueError("strategy_id required")

        await self._prune_done_runs()

        now = int(time.time())
        s = await get_strategy(db_path=self._db_path, strategy_id=strategy_id)
        if s is None:
            raise ValueError("strategy not found")

        account_type = str(s.get("account_type") or "").strip()
        if account_type != AccountType.SPOT.value:
            raise ValueError("only SPOT is supported for now")

        cfg = s.get("config")
        strategy_cfg = cfg if isinstance(cfg, dict) else {}

        engine = str(strategy_cfg.get("engine") or "python").strip().lower()
        if not engine:
            engine = "python"

        effective_symbols: list[str] = list(s.get("symbols") or [])
        override_symbols = strategy_cfg.get("symbols")
        if isinstance(override_symbols, list):
            effective_symbols = [
                str(x).strip()
                for x in override_symbols
                if str(x).strip()
            ]

        effective_interval = str(
            strategy_cfg.get("interval")
            or s.get("interval")
            or "1m"
        ).strip()
        if not effective_interval:
            effective_interval = "1m"

        effective_limit = int(
            strategy_cfg.get("limit")
            or s.get("limit")
            or 200
        )
        if effective_limit <= 0:
            effective_limit = 200

        run_strategy = dict(s)
        run_strategy["symbols"] = list(effective_symbols)
        run_strategy["interval"] = str(effective_interval)
        run_strategy["limit"] = int(effective_limit)
        run_strategy["engine"] = str(engine)

        run_id = str(uuid.uuid4())
        mode = _trading_mode(self._config)
        _assert_live_trading_allowed(self._config)
        venue = (self._config.exchange.name or "binance").lower()

        # 【并发启停的核心：Event 标志与 Task 投递】
        # 为当前这个全新的策略运行分配一个专有的信号灯 (asyncio.Event)。
        # 当我们需要停止它时，不管是通过 API 还是看门狗，只需要调用 stop_flag.set() 就可以了。
        stop_flag = asyncio.Event()

        async with self._lock:
            # 严格防范超发，保证最大运行策略数
            if len(self._tasks) >= int(self._max_active_runs):
                raise ValueError("too many active runs")

            for rid, sid in self._run_to_strategy.items():
                if sid != strategy_id:
                    continue
                raise ValueError("strategy already running")

            self._stop_flags[run_id] = stop_flag
            self._run_to_strategy[run_id] = strategy_id
            self._run_consecutive_errors[run_id] = 0
            self._run_engine[run_id] = str(engine)

        try:
            # (日志与状态入库操作...)
            await insert_trading_engine_run(
                db_path=self._db_path,
                run_id=run_id,
                created_at=now,
                mode="strategy",
                venue=venue,
                config={
                    "strategy_id": strategy_id,
                    "mode": mode,
                    "account_type": account_type,
                    "engine": str(engine),
                    "symbols": list(effective_symbols),
                    "interval": str(effective_interval),
                    "limit": int(effective_limit),
                },
            )

            await insert_strategy_run(
                db_path=self._db_path,
                run_id=run_id,
                strategy_id=strategy_id,
                created_at=now,
                started_at=now,
                status="running",
                mode=mode,
                account_type=account_type,
                symbols=list(effective_symbols),
                interval=str(effective_interval),
            )
        except Exception:
            # 失败了就要从字典里清理掉刚才加的记录（回滚缓存状态）
            async with self._lock:
                self._stop_flags.pop(run_id, None)
                self._run_to_strategy.pop(run_id, None)
                self._run_consecutive_errors.pop(run_id, None)
                self._run_engine.pop(run_id, None)
            raise

        # 【派发后台协程】
        # 这里是非阻塞操作，真正的策略死循环包装在 _run_loop 里。
        # FastAPI 会立刻将结果 return 回前端，而策略在后台默默开始运行。
        async with self._lock:
            self._tasks[run_id] = asyncio.create_task(
                self._run_loop(run_id=run_id, strategy=run_strategy)
            )

        return {
            "run_id": run_id,
            "strategy_id": strategy_id,
            "status": "running",
            "mode": mode,
            "started_at": now,
        }

    # 【强制结束策略运行】
    async def stop_run(self, *, run_id: str) -> dict[str, Any]:
        run_id = str(run_id).strip()
        if not run_id:
            raise ValueError("run_id required")

        # 1. 把对应策略的各类资源句柄取出来
        async with self._lock:
            stop_flag = self._stop_flags.get(run_id)
            task = self._tasks.get(run_id)
            cpp_proc = self._cpp_procs.pop(run_id, None)
            # 清理大量内部追踪状态...
            self._run_cpp_cmd.pop(run_id, None)
            self._run_cpp_hello.pop(run_id, None)
            self._run_cpp_restart_count.pop(run_id, None)
            self._run_cpp_last_restart_ts.pop(run_id, None)
            self._run_cpp_next_restart_ts.pop(run_id, None)
            self._run_cpp_last_exit_code.pop(run_id, None)
            self._run_cpp_last_stderr_tail.pop(run_id, None)
            self._run_cpp_last_error.pop(run_id, None)
            self._run_cpp_last_failure_ts.pop(run_id, None)

        # 2. 温和的通知：亮起停止灯，如果策略内部在等，就会立刻退出 _run_loop 中的死循环
        if stop_flag is not None:
            stop_flag.set()
            
        # 3. 强硬的取消：直接抛 CancelledError 给 _run_loop 协程
        if task is not None:
            task.cancel()
            try:
                # 给协程一定的时间自己做清理工作，如果超时了还不退，则强制放弃等待 (TimeoutError)
                if self._cancel_timeout_s > 0:
                    await asyncio.wait_for(
                        task,
                        timeout=self._cancel_timeout_s,
                    )
                else:
                    await task
            except asyncio.CancelledError:
                pass
            except asyncio.TimeoutError:
                self._watchdog_cancel_timeouts_total += 1
                self._log_event(
                    "warning",
                    "strategy_runner.stop_run_cancel_timeout",
                    run_id=run_id,
                    timeout_s=float(self._cancel_timeout_s),
                )
            except Exception:
                pass

        # 4. 如果是 C++ 引擎，跨系统的底层管道以及子进程需要被杀掉
        if cpp_proc is not None:
            try:
                await cpp_proc.stop()
            except Exception:
                pass

        now = int(time.time())
        await update_strategy_run(
            db_path=self._db_path,
            run_id=run_id,
            status="stopped",
            stopped_at=now,
            last_heartbeat=now,
        )

        async with self._lock:
            self._stop_flags.pop(run_id, None)
            self._tasks.pop(run_id, None)
            self._run_to_strategy.pop(run_id, None)
            self._run_consecutive_errors.pop(run_id, None)
            self._run_engine.pop(run_id, None)
            self._run_cpp_cmd.pop(run_id, None)
            self._run_cpp_hello.pop(run_id, None)
            self._run_cpp_restart_count.pop(run_id, None)
            self._run_cpp_last_restart_ts.pop(run_id, None)
            self._run_cpp_next_restart_ts.pop(run_id, None)
            self._run_cpp_last_exit_code.pop(run_id, None)
            self._run_cpp_last_stderr_tail.pop(run_id, None)
            self._run_cpp_last_error.pop(run_id, None)
            self._run_cpp_last_failure_ts.pop(run_id, None)

        self._log_event(
            "info",
            "strategy_runner.run_stopped",
            run_id=run_id,
            stopped_at=now,
        )
        return {"run_id": run_id, "status": "stopped", "stopped_at": now}

    # 【策略协程主干：_run_loop】
    # 这是每一个策略被分配到的专职执行协程。
    # 根据 Engine (Python / C++) 的不同，行为截然不同：对于 C++ 引擎，它是与独立子进程沟通的桥梁。
    async def _run_loop(
        self,
        *,
        run_id: str,
        strategy: dict[str, Any],
    ) -> None:
        now = int(time.time())
        await update_strategy_run(
            db_path=self._db_path,
            run_id=run_id,
            last_heartbeat=now,
            last_error=None,
        )

        last_heartbeat_write_ts: int = int(now)

        symbols: list[str] = list(strategy.get("symbols") or [])
        interval = str(strategy.get("interval") or "1m")
        limit = int(strategy.get("limit") or 200)
        code = str(strategy.get("code") or "")
        cfg = strategy.get("config")
        config = cfg if isinstance(cfg, dict) else {}

        engine = str(
            strategy.get("engine") or config.get("engine") or "python"
        )
        engine = engine.strip().lower()
        if not engine:
            engine = "python"

        qty = float(config.get("qty", 0.0) or 0.0)
        if qty <= 0:
            qty = 0.001

        sym_state: dict[str, _SymbolState] = {
            s: _SymbolState() for s in symbols
        }

        prev_error_text: str | None = None

        async with self._lock:
            self._run_consecutive_errors[run_id] = 0

        cpp_proc: JsonLineSubprocess | None = None
        
        # === C++ 引擎子进程模式 ===
        if engine == "cpp_subprocess":
            timeout_s = float(config.get("cpp_timeout_s") or 1.0)
            cmd_cfg = config.get("cpp_cmd")
            cpp_mode = str(config.get("cpp_mode") or "").strip().lower()
            cmd: list[str]
            if isinstance(cmd_cfg, list):
                cmd = [str(x) for x in cmd_cfg if str(x).strip()]
            elif isinstance(cmd_cfg, str) and cmd_cfg.strip():
                # 安全解析命令行为数组，防止 Shell 注入漏洞
                cmd = [
                    str(x)
                    for x in shlex.split(cmd_cfg, posix=False)
                    if str(x).strip()
                ]
            elif cpp_mode == "demo":
                cmd = _demo_cpp_cmd()
            else:
                stub_path = (
                    Path(__file__).resolve().parent / "cpp_strategy_stub.py"
                )
                cmd = [sys.executable, "-u", str(stub_path)]

            if not cmd:
                now2 = int(time.time())
                await update_strategy_run(
                    # ... 省略入库状态写入 ...
                    db_path=self._db_path,
                    run_id=run_id,
                    status="error",
                    last_error="cpp_subprocess cmd is empty",
                    last_heartbeat=now2,
                    stopped_at=now2,
                )
                return

            # 【封装了 asyncio.create_subprocess_exec 的通信对象】
            # 这个对象会启动操作系统级别的子进程，并通过标准管道 (stdin/stdout/stderr) 与其基于 JSON 流通信
            cpp_proc = JsonLineSubprocess(cmd=cmd, strict_request_id=True)
            try:
                try:
                    # 握手检查：刚启动进程要尝试 ping-pong，要求子进程在超时限制内回应，否则干掉
                    hello_res = await cpp_proc.request(
                        payload={"type": "hello"},
                        timeout_s=max(0.1, timeout_s),
                    )
                    hello_msg = (
                        dict(hello_res.response)
                        if isinstance(hello_res.response, dict)
                        else {"raw": hello_res.response}
                    )
                    if bool(hello_msg.get("ok")):
                        async with self._lock:
                            self._run_cpp_hello[run_id] = hello_msg
                except Exception:
                    pass
                await cpp_proc.request(
                    payload={"type": "ping"},
                    timeout_s=max(0.1, timeout_s),
                )
            except Exception as e:
                now2 = int(time.time())
                await update_strategy_run(
                    db_path=self._db_path,
                    run_id=run_id,
                    status="error",
                    last_error=str(e),
                    last_heartbeat=now2,
                    stopped_at=now2,
                )
                try:
                    await cpp_proc.stop()
                except Exception:
                    pass
                return

            async with self._lock:
                self._cpp_procs[run_id] = cpp_proc
                self._run_cpp_cmd[run_id] = list(cmd)
                self._run_cpp_restart_count[run_id] = 0
                self._run_cpp_last_restart_ts[run_id] = None
                self._run_cpp_next_restart_ts[run_id] = None
                self._run_cpp_last_exit_code[run_id] = None
                self._run_cpp_last_stderr_tail[run_id] = []
                self._run_cpp_last_error[run_id] = None
                self._run_cpp_last_failure_ts[run_id] = None

        strat_obj: Any | None = None
        if engine == "python":
            try:
                strat_obj = _load_strategy_from_code(code)
            except Exception as e:
                now2 = int(time.time())
                await update_strategy_run(
                    db_path=self._db_path,
                    run_id=run_id,
                    status="error",
                    last_error=str(e),
                    last_heartbeat=now2,
                    stopped_at=now2,
                )
                return

            if not hasattr(strat_obj, "populate_indicators"):
                now2 = int(time.time())
                await update_strategy_run(
                    db_path=self._db_path,
                    run_id=run_id,
                    status="error",
                    last_error="Strategy missing populate_indicators(df)",
                    last_heartbeat=now2,
                    stopped_at=now2,
                )
                return

            if not hasattr(strat_obj, "populate_signals"):
                now2 = int(time.time())
                await update_strategy_run(
                    db_path=self._db_path,
                    run_id=run_id,
                    status="error",
                    last_error="Strategy missing populate_signals(df)",
                    last_heartbeat=now2,
                    stopped_at=now2,
                )
                return

        try:
            while True:
                loop_t0 = perf_counter()
                async with self._lock:
                    stop_flag = self._stop_flags.get(run_id)
                if stop_flag is None or stop_flag.is_set():
                    return

                ts = int(time.time())

                if (
                    float(self._heartbeat_write_interval_s) <= 0
                    or (ts - int(last_heartbeat_write_ts))
                    >= float(self._heartbeat_write_interval_s)
                ):
                    await update_strategy_run(
                        db_path=self._db_path,
                        run_id=run_id,
                        last_heartbeat=ts,
                    )
                    last_heartbeat_write_ts = int(ts)

                any_error = False
                last_error: str | None = None
                any_success = False
                for sym in symbols:
                    state = sym_state.get(sym)
                    if state is None:
                        state = _SymbolState()
                        sym_state[sym] = state

                    try:
                        candles = await self._hub.get_klines(
                            account_type=AccountType.SPOT,
                            symbol=sym,
                            interval=interval,
                            limit=limit,
                        )
                    except Exception as e:
                        any_error = True
                        last_error = str(e)
                        continue

                    if not candles:
                        continue

                    try:
                        last_time = int((candles[-1] or {}).get("time"))
                    except Exception:
                        continue

                    if state.last_bar_time is None:
                        state.last_bar_time = last_time
                        continue
                    if last_time == state.last_bar_time:
                        continue
                    state.last_bar_time = last_time

                    signal_time: int = last_time
                    try:
                        if len(candles) >= 2:
                            signal_time = int(
                                (candles[-2] or {}).get("time")
                            )
                    except Exception:
                        signal_time = last_time

                    price_hint: float | None = None
                    try:
                        c0 = candles[-1] or {}
                        if "open" in c0:
                            price_hint = float(c0.get("open"))
                        elif "close" in c0:
                            price_hint = float(c0.get("close"))
                    except Exception:
                        price_hint = None

                    buy = False
                    sell = False

                    if engine == "cpp_subprocess":
                        timeout_s = float(config.get("cpp_timeout_s") or 1.0)
                        try:
                            proc = cpp_proc
                            if proc is None:
                                raise RuntimeError("cpp subprocess not ready")
                            res = await proc.request(
                                payload={
                                    "type": "compute_signals",
                                    "run_id": run_id,
                                    "symbol": sym,
                                    "interval": interval,
                                    "has_position": bool(state.has_position),
                                    "candles": list(candles),
                                    "config": dict(config),
                                },
                                timeout_s=max(0.1, timeout_s),
                            )
                            msg = res.response
                            if not bool(msg.get("ok")):
                                any_error = True
                                last_error = str(msg.get("error") or msg)
                                continue
                            buy = bool(msg.get("buy"))
                            sell = bool(msg.get("sell"))
                            any_success = True

                            log_signals = bool(
                                config.get("log_cpp_signals") or False
                            )
                            if log_signals or buy or sell:
                                try:
                                    await insert_trading_event(
                                        db_path=self._db_path,
                                        event_id=str(uuid.uuid4()),
                                        created_at=int(time.time()),
                                        run_id=run_id,
                                        entity_type="strategy",
                                        entity_id=str(run_id),
                                        event_type="strategy.signal",
                                        payload=json.dumps(
                                            {
                                                "engine": "cpp_subprocess",
                                                "symbol": sym,
                                                "interval": interval,
                                                "signal_time": int(
                                                    signal_time
                                                ),
                                                "has_position": bool(
                                                    state.has_position
                                                ),
                                                "buy": bool(buy),
                                                "sell": bool(sell),
                                                "reason": msg.get("reason"),
                                                "change": msg.get("change"),
                                                "threshold": msg.get(
                                                    "threshold"
                                                ),
                                                "in_cooldown": msg.get(
                                                    "in_cooldown"
                                                ),
                                                "cooldown_left": msg.get(
                                                    "cooldown_left"
                                                ),
                                                "cpp_request_id": msg.get(
                                                    "request_id"
                                                ),
                                                "cpp_ts": msg.get("ts"),
                                            },
                                            ensure_ascii=False,
                                            separators=(",", ":"),
                                        ),
                                    )
                                except Exception:
                                    pass
                        except Exception as e:
                            any_error = True
                            last_error = str(e)
                            try:
                                await self._handle_cpp_subprocess_error(
                                    run_id=run_id,
                                    proc=proc,
                                    config=config,
                                    error=e,
                                )
                            except Exception:
                                pass
                            continue
                    else:
                        # === Python 引擎模式 ===
                        # 这里会在当前协程直接执行策略代码 (利用 pandas) 
                        try:
                            df = pd.DataFrame(list(candles))
                            if "time" not in df.columns:
                                continue
                            df = df.sort_values("time").reset_index(
                                drop=True
                            )
                            if len(df) < 2:
                                continue

                            assert strat_obj is not None
                            # 传入 K 线字典数组转换成 DataFrame 给前线策略计算指标
                            out = strat_obj.populate_indicators(df.copy())
                            if out is not None:
                                df = out
                            # 计算出买卖信号 (buy/sell 列)
                            out = strat_obj.populate_signals(df)
                            if out is not None:
                                df = out

                            if len(df) < 2:
                                continue
                        except Exception as e:
                            any_error = True
                            last_error = str(e)
                            continue

                        try:
                            # 提取倒数第二根 K 线的信号 (这是因为最后一根 K 线尚未收盘，信号可能在跳动)
                            if "buy" in df.columns:
                                buy = bool(df.iloc[-2]["buy"])
                            if "sell" in df.columns:
                                sell = bool(df.iloc[-2]["sell"])
                        except Exception:
                            buy = False
                            sell = False

                        any_success = True

                    # 3. 交易信号执行与持仓状态机 (State Machine)防抖
                    # 通过 _SymbolState 里的 has_position 判断，防止在这个 K 线期间一直重复下单
                    if buy and (not state.has_position):
                        ok = await self._place_spot_order(
                            run_id=run_id,
                            symbol=sym,
                            side="buy",
                            qty=qty,
                            price_hint=price_hint,
                            signal_time=int(signal_time),
                        )
                        if ok:
                            state.has_position = True  # 标记为已持有，必须等卖出信号才能再次操作
                    elif sell and state.has_position:
                        ok = await self._place_spot_order(
                            run_id=run_id,
                            symbol=sym,
                            side="sell",
                            qty=qty,
                            price_hint=price_hint,
                            signal_time=int(signal_time),
                        )
                        if ok:
                            state.has_position = False  # 标记为空仓，可以再次接收买入信号

                if any_error and (not any_success):
                    async with self._lock:
                        prev = int(
                            self._run_consecutive_errors.get(run_id) or 0
                        )
                        cur = prev + 1
                        self._run_consecutive_errors[run_id] = cur

                    err_text = last_error or "strategy error"
                    if prev_error_text != err_text:
                        await update_strategy_run(
                            db_path=self._db_path,
                            run_id=run_id,
                            last_error=err_text,
                        )
                        prev_error_text = err_text

                    if (
                        self._max_consecutive_errors > 0
                        and cur >= int(self._max_consecutive_errors)
                    ):
                        now2 = int(time.time())
                        await update_strategy_run(
                            db_path=self._db_path,
                            run_id=run_id,
                            status="error",
                            last_error=(
                                "max_consecutive_errors exceeded: "
                                + str(last_error or "strategy error")
                            ),
                            last_heartbeat=now2,
                            stopped_at=now2,
                        )
                        self._log_event(
                            "warning",
                            "strategy_runner.max_consecutive_errors",
                            run_id=run_id,
                            consecutive_errors=int(cur),
                            max_consecutive_errors=int(
                                self._max_consecutive_errors
                            ),
                        )
                        return

                    loop_dt_ms = (perf_counter() - loop_t0) * 1000.0
                    async with self._lock:
                        self._run_loop_last_ms[run_id] = float(loop_dt_ms)
                        buf = self._run_loop_samples_ms.get(run_id)
                        if buf is None:
                            buf = deque(maxlen=200)
                            self._run_loop_samples_ms[run_id] = buf
                        buf.append(float(loop_dt_ms))

                    sleep_s = float(self._poll_interval_s)
                    if float(self._error_cooldown_s) > sleep_s:
                        sleep_s = float(self._error_cooldown_s)
                    await asyncio.sleep(sleep_s)
                elif any_error:
                    err_text = last_error or "strategy error"
                    if prev_error_text != err_text:
                        await update_strategy_run(
                            db_path=self._db_path,
                            run_id=run_id,
                            last_error=err_text,
                        )
                        prev_error_text = err_text
                    async with self._lock:
                        self._run_consecutive_errors[run_id] = 0

                    loop_dt_ms = (perf_counter() - loop_t0) * 1000.0
                    async with self._lock:
                        self._run_loop_last_ms[run_id] = float(loop_dt_ms)
                        buf = self._run_loop_samples_ms.get(run_id)
                        if buf is None:
                            buf = deque(maxlen=200)
                            self._run_loop_samples_ms[run_id] = buf
                        buf.append(float(loop_dt_ms))

                    await asyncio.sleep(self._poll_interval_s)
                else:
                    async with self._lock:
                        self._run_consecutive_errors[run_id] = 0
                    if prev_error_text is not None:
                        await update_strategy_run(
                            db_path=self._db_path,
                            run_id=run_id,
                            last_error=None,
                        )
                        prev_error_text = None

                    loop_dt_ms = (perf_counter() - loop_t0) * 1000.0
                    async with self._lock:
                        self._run_loop_last_ms[run_id] = float(loop_dt_ms)
                        buf = self._run_loop_samples_ms.get(run_id)
                        if buf is None:
                            buf = deque(maxlen=200)
                            self._run_loop_samples_ms[run_id] = buf
                        buf.append(float(loop_dt_ms))

                    await asyncio.sleep(self._poll_interval_s)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            now2 = int(time.time())
            await update_strategy_run(
                db_path=self._db_path,
                run_id=run_id,
                status="error",
                last_error=str(e),
                last_heartbeat=now2,
                stopped_at=now2,
            )
            return
        finally:
            async with self._lock:
                p = self._cpp_procs.pop(run_id, None)
                self._run_cpp_cmd.pop(run_id, None)
                self._run_cpp_hello.pop(run_id, None)
                self._run_cpp_restart_count.pop(run_id, None)
                self._run_cpp_last_restart_ts.pop(run_id, None)
                self._run_cpp_next_restart_ts.pop(run_id, None)
                self._run_cpp_last_exit_code.pop(run_id, None)
                self._run_cpp_last_stderr_tail.pop(run_id, None)
                self._run_cpp_last_error.pop(run_id, None)
                self._run_cpp_last_failure_ts.pop(run_id, None)
            if p is not None:
                try:
                    await p.stop()
                except Exception:
                    pass

    # 【核心交易执行引擎】
    # 当 _run_loop 中的 Python 逻辑或者 C++ 引擎返回了 buy/sell == True 时，
    # 就会触发这个函数的调用去交易所真正执行下单动作。
    async def _place_spot_order(
        self,
        *,
        run_id: str,
        symbol: str,
        side: str,
        qty: float,
        price_hint: float | None,
        signal_time: int,
    ) -> bool:
        now = int(time.time())
        venue = (self._config.exchange.name or "binance").lower()

        # 生成内部的追踪 ID
        order_id = str(uuid.uuid4())
        client_order_id = str(uuid.uuid4())

        # 1. 【前置风控拦截 (Pre-Trade Risk Control)】
        # 即使策略生病发了疯，要求买 1 个亿的 BTC，这里也会根据全局风控配置把它拦下来
        try:
            await assert_order_risk_allowed(
                config=self._config,
                db_path=self._db_path,
                account_type=AccountType.SPOT.value,
                qty=float(qty),
                price=float(price_hint) if price_hint is not None else None,
            )
        except RiskRejected as e:
            # 如果风控拒绝了，绝不下单，直接把被拒绝的耻辱柱写进数据库事件里
            await insert_trading_event(
                db_path=self._db_path,
                event_id=str(uuid.uuid4()),
                created_at=now,
                run_id=run_id,
                entity_type="strategy",
                entity_id=str(run_id),
                event_type="strategy.order.risk_rejected",
                payload=json.dumps(
                    {
                        "symbol": symbol,
                        "side": side,
                        "qty": float(qty),
                        "signal_time": int(signal_time),
                        "status_code": int(e.status_code),
                        "detail": str(e.detail),
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            )
            return False

        # 2. 【落表：在本地数据库先入库一笔 Pending 订单】
        # 为什么要在发往交易所前写库？防丢单！
        # 如果发给交易所刚发出去，服务器断电了，凭着这条 local 库里的 client_order_id，
        # 重启后依然可以去交易所查询这笔单子到底成交了没有。
        await insert_trading_order(
            db_path=self._db_path,
            order_id=order_id,
            client_order_id=client_order_id,
            created_at=now,
            updated_at=now,
            run_id=run_id,
            venue=venue,
            account_type=AccountType.SPOT.value,
            symbol=symbol,
            side=side,
            order_type="market",
            time_in_force=None,
            price=None,
            qty=float(qty),
            status="new",
            exchange_order_id=None,
            reduce_only=0,
            position_side=None,
            margin_mode=None,
            leverage=None,
            error_text=None,
            raw={
                "source": "strategy_runner",
                "signal_time": int(signal_time),
            },
        )

        await insert_trading_event(
            db_path=self._db_path,
            event_id=str(uuid.uuid4()),
            created_at=now,
            run_id=run_id,
            entity_type="order",
            entity_id=order_id,
            event_type="strategy.place_order.request",
            payload=json.dumps(
                {
                    "symbol": symbol,
                    "side": side,
                    "order_type": "market",
                    "qty": float(qty),
                    "client_order_id": client_order_id,
                    "signal_time": int(signal_time),
                },
                ensure_ascii=False,
                separators=(",", ":"),
            ),
        )

        # 3. 【真实交易发出 API (通过 Broker 层)】
        # 这里调用我们封装好的 spot_broker (它是基于 CCXT 或 Binance 原生 SDK 实现的)去交易所下市价单
        try:
            raw_order = await self._spot_broker.create_order(
                symbol=symbol,
                side=side,
                order_type="market",
                qty=float(qty),
                price=None,
                client_order_id=client_order_id,
                time_in_force=None,
                reduce_only=False,
                position_side=None,
                margin_mode=None,
                leverage=None,
            )
        except Exception as e:
            # 交易所报错了（比如余额不足、精度不对等），更新数据库里的订单状态为 error 并记录失败原因
            await update_trading_order_by_client_order_id(
                db_path=self._db_path,
                client_order_id=client_order_id,
                updated_at=int(time.time()),
                status="error",
                error_text=str(e),
                raw={"error": str(e)},
            )
            await insert_trading_event(
                db_path=self._db_path,
                event_id=str(uuid.uuid4()),
                created_at=int(time.time()),
                run_id=run_id,
                entity_type="order",
                entity_id=order_id,
                event_type="strategy.place_order.error",
                payload=json.dumps(
                    {"error": str(e)},
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            )
            return False

        exchange_order_id = str(raw_order.get("id") or "") or None
        exchange_status = str(raw_order.get("status") or "") or None
        status = exchange_status or "open"
        filled_qty = raw_order.get("filled")
        avg_price = raw_order.get("average")
        if avg_price is None:
            avg_price = raw_order.get("avgPrice")

        await update_trading_order_by_client_order_id(
            db_path=self._db_path,
            client_order_id=client_order_id,
            updated_at=int(time.time()),
            status=status,
            exchange_order_id=exchange_order_id,
            filled_qty=float(filled_qty) if filled_qty is not None else None,
            avg_price=float(avg_price) if avg_price is not None else None,
            exchange_status=exchange_status,
            last_refreshed_at=int(time.time()),
            error_text=None,
            raw=raw_order,
        )

        await insert_trading_event(
            db_path=self._db_path,
            event_id=str(uuid.uuid4()),
            created_at=int(time.time()),
            run_id=run_id,
            entity_type="order",
            entity_id=order_id,
            event_type="strategy.place_order.ok",
            payload=json.dumps(
                {
                    "exchange_order_id": exchange_order_id,
                    "status": status,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            ),
        )

        return True
