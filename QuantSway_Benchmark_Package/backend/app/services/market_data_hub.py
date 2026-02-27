from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any

from fastapi import WebSocket
from starlette.websockets import WebSocketDisconnect

from app.core.config import AppConfig
from app.domain.enums import AccountType
from app.services.binance_ws_provider import BinanceWsKlineProvider
from app.services.market_data_provider import (
    CcxtExchangeProvider,
    MarketDataProvider,
    MockMarketDataProvider,
)


# 【订阅标识：数据类 (dataclass)】
# @dataclass(frozen=True) 创建了一个不可变的数据对象。
# 为什么要 frozen=True？因为不可变对象（如 tuple、frozenset）是可以被哈希 (hashable) 的。
# 只有可哈希的对象，才能作为字典 (dict) 和集合 (set) 的 Key。
# 这里 KlineSubKey 就是用来区分不同的订阅频道，比如 "BTCUSDT-1m-SPOT"
@dataclass(frozen=True, slots=True)
class KlineSubKey:
    symbol: str
    interval: str
    account_type: AccountType


# 【核心概念：市场数据中枢 (MarketDataHub)】
# 这里应用了典型的 Pub/Sub (发布者/订阅者) 模式。前端成百上千个页面可能都在看同一个币种的同一根 K 线，
# 我们绝不能让每个客户端都去抓取一次交易所 API。Hub 的作用就是：
# - 收集所有客户端的订阅需求。
# - 相同需求 (Key相同) 只向交易所发起一个底层连接/轮询任务。
# - 拿到行情数据后，"广播"给所有订阅了该 Key 的 WebSocket 客户端。
class MarketDataHub:
    def __init__(
        self,
        *,
        config: AppConfig,
        provider: MarketDataProvider | None = None,
        poll_interval_s: float = 1.0,
        snapshot_ttl_s: float = 1.0,
        max_cache_size: int = 1500,
    ) -> None:
        self._config = config
        if provider is None:
            provider_name = (config.market_data.provider or "ccxt").lower()
            exchange_name = (
                str(config.exchange.name or "binance").strip().lower()
            )
            if provider_name == "binance_ws" and exchange_name == "binance":
                self._provider = BinanceWsKlineProvider(
                    config=config,
                    max_cache_size=max_cache_size,
                    idle_ttl_s=config.market_data.ws_idle_ttl_s,
                )
            elif provider_name == "mock":
                self._provider = MockMarketDataProvider(config=config)
            else:
                self._provider = CcxtExchangeProvider(
                    config=config,
                    min_interval_s=config.market_data.ccxt_min_interval_s,
                    max_retries=config.market_data.ccxt_max_retries,
                )
            self._own_provider = True
        else:
            self._provider = provider
            self._own_provider = False
        self._poll_interval_s = float(poll_interval_s)
        self._snapshot_ttl_s = float(snapshot_ttl_s)
        self._max_cache_size = int(max_cache_size)

        # 【并发控制原语：协程锁 asyncio.Lock】
        # Python asyncio 是单线程的，按理说不会有基于线程的上下文切换问题。
        # 但是，一旦你的代码里出现了 `await`，当前协程就会交出控制权 (yield control)，
        # 此时其他协程可能会运行并修改类的内部状态（比如字典）。
        # 如果你想在一连串包含 await 的操作中保护某些数据结构，就必须使用 asyncio.Lock()。
        self._lock = asyncio.Lock()
        
        # 订阅者表：Key 对应了一群 WebSocket 客户端集合
        self._subscribers: dict[KlineSubKey, set[WebSocket]] = {}
        
        # 后台轮询任务表：Key 对应了一个专门去拉取行情数据的协程 Task
        self._tasks: dict[KlineSubKey, asyncio.Task[None]] = {}

        # 内存缓存数据，保存最新的一根 K 线和历史 K 线
        self._last_bar: dict[KlineSubKey, dict[str, Any]] = {}
        self._candles: dict[KlineSubKey, list[dict[str, Any]]] = {}
        self._candles_ts: dict[KlineSubKey, float] = {}

        self._get_total = 0
        self._get_cache_hit = 0
        self._get_provider_fetch = 0
        self._get_err = 0
        self._last_error: str | None = None
        self._last_error_ts: float | None = None

    # 【订阅方法：按需加载】
    # 每当有一个 WebSocket 客户端连接到 `/ws/klines`，就会调用此方法。
    async def subscribe(
        self,
        *,
        key: KlineSubKey,
        websocket: WebSocket,
    ) -> None:
        # 进入临界区，锁定这部分代码直到退出 (类似 Java 的 synchronized 块)
        async with self._lock:
            subs = self._subscribers.setdefault(key, set())
            subs.add(websocket)
            
            # 【神奇的地方：后台任务启动】
            # 如果这是针对该 Key 的"第一个"订阅者，我们就用 asyncio.create_task()
            # 把它丢到事件循环中去后台异步执行 _run_subscription()。
            # 这不会阻塞当前请求，WebSocket 会立刻连上，而后台任务自己在那不断拉取数据。
            if key not in self._tasks:
                self._tasks[key] = asyncio.create_task(
                    self._run_subscription(key)
                )

    # 【取消订阅：资源回收】
    # 客户端断开连接时，将其从集合中移除。如果集合空了（没人看了），
    # _run_subscription 后台任务将在下一次循环中发现这个情况并自行退出。
    async def unsubscribe(
        self,
        *,
        key: KlineSubKey,
        websocket: WebSocket,
    ) -> None:
        async with self._lock:
            subs = self._subscribers.get(key)
            if not subs:
                return
            subs.discard(websocket)
            if not subs:
                self._subscribers.pop(key, None)

    # 【关闭服务：优雅退出】
    async def shutdown(self) -> None:
        async with self._lock:
            tasks = list(self._tasks.values())
            self._tasks.clear()
            self._subscribers.clear()

        # 调用 task.cancel() 向所有正在跑的后台拉取任务发送 CancelledError
        for t in tasks:
            t.cancel()
        # 等待所有取消的任务真正退出完毕（捕获了异常），确保毫无残留
        await asyncio.gather(*tasks, return_exceptions=True)

        if self._own_provider:
            await self._provider.shutdown()

    async def status(self) -> dict[str, Any]:
        now_m = time.monotonic()
        now_s = time.time()
        async with self._lock:
            keys: set[KlineSubKey] = set()
            keys.update(self._subscribers.keys())
            keys.update(self._candles.keys())
            keys.update(self._tasks.keys())

            items: list[dict[str, Any]] = []
            total_subs = 0
            for k in sorted(
                keys,
                key=lambda x: (x.account_type.value, x.symbol, x.interval),
            ):
                subs = self._subscribers.get(k, set())
                total_subs += len(subs)
                candles = self._candles.get(k) or []
                ts = self._candles_ts.get(k)
                cache_age_s = (
                    float(max(0.0, now_m - ts))
                    if ts is not None
                    else None
                )
                last_bar = self._last_bar.get(k)
                last_bar_time = (
                    int(last_bar.get("time"))
                    if isinstance(last_bar, dict)
                    and last_bar.get("time") is not None
                    else None
                )
                task = self._tasks.get(k)
                task_alive = bool(task and not task.done())
                items.append(
                    {
                        "account_type": k.account_type.value,
                        "symbol": k.symbol,
                        "interval": k.interval,
                        "subscribers": int(len(subs)),
                        "cache_len": int(len(candles)),
                        "cache_age_s": cache_age_s,
                        "last_bar_time": last_bar_time,
                        "task_alive": task_alive,
                    }
                )

            provider_status: dict[str, Any] = {}
            try:
                provider_status = self._provider.status()
            except Exception:
                provider_status = {}

            return {
                "ts": now_s,
                "provider": provider_status,
                "poll_interval_s": float(self._poll_interval_s),
                "snapshot_ttl_s": float(self._snapshot_ttl_s),
                "max_cache_size": int(self._max_cache_size),
                "keys": items,
                "active_keys": int(len(items)),
                "active_tasks": int(len(self._tasks)),
                "total_subscribers": int(total_subs),
                "cache_keys": int(len(self._candles)),
                "get_total": int(self._get_total),
                "get_cache_hit": int(self._get_cache_hit),
                "get_provider_fetch": int(self._get_provider_fetch),
                "get_err": int(self._get_err),
                "last_error": self._last_error,
                "last_error_ts": self._last_error_ts,
            }

    # 【REST API 请求带缓存机制】
    # 提供给 /api/v1/klines 的非 WebSocket 接口调用。
    # 为了防止前端刷新页面瞬间发来大量相同的请求，这里做了一个短时间的缓存保护 (snapshot_ttl_s)，
    # 如果缓存没过期，直接从内存列表切片返回，不走网络。
    async def get_klines(
        self,
        *,
        account_type: AccountType,
        symbol: str,
        interval: str,
        limit: int,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), self._max_cache_size))
        key = KlineSubKey(
            symbol=symbol,
            interval=interval,
            account_type=account_type,
        )

        self._get_total += 1

        now = time.monotonic()
        async with self._lock:
            candles = self._candles.get(key)
            ts = self._candles_ts.get(key, 0.0)
            if (
                candles
                and len(candles) >= limit
                and (now - ts) <= self._snapshot_ttl_s
            ):
                self._get_cache_hit += 1
                return list(candles[-limit:])

        self._get_provider_fetch += 1
        try:
            # 去真正的底层数据源 (CCXT 或者 Binance 原生 WS) 拿数据
            data = await self._provider.fetch_ohlcv(
                account_type=account_type,
                symbol=symbol,
                timeframe=interval,
                limit=limit,
            )
        except Exception as e:
            self._get_err += 1
            self._last_error = str(e)
            self._last_error_ts = time.time()
            raise

        async with self._lock:
            # 拿到新数据后更新本地缓存
            trimmed = list(data[-self._max_cache_size:])
            self._candles[key] = trimmed
            self._candles_ts[key] = time.monotonic()
            if trimmed:
                self._last_bar[key] = dict(trimmed[-1])

        return data

    # 【后台轮询任务的核心架构】
    # 这是一个死循环协程：只要还有人订阅，它就会每隔 poll_interval_s 去抓取一次最新的一根K线。
    async def _run_subscription(self, key: KlineSubKey) -> None:
        backoff_s = self._poll_interval_s
        max_backoff_s = max(5.0, self._poll_interval_s * 30)

        try:
            while True:
                # 1. 检查订阅者是否都跑光了？
                async with self._lock:
                    subs = self._subscribers.get(key)
                    if not subs:
                        # 没人看了，自己从 tasks 列表里注销并干净利落地退出循环
                        self._tasks.pop(key, None)
                        return

                try:
                    # 2. 从交易所拉取近期最新的 2 根 K 线
                    bars = await self._provider.fetch_ohlcv(
                        account_type=key.account_type,
                        symbol=key.symbol,
                        timeframe=key.interval,
                        limit=2,
                    )
                    if not bars:
                        await asyncio.sleep(self._poll_interval_s)
                        continue

                    bar = dict(bars[-1])
                    is_update = False
                    
                    # 3. 数据对比与缓存更新
                    async with self._lock:
                        last = self._last_bar.get(key)
                        # 判断当前最新的 K 线跟我们缓存里的有没有变化（如收盘价跳动，或进入了新的一分钟）
                        if (
                            last is None
                            or last.get("time") != bar.get("time")
                            or last != bar
                        ):
                            is_update = True
                            self._last_bar[key] = dict(bar)

                            candles = self._candles.get(key)
                            if candles:
                                if candles[-1].get("time") == bar.get("time"):
                                    candles[-1] = dict(bar)
                                else:
                                    candles.append(dict(bar))
                                if len(candles) > self._max_cache_size:
                                    del candles[:-self._max_cache_size]
                            else:
                                self._candles[key] = [dict(bar)]
                            self._candles_ts[key] = time.monotonic()

                    # 4. 有新数据，发起"广播"
                    if is_update:
                        await self._broadcast(
                            key,
                            {
                                "type": "update",
                                "symbol": key.symbol,
                                "interval": key.interval,
                                "account_type": key.account_type.value,
                                "bar": bar,
                            },
                        )

                    # 重置退避时长并休眠一下再抓下一波
                    backoff_s = self._poll_interval_s
                    await asyncio.sleep(self._poll_interval_s)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    # 抓取出错（比如网络请求超时、交易所限流），向客户端群发 error 消息，并指数退避
                    await self._broadcast(
                        key,
                        {
                            "type": "error",
                            "symbol": key.symbol,
                            "interval": key.interval,
                            "account_type": key.account_type.value,
                            "detail": str(e),
                        },
                    )
                    await asyncio.sleep(backoff_s)
                    backoff_s = min(backoff_s * 2.0, max_backoff_s)
        except asyncio.CancelledError:
            # 响应上一层发来的 task.cancel()
            raise
        finally:
            # 无论是因为没订阅者了自行退出，还是被强制关停，都必须确保清理干净自己
            async with self._lock:
                self._tasks.pop(key, None)

    # 【向所有订阅者广播】
    async def _broadcast(
        self,
        key: KlineSubKey,
        payload: dict[str, Any],
    ) -> None:
        async with self._lock:
            subs = list(self._subscribers.get(key, set()))

        stale: list[WebSocket] = []
        # 遍历所有客户端 websocket 进行群发
        for ws in subs:
            try:
                await ws.send_json(payload)
            except (WebSocketDisconnect, RuntimeError):
                # 记录发送失败的死连接
                stale.append(ws)
            except Exception:
                stale.append(ws)

        # 集中清理死连接
        # 这里之所以要再加一次锁，是因为我们要修改 self._subscribers 这个全局共享状态。
        if stale:
            async with self._lock:
                current = self._subscribers.get(key)
                if current:
                    for ws in stale:
                        current.discard(ws)
                    # 如果踢出死连接后集合空了，删掉 Key。后台的 run_subscription 会在下一轮感知到并退出。
                    if not current:
                        self._subscribers.pop(key, None)
