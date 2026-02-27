from __future__ import annotations

import asyncio
import time
from typing import Any, Protocol

try:
    import ccxt.async_support as ccxt  # type: ignore
except ModuleNotFoundError:  # pragma: no cover
    ccxt = None  # type: ignore

from app.core.config import AppConfig
from app.domain.enums import AccountType
from app.services.ccxt_factory import create_ccxt_exchange


def _resolve_aiohttp_proxy(config: AppConfig) -> str | None:
    p = config.exchange.proxies
    return p.https or p.http


def _client_order_id_key(config: AppConfig) -> str:
    name = str(config.exchange.name or "binance").strip().lower()
    if name == "binance":
        return "newClientOrderId"
    if name == "bybit":
        return "orderLinkId"
    if name == "bitget":
        return "clientOid"
    return "clientOrderId"


class Broker(Protocol):
    async def create_order(
        self,
        *,
        symbol: str,
        side: str,
        order_type: str,
        qty: float,
        price: float | None,
        client_order_id: str,
        time_in_force: str | None = None,
        reduce_only: bool = False,
        position_side: str | None = None,
        margin_mode: str | None = None,
        leverage: int | None = None,
    ) -> dict[str, Any]: ...

    async def cancel_order(
        self,
        *,
        symbol: str,
        exchange_order_id: str,
    ) -> dict[str, Any]: ...

    async def fetch_order(
        self,
        *,
        symbol: str,
        exchange_order_id: str,
    ) -> dict[str, Any]: ...

    async def fetch_balance(self) -> dict[str, Any]: ...

    async def fetch_my_trades(
        self,
        *,
        symbol: str,
        since_ms: int | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]: ...

    async def fetch_positions(self) -> list[dict[str, Any]]: ...

    def status(self) -> dict[str, Any]: ...

    async def shutdown(self) -> None: ...


class CcxtBinanceSpotBroker:
    def __init__(
        self,
        *,
        config: AppConfig,
    ) -> None:
        self._config = config
        self._exchange_lock = asyncio.Lock()
        self._exchange: Any | None = None

        self._req_total = 0
        self._req_ok = 0
        self._req_err = 0
        self._last_error: str | None = None
        self._last_error_ts: float | None = None

    def status(self) -> dict[str, Any]:
        return {
            "type": "ccxt_binance_spot",
            "use_testnet": bool(self._config.exchange.use_testnet),
            "dry_run": bool(self._config.dry_run),
            "requests_total": int(self._req_total),
            "requests_ok": int(self._req_ok),
            "requests_err": int(self._req_err),
            "last_error": self._last_error,
            "last_error_ts": self._last_error_ts,
            "exchange_ready": bool(self._exchange is not None),
        }

    async def shutdown(self) -> None:
        async with self._exchange_lock:
            ex = self._exchange
            self._exchange = None

        if ex is not None:
            await ex.close()

    async def _get_exchange(self):
        if ccxt is None:
            raise ModuleNotFoundError(
                "ccxt is required for CcxtBinanceSpotBroker; "
                "install it (see backend/requirements.txt)"
            )

        async with self._exchange_lock:
            if self._exchange is not None:
                return self._exchange

            key = self._config.exchange.key.get_secret_value()
            secret = self._config.exchange.secret.get_secret_value()
            ex = create_ccxt_exchange(
                config=self._config,
                account_type=AccountType.SPOT,
                api_key=key or None,
                api_secret=secret or None,
            )

            self._exchange = ex
            return ex

    async def _wrap_call(self, coro):
        self._req_total += 1
        try:
            out = await coro
            self._req_ok += 1
            return out
        except Exception as e:
            self._req_err += 1
            self._last_error = str(e)
            self._last_error_ts = time.time()
            raise

    async def create_order(
        self,
        *,
        symbol: str,
        side: str,
        order_type: str,
        qty: float,
        price: float | None,
        client_order_id: str,
        time_in_force: str | None = None,
        reduce_only: bool = False,
        position_side: str | None = None,
        margin_mode: str | None = None,
        leverage: int | None = None,
    ) -> dict[str, Any]:
        _ = reduce_only
        _ = position_side
        _ = margin_mode
        _ = leverage
        if self._config.dry_run:
            return {
                "id": "dry_run",
                "clientOrderId": client_order_id,
                "symbol": symbol,
                "side": side,
                "type": order_type,
                "amount": float(qty),
                "price": float(price) if price is not None else None,
                "status": "open",
            }

        ex = await self._get_exchange()
        params: dict[str, Any] = {
            _client_order_id_key(self._config): client_order_id,
        }
        if time_in_force:
            params["timeInForce"] = time_in_force

        return await self._wrap_call(
            ex.create_order(
                symbol,
                type=order_type,
                side=side,
                amount=float(qty),
                price=float(price) if price is not None else None,
                params=params,
            )
        )

    async def cancel_order(
        self,
        *,
        symbol: str,
        exchange_order_id: str,
    ) -> dict[str, Any]:
        if self._config.dry_run:
            return {
                "id": exchange_order_id,
                "symbol": symbol,
                "status": "canceled",
            }

        ex = await self._get_exchange()
        return await self._wrap_call(
            ex.cancel_order(exchange_order_id, symbol)
        )

    async def fetch_order(
        self,
        *,
        symbol: str,
        exchange_order_id: str,
    ) -> dict[str, Any]:
        if self._config.dry_run:
            return {
                "id": exchange_order_id,
                "symbol": symbol,
                "status": "open",
            }

        ex = await self._get_exchange()
        return await self._wrap_call(
            ex.fetch_order(exchange_order_id, symbol)
        )

    async def fetch_balance(self) -> dict[str, Any]:
        if self._config.dry_run:
            return {
                "info": {"dry_run": True},
                "free": {"USDT": 10000.0, "BTC": 0.25},
                "used": {"USDT": 0.0, "BTC": 0.0},
                "total": {"USDT": 10000.0, "BTC": 0.25},
            }

        ex = await self._get_exchange()
        return await self._wrap_call(ex.fetch_balance())

    async def fetch_my_trades(
        self,
        *,
        symbol: str,
        since_ms: int | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        if self._config.dry_run:
            return []

        ex = await self._get_exchange()
        return await self._wrap_call(
            ex.fetch_my_trades(
                symbol,
                since=int(since_ms) if since_ms is not None else None,
                limit=limit,
            )
        )

    async def fetch_positions(self) -> list[dict[str, Any]]:
        return []


class CcxtBinanceUmFuturesBroker:
    def __init__(
        self,
        *,
        config: AppConfig,
    ) -> None:
        self._config = config
        self._exchange_lock = asyncio.Lock()
        self._exchange: Any | None = None

        self._req_total = 0
        self._req_ok = 0
        self._req_err = 0
        self._last_error: str | None = None
        self._last_error_ts: float | None = None

    def status(self) -> dict[str, Any]:
        return {
            "type": "ccxt_binance_um_futures",
            "use_testnet": bool(self._config.exchange.use_testnet),
            "dry_run": bool(self._config.dry_run),
            "requests_total": int(self._req_total),
            "requests_ok": int(self._req_ok),
            "requests_err": int(self._req_err),
            "last_error": self._last_error,
            "last_error_ts": self._last_error_ts,
            "exchange_ready": bool(self._exchange is not None),
        }

    async def shutdown(self) -> None:
        async with self._exchange_lock:
            ex = self._exchange
            self._exchange = None

        if ex is not None:
            await ex.close()

    async def _get_exchange(self):
        if ccxt is None:
            raise ModuleNotFoundError(
                "ccxt is required for CcxtBinanceUmFuturesBroker; "
                "install it (see backend/requirements.txt)"
            )

        async with self._exchange_lock:
            if self._exchange is not None:
                return self._exchange
            key = (
                self._config.exchange.um_key.get_secret_value()
                or self._config.exchange.key.get_secret_value()
            )
            secret = (
                self._config.exchange.um_secret.get_secret_value()
                or self._config.exchange.secret.get_secret_value()
            )
            ex = create_ccxt_exchange(
                config=self._config,
                account_type=AccountType.UM_FUTURES,
                api_key=key or None,
                api_secret=secret or None,
            )

            self._exchange = ex
            return ex

    async def _wrap_call(self, coro):
        self._req_total += 1
        try:
            out = await coro
            self._req_ok += 1
            return out
        except Exception as e:
            self._req_err += 1
            self._last_error = str(e)
            self._last_error_ts = time.time()
            raise

    async def create_order(
        self,
        *,
        symbol: str,
        side: str,
        order_type: str,
        qty: float,
        price: float | None,
        client_order_id: str,
        time_in_force: str | None = None,
        reduce_only: bool = False,
        position_side: str | None = None,
        margin_mode: str | None = None,
        leverage: int | None = None,
    ) -> dict[str, Any]:
        if self._config.dry_run:
            return {
                "id": "dry_run",
                "clientOrderId": client_order_id,
                "symbol": symbol,
                "side": side,
                "type": order_type,
                "amount": float(qty),
                "price": float(price) if price is not None else None,
                "status": "open",
                "info": {
                    "reduceOnly": bool(reduce_only),
                    "positionSide": position_side,
                    "marginMode": margin_mode,
                    "leverage": leverage,
                },
            }

        ex = await self._get_exchange()

        params: dict[str, Any] = {
            _client_order_id_key(self._config): client_order_id,
        }
        if time_in_force:
            params["timeInForce"] = time_in_force
        if reduce_only:
            params["reduceOnly"] = True
        if position_side:
            params["positionSide"] = position_side

        if margin_mode:
            try:
                await self._wrap_call(
                    ex.set_margin_mode(margin_mode, symbol)
                )
            except Exception:
                pass

        if leverage is not None:
            try:
                await self._wrap_call(ex.set_leverage(int(leverage), symbol))
            except Exception:
                pass

        return await self._wrap_call(
            ex.create_order(
                symbol,
                type=order_type,
                side=side,
                amount=float(qty),
                price=float(price) if price is not None else None,
                params=params,
            )
        )

    async def cancel_order(
        self,
        *,
        symbol: str,
        exchange_order_id: str,
    ) -> dict[str, Any]:
        if self._config.dry_run:
            return {
                "id": exchange_order_id,
                "symbol": symbol,
                "status": "canceled",
            }

        ex = await self._get_exchange()
        return await self._wrap_call(
            ex.cancel_order(exchange_order_id, symbol)
        )

    async def fetch_order(
        self,
        *,
        symbol: str,
        exchange_order_id: str,
    ) -> dict[str, Any]:
        if self._config.dry_run:
            return {
                "id": exchange_order_id,
                "symbol": symbol,
                "status": "open",
            }

        ex = await self._get_exchange()
        return await self._wrap_call(
            ex.fetch_order(exchange_order_id, symbol)
        )

    async def fetch_balance(self) -> dict[str, Any]:
        if self._config.dry_run:
            return {
                "info": {"dry_run": True},
                "free": {"USDT": 5000.0},
                "used": {"USDT": 250.0},
                "total": {"USDT": 5250.0},
            }

        ex = await self._get_exchange()
        return await self._wrap_call(ex.fetch_balance())

    async def fetch_my_trades(
        self,
        *,
        symbol: str,
        since_ms: int | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        if self._config.dry_run:
            return []

        ex = await self._get_exchange()
        return await self._wrap_call(
            ex.fetch_my_trades(
                symbol,
                since=int(since_ms) if since_ms is not None else None,
                limit=limit,
            )
        )

    async def fetch_positions(self) -> list[dict[str, Any]]:
        if self._config.dry_run:
            return [
                {
                    "symbol": "BTC/USDT",
                    "contracts": 0.01,
                    "entryPrice": 40000.0,
                    "markPrice": 40100.0,
                    "unrealizedPnl": 1.0,
                    "leverage": 2,
                    "marginMode": "isolated",
                    "positionSide": "NET",
                }
            ]

        ex = await self._get_exchange()
        if not hasattr(ex, "fetch_positions"):
            return []

        return await self._wrap_call(ex.fetch_positions())


def create_spot_broker(*, config: AppConfig) -> Broker:
    if ccxt is None and not config.dry_run:
        raise ModuleNotFoundError(
            "ccxt is required for spot broker; "
            "install it (see backend/requirements.txt)"
        )
    return CcxtBinanceSpotBroker(config=config)


def create_um_futures_broker(*, config: AppConfig) -> Broker:
    if ccxt is None and not config.dry_run:
        raise ModuleNotFoundError(
            "ccxt is required for um futures broker; "
            "install it (see backend/requirements.txt)"
        )
    return CcxtBinanceUmFuturesBroker(config=config)
