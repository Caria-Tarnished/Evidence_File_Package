from __future__ import annotations

import json
import time
import uuid
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from app.core.config import AppConfig
from app.domain.enums import AccountType
from app.services.broker import Broker
from app.services.risk_manager import RiskRejected, assert_order_risk_allowed
from app.services.trading_reconcile import reconcile_once
from app.services.trading_store import (
    count_trading_orders,
    count_trading_orders_for_reconcile,
    get_trading_order_by_client_order_id,
    insert_trading_event,
    insert_trading_order,
    count_trading_events_by_run_id,
    list_trading_balances,
    list_trading_events,
    list_trading_events_latest,
    list_trading_events_by_run_id,
    list_trading_orders,
    list_trading_fills_by_order_id,
    list_trading_positions,
    upsert_trading_balances,
    upsert_trading_positions,
    update_trading_order_by_client_order_id,
)

router = APIRouter()


def get_config(request: Request) -> AppConfig:
    return request.app.state.config


def get_db_path(request: Request) -> str:
    return str(request.app.state.db_path)


def get_spot_broker(request: Request) -> Broker:
    return request.app.state.spot_broker


def get_um_broker_optional(request: Request) -> Broker | None:
    return getattr(request.app.state, "um_broker", None)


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
        raise HTTPException(
            status_code=403,
            detail=(
                "live trading disabled; "
                "set allow_live_trading=true in config.local.json"
            ),
        )


def _binance_requires_numeric_order_id(config: AppConfig) -> bool:
    name = str(config.exchange.name or "").strip().lower()
    return name == "binance"


def _is_valid_binance_order_id(order_id: str) -> bool:
    s = str(order_id or "").strip()
    return bool(s) and s.isdigit() and 1 <= len(s) <= 20


def _reconcile_entity_id(account_type: AccountType) -> str:
    if account_type == AccountType.SPOT:
        return "spot"
    if account_type == AccountType.UM_FUTURES:
        return "um"
    return "unknown"


def _portfolio_entity_id(account_type: AccountType) -> str:
    return _reconcile_entity_id(account_type)


def _select_broker(
    *,
    account_type: AccountType,
    spot_broker: Broker,
    um_broker: Broker | None,
) -> Broker:
    if account_type == AccountType.SPOT:
        return spot_broker
    if account_type == AccountType.UM_FUTURES:
        if um_broker is None:
            raise HTTPException(
                status_code=503, detail="UM broker not initialized"
            )
        return um_broker
    raise HTTPException(
        status_code=400,
        detail="only SPOT/UM_FUTURES are supported for now",
    )


def _normalize_ccxt_balance(
    raw: dict[str, Any],
) -> list[dict[str, Any]]:
    free = raw.get("free") or {}
    used = raw.get("used") or {}
    total = raw.get("total") or {}

    assets: set[str] = set()
    if isinstance(free, dict):
        assets.update(str(k) for k in free.keys())
    if isinstance(used, dict):
        assets.update(str(k) for k in used.keys())
    if isinstance(total, dict):
        assets.update(str(k) for k in total.keys())

    out: list[dict[str, Any]] = []
    for a in sorted(assets):
        t = total.get(a) if isinstance(total, dict) else None
        f = free.get(a) if isinstance(free, dict) else None
        u = used.get(a) if isinstance(used, dict) else None

        if t in (None, 0, 0.0) and f in (None, 0, 0.0) and u in (None, 0, 0.0):
            continue

        out.append(
            {
                "asset": a,
                "total": t,
                "free": f,
                "used": u,
                "raw": {"asset": a, "info": raw.get("info")},
            }
        )
    return out


def _normalize_ccxt_positions(
    raw_positions: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for p in raw_positions:
        if not isinstance(p, dict):
            continue

        symbol = str(p.get("symbol") or "").strip()
        if not symbol:
            continue

        position_side = (
            p.get("positionSide")
            or p.get("position_side")
            or p.get("side")
            or "NET"
        )

        qty = (
            p.get("contracts")
            if p.get("contracts") is not None
            else p.get("amount")
        )

        entry_price = p.get("entryPrice")
        if entry_price is None:
            entry_price = p.get("entry_price")
        mark_price = p.get("markPrice")
        if mark_price is None:
            mark_price = p.get("mark_price")

        unrealized_pnl = p.get("unrealizedPnl")
        if unrealized_pnl is None:
            unrealized_pnl = p.get("unrealized_pnl")

        out.append(
            {
                "symbol": symbol,
                "position_side": str(position_side),
                "qty": qty,
                "entry_price": entry_price,
                "mark_price": mark_price,
                "unrealized_pnl": unrealized_pnl,
                "leverage": p.get("leverage"),
                "margin_mode": p.get("marginMode") or p.get("margin_mode"),
                "raw": p,
            }
        )

    return out


class PlaceOrderRequest(BaseModel):
    account_type: AccountType = Field(default=AccountType.SPOT)
    symbol: str = Field(..., min_length=1)
    side: str = Field(..., min_length=1)
    order_type: str = Field(default="market", min_length=1)
    qty: float = Field(..., gt=0)
    price: float | None = Field(default=None, gt=0)
    time_in_force: str | None = Field(default=None, min_length=1)
    client_order_id: str | None = Field(default=None, min_length=1)

    reduce_only: bool = Field(default=False)
    position_side: str | None = Field(default=None, min_length=1)
    margin_mode: str | None = Field(default=None, min_length=1)
    leverage: int | None = Field(default=None, ge=1, le=125)


class CancelOrderRequest(BaseModel):
    account_type: AccountType = Field(default=AccountType.SPOT)
    symbol: str = Field(..., min_length=1)
    client_order_id: str | None = Field(default=None, min_length=1)
    exchange_order_id: str | None = Field(default=None, min_length=1)


class RefreshOrderRequest(BaseModel):
    account_type: AccountType = Field(default=AccountType.SPOT)
    client_order_id: str = Field(..., min_length=1)


class ReconcileRequest(BaseModel):
    account_type: AccountType = Field(default=AccountType.SPOT)
    client_order_id: str | None = Field(default=None, min_length=1)
    max_orders: int | None = Field(default=None, ge=1, le=500)
    lookback_seconds: int | None = Field(default=None, ge=60, le=86400 * 30)
    min_refresh_age_seconds: int | None = Field(default=None, ge=0, le=3600)


class PortfolioSnapshotRequest(BaseModel):
    account_type: AccountType = Field(default=AccountType.SPOT)


class TradingModeRequest(BaseModel):
    mode: str = Field(..., min_length=1)
    confirm_phrase: str | None = Field(default=None)


@router.get("/trading/status")
async def trading_status(
    config: AppConfig = Depends(get_config),
    spot_broker: Broker = Depends(get_spot_broker),
    um_broker: Broker | None = Depends(get_um_broker_optional),
) -> dict[str, Any]:
    return {
        "mode": _trading_mode(config),
        "dry_run": bool(config.dry_run),
        "use_testnet": bool(config.exchange.use_testnet),
        "allow_live_trading": bool(config.allow_live_trading),
        "broker": spot_broker.status(),
        "brokers": {
            "spot": spot_broker.status(),
            "um": um_broker.status() if um_broker is not None else None,
        },
    }


@router.get("/trading/risk/status")
async def trading_risk_status(
    account_type: AccountType = Query(AccountType.SPOT),
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
) -> dict[str, Any]:
    if not config.is_account_type_enabled(account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    now = int(time.time())
    window_from = max(0, now - 60)

    open_cnt = await count_trading_orders(
        db_path=db_path,
        account_type=account_type.value,
        status="open",
    )
    new_cnt = await count_trading_orders(
        db_path=db_path,
        account_type=account_type.value,
        status="new",
    )
    orders_last_min = await count_trading_orders(
        db_path=db_path,
        account_type=account_type.value,
        created_at_from=window_from,
    )
    errors_last_min = await count_trading_orders(
        db_path=db_path,
        account_type=account_type.value,
        status="error",
        updated_at_from=window_from,
    )

    return {
        "now": now,
        "account_type": account_type.value,
        "risk": config.trading_risk.model_dump(mode="json"),
        "metrics": {
            "open_orders": int(open_cnt) + int(new_cnt),
            "orders_last_minute": int(orders_last_min),
            "errors_last_minute": int(errors_last_min),
        },
    }


@router.post("/trading/mode")
async def set_trading_mode(
    body: TradingModeRequest,
    config: AppConfig = Depends(get_config),
    spot_broker: Broker = Depends(get_spot_broker),
    um_broker: Broker | None = Depends(get_um_broker_optional),
) -> dict[str, Any]:
    mode = str(body.mode or "").strip().lower()
    if mode not in {"dry_run", "testnet", "live"}:
        raise HTTPException(status_code=400, detail="invalid trading mode")

    if mode == "dry_run":
        config.dry_run = True
        config.exchange.use_testnet = False
    elif mode == "testnet":
        config.dry_run = False
        config.exchange.use_testnet = True
    else:
        if not bool(config.allow_live_trading):
            raise HTTPException(
                status_code=403,
                detail=(
                    "live trading disabled; "
                    "set allow_live_trading=true in config.local.json"
                ),
            )

        confirm = str(body.confirm_phrase or "").strip()
        if confirm != "ENABLE_LIVE":
            raise HTTPException(
                status_code=400,
                detail=(
                    "confirm_phrase mismatch; "
                    'type "ENABLE_LIVE" to proceed'
                ),
            )

        key = config.exchange.key.get_secret_value()
        secret = config.exchange.secret.get_secret_value()
        um_key = config.exchange.um_key.get_secret_value()
        um_secret = config.exchange.um_secret.get_secret_value()
        if not ((key and secret) or (um_key and um_secret)):
            raise HTTPException(
                status_code=400,
                detail=(
                    "exchange api key/secret missing "
                    "(set in config.local.json)"
                ),
            )

        config.dry_run = False
        config.exchange.use_testnet = False

    try:
        await spot_broker.shutdown()
    except Exception:
        pass

    if um_broker is not None:
        try:
            await um_broker.shutdown()
        except Exception:
            pass

    return {
        "mode": _trading_mode(config),
        "dry_run": bool(config.dry_run),
        "use_testnet": bool(config.exchange.use_testnet),
        "allow_live_trading": bool(config.allow_live_trading),
        "broker": spot_broker.status(),
        "brokers": {
            "spot": spot_broker.status(),
            "um": um_broker.status() if um_broker is not None else None,
        },
    }


@router.get("/trading/reconcile/status")
async def reconcile_status(
    account_type: AccountType = Query(AccountType.SPOT),
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
    spot_broker: Broker = Depends(get_spot_broker),
    um_broker: Broker | None = Depends(get_um_broker_optional),
) -> dict[str, Any]:
    _ = spot_broker
    _ = um_broker

    if not config.is_account_type_enabled(account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    now = int(time.time())
    pending_count = await count_trading_orders_for_reconcile(
        db_path=db_path,
        account_type=account_type.value,
        now=now,
        min_refresh_age_seconds=(
            config.trading_reconcile.min_refresh_age_seconds
        ),
    )

    latest = await list_trading_events_latest(
        db_path=db_path,
        entity_type="reconcile",
        entity_id=_reconcile_entity_id(account_type),
        limit=50,
    )

    return {
        "now": now,
        "pending_count": int(pending_count),
        "account_type": account_type.value,
        "trading_reconcile": config.trading_reconcile.model_dump(mode="json"),
        "latest_events": latest,
        "broker": {
            "spot": spot_broker.status(),
            "um": um_broker.status() if um_broker is not None else None,
        },
    }


@router.post("/trading/reconcile")
async def reconcile(
    body: ReconcileRequest,
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
    spot_broker: Broker = Depends(get_spot_broker),
    um_broker: Broker | None = Depends(get_um_broker_optional),
) -> dict[str, Any]:
    if not config.is_account_type_enabled(body.account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    _assert_live_trading_allowed(config)

    if body.account_type == AccountType.SPOT:
        broker = spot_broker
    elif body.account_type == AccountType.UM_FUTURES:
        if um_broker is None:
            raise HTTPException(
                status_code=503, detail="UM broker not initialized"
            )
        broker = um_broker
    else:
        raise HTTPException(
            status_code=400,
            detail="only SPOT/UM_FUTURES are supported for now",
        )

    return await reconcile_once(
        db_path=db_path,
        config=config,
        broker=broker,
        account_type=body.account_type.value,
        reconcile_entity_id=_reconcile_entity_id(body.account_type),
        client_order_id=body.client_order_id,
        max_orders=body.max_orders,
        lookback_seconds=body.lookback_seconds,
        min_refresh_age_seconds=body.min_refresh_age_seconds,
    )


@router.get("/trading/orders/by-client-id")
async def get_order_by_client_id(
    client_order_id: str = Query(..., min_length=1),
    db_path: str = Depends(get_db_path),
) -> dict[str, Any]:
    row = await get_trading_order_by_client_order_id(
        db_path=db_path,
        client_order_id=client_order_id,
    )
    if row is None:
        raise HTTPException(status_code=404, detail="order not found")
    return row


@router.get("/trading/orders")
async def list_orders(
    account_type: AccountType = Query(AccountType.SPOT),
    limit: int = Query(200, ge=1, le=500),
    offset: int = Query(0, ge=0),
    symbol: str | None = Query(default=None, min_length=1),
    status: str | None = Query(default=None, min_length=1),
    run_id: str | None = Query(default=None, min_length=1),
    venue: str | None = Query(default=None, min_length=1),
    side: str | None = Query(default=None, min_length=1),
    order_type: str | None = Query(default=None, min_length=1),
    client_order_id_prefix: str | None = Query(default=None, min_length=1),
    created_at_from: int | None = Query(default=None, ge=0),
    created_at_to: int | None = Query(default=None, ge=0),
    updated_at_from: int | None = Query(default=None, ge=0),
    updated_at_to: int | None = Query(default=None, ge=0),
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
) -> dict[str, Any]:
    if not config.is_account_type_enabled(account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    items = await list_trading_orders(
        db_path=db_path,
        account_type=account_type.value,
        limit=limit,
        offset=offset,
        symbol=symbol,
        status=status,
        run_id=run_id,
        venue=venue,
        side=side,
        order_type=order_type,
        client_order_id_prefix=client_order_id_prefix,
        created_at_from=created_at_from,
        created_at_to=created_at_to,
        updated_at_from=updated_at_from,
        updated_at_to=updated_at_to,
    )

    total = await count_trading_orders(
        db_path=db_path,
        account_type=account_type.value,
        symbol=symbol,
        status=status,
        run_id=run_id,
        venue=venue,
        side=side,
        order_type=order_type,
        client_order_id_prefix=client_order_id_prefix,
        created_at_from=created_at_from,
        created_at_to=created_at_to,
        updated_at_from=updated_at_from,
        updated_at_to=updated_at_to,
    )

    has_more = int(offset) + len(items) < int(total)
    return {
        "account_type": account_type.value,
        "items": items,
        "limit": int(limit),
        "offset": int(offset),
        "total": int(total),
        "has_more": bool(has_more),
    }


@router.get("/trading/events")
async def list_events(
    run_id: str = Query(..., min_length=1),
    limit: int = Query(200, ge=1, le=500),
    offset: int = Query(0, ge=0),
    db_path: str = Depends(get_db_path),
) -> dict[str, Any]:
    items = await list_trading_events_by_run_id(
        db_path=db_path,
        run_id=run_id,
        limit=limit,
        offset=offset,
    )
    total = await count_trading_events_by_run_id(
        db_path=db_path,
        run_id=run_id,
    )
    has_more = int(offset) + len(items) < int(total)
    return {
        "run_id": str(run_id),
        "items": items,
        "limit": int(limit),
        "offset": int(offset),
        "total": int(total),
        "has_more": bool(has_more),
    }


@router.get("/trading/orders/events")
async def get_order_events(
    client_order_id: str = Query(..., min_length=1),
    limit: int = Query(200, ge=1, le=500),
    offset: int = Query(0, ge=0),
    db_path: str = Depends(get_db_path),
) -> dict[str, Any]:
    row = await get_trading_order_by_client_order_id(
        db_path=db_path,
        client_order_id=client_order_id,
    )
    if row is None:
        raise HTTPException(status_code=404, detail="order not found")

    order_id = str(row.get("order_id") or "")
    events = await list_trading_events(
        db_path=db_path,
        entity_type="order",
        entity_id=order_id,
        limit=limit,
        offset=offset,
    )
    return {
        "order_id": order_id,
        "client_order_id": client_order_id,
        "events": events,
    }


@router.get("/trading/orders/fills")
async def get_order_fills(
    client_order_id: str = Query(..., min_length=1),
    limit: int = Query(200, ge=1, le=500),
    offset: int = Query(0, ge=0),
    db_path: str = Depends(get_db_path),
) -> dict[str, Any]:
    row = await get_trading_order_by_client_order_id(
        db_path=db_path,
        client_order_id=client_order_id,
    )
    if row is None:
        raise HTTPException(status_code=404, detail="order not found")

    order_id = str(row.get("order_id") or "")
    fills = await list_trading_fills_by_order_id(
        db_path=db_path,
        order_id=order_id,
        limit=limit,
        offset=offset,
    )
    return {
        "order_id": order_id,
        "client_order_id": client_order_id,
        "fills": fills,
    }


@router.post("/trading/orders")
async def place_order(
    body: PlaceOrderRequest,
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
    spot_broker: Broker = Depends(get_spot_broker),
    um_broker: Broker | None = Depends(get_um_broker_optional),
) -> dict[str, Any]:
    order_type = str(body.order_type or "").strip().lower()
    if order_type not in {"market", "limit"}:
        raise HTTPException(status_code=400, detail="invalid order_type")
    body.order_type = order_type

    if order_type == "limit":
        if body.price is None:
            raise HTTPException(
                status_code=400,
                detail="price is required for limit order",
            )
    else:
        # Market orders should not provide price;
        # avoid exchange/ccxt confusion.
        body.price = None

    if not config.is_account_type_enabled(body.account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    _assert_live_trading_allowed(config)

    if body.account_type == AccountType.SPOT:
        broker = spot_broker
    elif body.account_type == AccountType.UM_FUTURES:
        if um_broker is None:
            raise HTTPException(
                status_code=503, detail="UM broker not initialized"
            )
        broker = um_broker
    else:
        raise HTTPException(
            status_code=400,
            detail="only SPOT/UM_FUTURES are supported for now",
        )

    client_order_id = (body.client_order_id or str(uuid.uuid4())).strip()
    existing = await get_trading_order_by_client_order_id(
        db_path=db_path,
        client_order_id=client_order_id,
    )

    if existing is not None and (
        existing.get("account_type") != body.account_type.value
    ):
        raise HTTPException(
            status_code=409,
            detail="client_order_id already exists for different account_type",
        )
    if existing is not None and existing.get("exchange_order_id"):
        return {
            "idempotent": True,
            "client_order_id": client_order_id,
            "order": existing,
        }

    if (
        existing is not None
        and not existing.get("exchange_order_id")
        and str(existing.get("status") or "").lower()
        not in {"new", "error"}
    ):
        return {
            "idempotent": True,
            "client_order_id": client_order_id,
            "order": existing,
        }

    try:
        await assert_order_risk_allowed(
            config=config,
            db_path=db_path,
            account_type=body.account_type.value,
            qty=float(body.qty),
            price=float(body.price) if body.price is not None else None,
        )
    except RiskRejected as e:
        raise HTTPException(status_code=e.status_code, detail=e.detail) from e

    now = int(time.time())
    order_id = (
        str(existing.get("order_id"))
        if existing is not None
        else str(uuid.uuid4())
    )
    venue = (config.exchange.name or "binance").lower()

    if existing is None:
        await insert_trading_order(
            db_path=db_path,
            order_id=order_id,
            client_order_id=client_order_id,
            created_at=now,
            updated_at=now,
            run_id=None,
            venue=venue,
            account_type=body.account_type.value,
            symbol=body.symbol,
            side=body.side,
            order_type=body.order_type,
            time_in_force=body.time_in_force,
            price=body.price,
            qty=body.qty,
            status="new",
            exchange_order_id=None,
            reduce_only=1 if body.reduce_only else 0,
            position_side=body.position_side,
            margin_mode=body.margin_mode,
            leverage=body.leverage,
            error_text=None,
            raw={"request": body.model_dump(mode="json")},
        )

    await insert_trading_event(
        db_path=db_path,
        event_id=str(uuid.uuid4()),
        created_at=now,
        run_id=None,
        entity_type="order",
        entity_id=order_id,
        event_type="place_order.request",
        payload=json.dumps(
            body.model_dump(mode="json"),
            ensure_ascii=False,
            separators=(",", ":"),
        ),
    )

    try:
        raw_order = await broker.create_order(
            symbol=body.symbol,
            side=body.side,
            order_type=body.order_type,
            qty=body.qty,
            price=body.price,
            client_order_id=client_order_id,
            time_in_force=body.time_in_force,
            reduce_only=body.reduce_only,
            position_side=body.position_side,
            margin_mode=body.margin_mode,
            leverage=body.leverage,
        )
    except Exception as e:
        await update_trading_order_by_client_order_id(
            db_path=db_path,
            client_order_id=client_order_id,
            updated_at=int(time.time()),
            status="error",
            error_text=str(e),
            raw={"error": str(e)},
        )
        await insert_trading_event(
            db_path=db_path,
            event_id=str(uuid.uuid4()),
            created_at=int(time.time()),
            run_id=None,
            entity_type="order",
            entity_id=order_id,
            event_type="place_order.error",
            payload=json.dumps(
                {"error": str(e)},
                ensure_ascii=False,
                separators=(",", ":"),
            ),
        )
        raise HTTPException(status_code=502, detail=str(e)) from e

    exchange_order_id = str(raw_order.get("id") or "") or None
    exchange_status = str(raw_order.get("status") or "") or None
    status = exchange_status or "open"
    filled_qty = raw_order.get("filled")
    avg_price = raw_order.get("average")
    if avg_price is None:
        avg_price = raw_order.get("avgPrice")

    await update_trading_order_by_client_order_id(
        db_path=db_path,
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
        db_path=db_path,
        event_id=str(uuid.uuid4()),
        created_at=int(time.time()),
        run_id=None,
        entity_type="order",
        entity_id=order_id,
        event_type="place_order.ok",
        payload=json.dumps(
            raw_order, ensure_ascii=False, separators=(",", ":")
        ),
    )

    return {
        "idempotent": False,
        "client_order_id": client_order_id,
        "order_id": order_id,
        "exchange_order_id": exchange_order_id,
        "status": status,
        "raw": raw_order,
    }


@router.post("/trading/orders/refresh")
async def refresh_order(
    body: RefreshOrderRequest,
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
    spot_broker: Broker = Depends(get_spot_broker),
    um_broker: Broker | None = Depends(get_um_broker_optional),
) -> dict[str, Any]:
    if not config.is_account_type_enabled(body.account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    _assert_live_trading_allowed(config)

    row = await get_trading_order_by_client_order_id(
        db_path=db_path,
        client_order_id=body.client_order_id,
    )
    if row is None:
        raise HTTPException(status_code=404, detail="order not found")

    if row.get("account_type") != body.account_type.value:
        raise HTTPException(status_code=400, detail="account_type mismatch")

    if body.account_type == AccountType.SPOT:
        broker = spot_broker
    elif body.account_type == AccountType.UM_FUTURES:
        if um_broker is None:
            raise HTTPException(
                status_code=503, detail="UM broker not initialized"
            )
        broker = um_broker
    else:
        raise HTTPException(
            status_code=400,
            detail="only SPOT/UM_FUTURES are supported for now",
        )

    exchange_order_id = row.get("exchange_order_id")
    if not exchange_order_id:
        raise HTTPException(
            status_code=400,
            detail="exchange_order_id missing; cannot refresh",
        )

    if (
        body.account_type == AccountType.SPOT
        and _binance_requires_numeric_order_id(config)
        and not _is_valid_binance_order_id(str(exchange_order_id))
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "invalid exchange_order_id for binance; "
                "expected digits (1-20)"
            ),
        )

    symbol = str(row.get("symbol") or "")
    raw = await broker.fetch_order(
        symbol=symbol,
        exchange_order_id=str(exchange_order_id),
    )

    now = int(time.time())
    exchange_status = str(raw.get("status") or "") or None
    status = exchange_status or str(row.get("status") or "open")
    filled_qty = raw.get("filled")
    avg_price = raw.get("average")
    if avg_price is None:
        avg_price = raw.get("avgPrice")

    await update_trading_order_by_client_order_id(
        db_path=db_path,
        client_order_id=body.client_order_id,
        updated_at=now,
        status=status,
        filled_qty=float(filled_qty) if filled_qty is not None else None,
        avg_price=float(avg_price) if avg_price is not None else None,
        exchange_status=exchange_status,
        last_refreshed_at=now,
        raw=raw,
    )

    await insert_trading_event(
        db_path=db_path,
        event_id=str(uuid.uuid4()),
        created_at=now,
        run_id=None,
        entity_type="order",
        entity_id=str(row.get("order_id") or ""),
        event_type="refresh.ok",
        payload=json.dumps(
            raw, ensure_ascii=False, separators=(",", ":")
        ),
    )

    updated = await get_trading_order_by_client_order_id(
        db_path=db_path,
        client_order_id=body.client_order_id,
    )
    return {
        "client_order_id": body.client_order_id,
        "order": updated,
        "raw": raw,
    }


@router.post("/trading/orders/cancel")
async def cancel_order(
    body: CancelOrderRequest,
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
    spot_broker: Broker = Depends(get_spot_broker),
    um_broker: Broker | None = Depends(get_um_broker_optional),
) -> dict[str, Any]:
    if not config.is_account_type_enabled(body.account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    _assert_live_trading_allowed(config)

    if body.account_type == AccountType.SPOT:
        broker = spot_broker
    elif body.account_type == AccountType.UM_FUTURES:
        if um_broker is None:
            raise HTTPException(
                status_code=503, detail="UM broker not initialized"
            )
        broker = um_broker
    else:
        raise HTTPException(
            status_code=400,
            detail="only SPOT/UM_FUTURES are supported for now",
        )

    exchange_order_id = body.exchange_order_id
    order_id: str | None = None

    if not exchange_order_id:
        if not body.client_order_id:
            raise HTTPException(
                status_code=400,
                detail="client_order_id or exchange_order_id required",
            )

        row = await get_trading_order_by_client_order_id(
            db_path=db_path,
            client_order_id=body.client_order_id,
        )
        if row is None:
            raise HTTPException(status_code=404, detail="order not found")
        if row.get("account_type") != body.account_type.value:
            raise HTTPException(
                status_code=400, detail="account_type mismatch"
            )
        exchange_order_id = row.get("exchange_order_id")
        order_id = str(row.get("order_id") or "") or None

    if not exchange_order_id:
        raise HTTPException(
            status_code=400,
            detail="exchange_order_id missing; order may not be created yet",
        )

    if (
        body.account_type == AccountType.SPOT
        and _binance_requires_numeric_order_id(config)
        and not _is_valid_binance_order_id(str(exchange_order_id))
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "invalid exchange_order_id for binance; "
                "expected digits (1-20)"
            ),
        )

    raw = await broker.cancel_order(
        symbol=body.symbol,
        exchange_order_id=str(exchange_order_id),
    )

    now = int(time.time())
    exchange_status = str(raw.get("status") or "") or None
    if body.client_order_id:
        await update_trading_order_by_client_order_id(
            db_path=db_path,
            client_order_id=body.client_order_id,
            updated_at=now,
            status="canceled",
            exchange_status=exchange_status,
            last_refreshed_at=now,
            raw=raw,
        )

    if order_id:
        await insert_trading_event(
            db_path=db_path,
            event_id=str(uuid.uuid4()),
            created_at=now,
            run_id=None,
            entity_type="order",
            entity_id=order_id,
            event_type="cancel_order.ok",
            payload=json.dumps(
                raw, ensure_ascii=False, separators=(",", ":")
            ),
        )

    return {
        "exchange_order_id": exchange_order_id,
        "raw": raw,
    }


@router.get("/trading/balance")
async def get_balance(
    config: AppConfig = Depends(get_config),
    account_type: AccountType = Query(AccountType.SPOT),
    spot_broker: Broker = Depends(get_spot_broker),
    um_broker: Broker | None = Depends(get_um_broker_optional),
) -> dict[str, Any]:
    if not config.is_account_type_enabled(account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    _assert_live_trading_allowed(config)

    if account_type == AccountType.SPOT:
        broker = spot_broker
    elif account_type == AccountType.UM_FUTURES:
        if um_broker is None:
            raise HTTPException(
                status_code=503, detail="UM broker not initialized"
            )
        broker = um_broker
    else:
        raise HTTPException(
            status_code=400,
            detail="only SPOT/UM_FUTURES are supported for now",
        )

    try:
        return await broker.fetch_balance()
    except Exception as e:
        raise HTTPException(status_code=502, detail=str(e)) from e


@router.post("/trading/portfolio/snapshot")
async def portfolio_snapshot(
    body: PortfolioSnapshotRequest,
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
    spot_broker: Broker = Depends(get_spot_broker),
    um_broker: Broker | None = Depends(get_um_broker_optional),
) -> dict[str, Any]:
    if not config.is_account_type_enabled(body.account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    _assert_live_trading_allowed(config)

    broker = _select_broker(
        account_type=body.account_type,
        spot_broker=spot_broker,
        um_broker=um_broker,
    )

    now = int(time.time())
    venue = (config.exchange.name or "binance").lower()

    try:
        raw_balance = await broker.fetch_balance()
    except Exception as e:
        raise HTTPException(status_code=502, detail=str(e)) from e
    balances = _normalize_ccxt_balance(raw_balance)
    balances_upserted = await upsert_trading_balances(
        db_path=db_path,
        updated_at=now,
        run_id=None,
        venue=venue,
        account_type=body.account_type.value,
        balances=balances,
    )

    try:
        raw_positions = await broker.fetch_positions()
    except Exception as e:
        raise HTTPException(status_code=502, detail=str(e)) from e
    positions = _normalize_ccxt_positions(raw_positions)
    positions_upserted = await upsert_trading_positions(
        db_path=db_path,
        updated_at=now,
        run_id=None,
        venue=venue,
        account_type=body.account_type.value,
        positions=positions,
    )

    await insert_trading_event(
        db_path=db_path,
        event_id=str(uuid.uuid4()),
        created_at=now,
        run_id=None,
        entity_type="portfolio",
        entity_id=_portfolio_entity_id(body.account_type),
        event_type="portfolio.snapshot.ok",
        payload=json.dumps(
            {
                "account_type": body.account_type.value,
                "balances_upserted": int(balances_upserted),
                "positions_upserted": int(positions_upserted),
            },
            ensure_ascii=False,
            separators=(",", ":"),
        ),
    )

    return {
        "account_type": body.account_type.value,
        "updated_at": now,
        "balances_upserted": int(balances_upserted),
        "positions_upserted": int(positions_upserted),
    }


@router.get("/trading/portfolio/balances")
async def portfolio_balances(
    account_type: AccountType = Query(AccountType.SPOT),
    limit: int = Query(200, ge=1, le=500),
    offset: int = Query(0, ge=0),
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
) -> dict[str, Any]:
    if not config.is_account_type_enabled(account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    rows = await list_trading_balances(
        db_path=db_path,
        account_type=account_type.value,
        limit=limit,
        offset=offset,
    )
    return {
        "account_type": account_type.value,
        "balances": rows,
    }


@router.get("/trading/portfolio/positions")
async def portfolio_positions(
    account_type: AccountType = Query(AccountType.SPOT),
    limit: int = Query(200, ge=1, le=500),
    offset: int = Query(0, ge=0),
    config: AppConfig = Depends(get_config),
    db_path: str = Depends(get_db_path),
) -> dict[str, Any]:
    if not config.is_account_type_enabled(account_type):
        raise HTTPException(status_code=403, detail="account_type not enabled")

    rows = await list_trading_positions(
        db_path=db_path,
        account_type=account_type.value,
        limit=limit,
        offset=offset,
    )
    return {
        "account_type": account_type.value,
        "positions": rows,
    }
