from __future__ import annotations

import time

from app.core.config import AppConfig
from app.services.trading_store import count_trading_orders


class RiskRejected(Exception):
    def __init__(self, *, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = int(status_code)
        self.detail = str(detail)


async def assert_order_risk_allowed(
    *,
    config: AppConfig,
    db_path: str,
    account_type: str,
    qty: float,
    price: float | None,
    now: int | None = None,
) -> None:
    r = config.trading_risk
    if not bool(r.enabled):
        return

    q = float(qty)
    if q > float(r.max_qty):
        raise RiskRejected(
            status_code=400,
            detail=f"risk rejected: qty {q} > max_qty {float(r.max_qty)}",
        )

    if price is not None:
        notional = float(price) * q
        if notional > float(r.max_notional):
            raise RiskRejected(
                status_code=400,
                detail=(
                    f"risk rejected: notional {notional} > "
                    f"max_notional {float(r.max_notional)}"
                ),
            )

    now_ts = int(now) if now is not None else int(time.time())
    window_from = max(0, now_ts - 60)

    open_cnt = 0
    if int(r.max_open_orders) >= 0:
        open_cnt += int(
            await count_trading_orders(
                db_path=db_path,
                account_type=account_type,
                status="open",
            )
        )
        open_cnt += int(
            await count_trading_orders(
                db_path=db_path,
                account_type=account_type,
                status="new",
            )
        )

        if int(open_cnt) >= int(r.max_open_orders):
            raise RiskRejected(
                status_code=429,
                detail=(
                    "risk rejected: max_open_orders exceeded "
                    f"(max_open_orders={int(r.max_open_orders)})"
                ),
            )

    if int(r.max_errors_per_minute) >= 0:
        err_cnt = await count_trading_orders(
            db_path=db_path,
            account_type=account_type,
            status="error",
            updated_at_from=window_from,
        )
        if int(err_cnt) >= int(r.max_errors_per_minute):
            raise RiskRejected(
                status_code=429,
                detail=(
                    "risk rejected: max_errors_per_minute exceeded "
                    f"(max_errors_per_minute={int(r.max_errors_per_minute)})"
                ),
            )

    recent = await count_trading_orders(
        db_path=db_path,
        account_type=account_type,
        created_at_from=window_from,
    )

    if int(recent) >= int(r.max_orders_per_minute):
        raise RiskRejected(
            status_code=429,
            detail=(
                "risk rejected: rate limit exceeded "
                f"(max_orders_per_minute={int(r.max_orders_per_minute)})"
            ),
        )
