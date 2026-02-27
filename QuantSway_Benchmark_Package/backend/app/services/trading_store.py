from __future__ import annotations

import json
from typing import Any

try:
    import aiosqlite
except ModuleNotFoundError:  # pragma: no cover
    aiosqlite = None  # type: ignore


def _require_aiosqlite() -> None:
    if aiosqlite is None:
        raise ModuleNotFoundError(
            "aiosqlite is required; install it (see backend/requirements.txt)"
        )


async def _get_table_columns(
    conn: aiosqlite.Connection, table: str
) -> set[str]:
    cur = await conn.execute(f"PRAGMA table_info({table})")
    rows = await cur.fetchall()
    return {str(r[1]) for r in rows}


async def _add_column_if_missing(
    conn: aiosqlite.Connection,
    *,
    table: str,
    column: str,
    ddl: str,
) -> None:
    cols = await _get_table_columns(conn, table)
    if column in cols:
        return
    await conn.execute(f"ALTER TABLE {table} ADD COLUMN {ddl}")


async def init_trading_store(db_path: str) -> None:
    _require_aiosqlite()
    async with aiosqlite.connect(db_path, timeout=30) as conn:
        # 【SQLite 高并发核心玄机：WAL 模式】
        # 默认的 SQLite 是单写/单读的（写的时候全数据库卡死）。
        # 开启 Write-Ahead Logging (WAL) 模式后，读和写就可以并发进行了！
        # 这对于前端面板疯狂拉取 K 线（读）同时后台引擎疯狂落单（写）的量化场景是绝对刚需。
        await conn.execute("PRAGMA journal_mode=WAL;")
        await conn.execute("PRAGMA foreign_keys=ON;")

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trading_engine_runs (
                run_id TEXT PRIMARY KEY,
                created_at INTEGER NOT NULL,
                mode TEXT NOT NULL,
                venue TEXT NOT NULL DEFAULT '',
                config_json TEXT NOT NULL DEFAULT '{}'
            )
            """
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trading_orders (
                order_id TEXT PRIMARY KEY,
                client_order_id TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                run_id TEXT,
                venue TEXT NOT NULL DEFAULT '',
                account_type TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                order_type TEXT NOT NULL,
                time_in_force TEXT,
                price REAL,
                qty REAL NOT NULL,
                status TEXT NOT NULL,
                exchange_order_id TEXT,
                reduce_only INTEGER NOT NULL DEFAULT 0,
                position_side TEXT,
                margin_mode TEXT,
                leverage INTEGER,
                filled_qty REAL NOT NULL DEFAULT 0.0,
                avg_price REAL,
                exchange_status TEXT,
                last_refreshed_at INTEGER,
                error_text TEXT,
                raw_json TEXT NOT NULL DEFAULT '{}',
                FOREIGN KEY(run_id) REFERENCES trading_engine_runs(run_id)
            )
            """
        )

        # 【防丢单物理防御装甲：Unique 约束带来的“幂等性”】
        # 只要带有同一个 client_order_id 的单子，在物理数据库层面绝对不可能被成功落库两次！
        # 这个索引强制把并发重复并发插入的错误直接抛出，防穿透了整个 Python 异步层的混乱。
        await conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS "
            "uq_trading_orders_client_order_id "
            "ON trading_orders(client_order_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_orders_created_at "
            "ON trading_orders(created_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_orders_updated_at "
            "ON trading_orders(updated_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_orders_account_created_at "
            "ON trading_orders(account_type, created_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_orders_"
            "account_status_created_at "
            "ON trading_orders(account_type, status, created_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_orders_"
            "account_symbol_created_at "
            "ON trading_orders(account_type, symbol, created_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_orders_status "
            "ON trading_orders(status)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_orders_run_id "
            "ON trading_orders(run_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_orders_venue "
            "ON trading_orders(venue)"
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trading_fills (
                fill_id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                run_id TEXT,
                venue TEXT NOT NULL DEFAULT '',
                account_type TEXT NOT NULL,
                symbol TEXT NOT NULL,
                exchange_fill_id TEXT,
                price REAL NOT NULL,
                qty REAL NOT NULL,
                fee REAL,
                fee_asset TEXT,
                liquidity TEXT,
                raw_json TEXT NOT NULL DEFAULT '{}',
                FOREIGN KEY(order_id) REFERENCES trading_orders(order_id),
                FOREIGN KEY(run_id) REFERENCES trading_engine_runs(run_id)
            )
            """
        )

        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_fills_order_id "
            "ON trading_fills(order_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_fills_created_at "
            "ON trading_fills(created_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_fills_run_id "
            "ON trading_fills(run_id)"
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trading_positions (
                position_key TEXT PRIMARY KEY,
                updated_at INTEGER NOT NULL,
                run_id TEXT,
                venue TEXT NOT NULL DEFAULT '',
                account_type TEXT NOT NULL,
                symbol TEXT NOT NULL,
                position_side TEXT NOT NULL DEFAULT 'NET',
                qty REAL NOT NULL,
                entry_price REAL,
                mark_price REAL,
                unrealized_pnl REAL,
                leverage INTEGER,
                margin_mode TEXT,
                raw_json TEXT NOT NULL DEFAULT '{}',
                FOREIGN KEY(run_id) REFERENCES trading_engine_runs(run_id)
            )
            """
        )

        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_positions_updated_at "
            "ON trading_positions(updated_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_positions_run_id "
            "ON trading_positions(run_id)"
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trading_balances (
                balance_key TEXT PRIMARY KEY,
                updated_at INTEGER NOT NULL,
                run_id TEXT,
                venue TEXT NOT NULL DEFAULT '',
                account_type TEXT NOT NULL,
                asset TEXT NOT NULL,
                total REAL,
                free REAL,
                used REAL,
                raw_json TEXT NOT NULL DEFAULT '{}',
                FOREIGN KEY(run_id) REFERENCES trading_engine_runs(run_id)
            )
            """
        )

        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_balances_updated_at "
            "ON trading_balances(updated_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_balances_run_id "
            "ON trading_balances(run_id)"
        )

        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trading_events (
                event_id TEXT PRIMARY KEY,
                created_at INTEGER NOT NULL,
                run_id TEXT,
                entity_type TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                FOREIGN KEY(run_id) REFERENCES trading_engine_runs(run_id)
            )
            """
        )

        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_events_created_at "
            "ON trading_events(created_at DESC)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_events_entity "
            "ON trading_events(entity_type, entity_id)"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trading_events_run_id "
            "ON trading_events(run_id)"
        )

        await _add_column_if_missing(
            conn,
            table="trading_orders",
            column="venue",
            ddl="venue TEXT NOT NULL DEFAULT ''",
        )
        await _add_column_if_missing(
            conn,
            table="trading_orders",
            column="filled_qty",
            ddl="filled_qty REAL NOT NULL DEFAULT 0.0",
        )
        await _add_column_if_missing(
            conn,
            table="trading_orders",
            column="avg_price",
            ddl="avg_price REAL",
        )
        await _add_column_if_missing(
            conn,
            table="trading_orders",
            column="exchange_status",
            ddl="exchange_status TEXT",
        )
        await _add_column_if_missing(
            conn,
            table="trading_orders",
            column="last_refreshed_at",
            ddl="last_refreshed_at INTEGER",
        )
        await _add_column_if_missing(
            conn,
            table="trading_fills",
            column="venue",
            ddl="venue TEXT NOT NULL DEFAULT ''",
        )
        await _add_column_if_missing(
            conn,
            table="trading_positions",
            column="venue",
            ddl="venue TEXT NOT NULL DEFAULT ''",
        )
        await _add_column_if_missing(
            conn,
            table="trading_balances",
            column="venue",
            ddl="venue TEXT NOT NULL DEFAULT ''",
        )
        await _add_column_if_missing(
            conn,
            table="trading_engine_runs",
            column="venue",
            ddl="venue TEXT NOT NULL DEFAULT ''",
        )

        await conn.commit()


async def insert_trading_fill(
    *,
    db_path: str,
    fill_id: str,
    order_id: str,
    created_at: int,
    run_id: str | None,
    venue: str,
    account_type: str,
    symbol: str,
    exchange_fill_id: str | None,
    price: float,
    qty: float,
    fee: float | None,
    fee_asset: str | None,
    liquidity: str | None,
    raw: dict[str, Any] | None,
) -> None:
    _require_aiosqlite()
    raw_json = json.dumps(
        raw or {}, ensure_ascii=False, separators=(",", ":")
    )

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        await conn.execute("PRAGMA foreign_keys=ON;")
        await conn.execute(
            """
            INSERT INTO trading_fills(
                fill_id,
                order_id,
                created_at,
                run_id,
                venue,
                account_type,
                symbol,
                exchange_fill_id,
                price,
                qty,
                fee,
                fee_asset,
                liquidity,
                raw_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(fill_id) DO NOTHING
            """,
            (
                fill_id,
                order_id,
                int(created_at),
                run_id,
                venue,
                account_type,
                symbol,
                exchange_fill_id,
                float(price),
                float(qty),
                float(fee) if fee is not None else None,
                fee_asset,
                liquidity,
                raw_json,
            ),
        )
        await conn.commit()


async def count_trading_fills_by_order_id(
    *,
    db_path: str,
    order_id: str,
) -> int:
    _require_aiosqlite()
    async with aiosqlite.connect(db_path, timeout=30) as conn:
        cur = await conn.execute(
            "SELECT COUNT(1) FROM trading_fills WHERE order_id = ?",
            (order_id,),
        )
        row = await cur.fetchone()
    return int(row[0] if row else 0)


async def list_trading_fills_by_order_id(
    *,
    db_path: str,
    order_id: str,
    limit: int = 500,
    offset: int = 0,
) -> list[dict[str, Any]]:
    _require_aiosqlite()
    limit = max(1, min(int(limit), 1000))
    offset = max(0, int(offset))

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            """
            SELECT
                fill_id,
                order_id,
                created_at,
                run_id,
                venue,
                account_type,
                symbol,
                exchange_fill_id,
                price,
                qty,
                fee,
                fee_asset,
                liquidity,
                raw_json
            FROM trading_fills
            WHERE order_id = ?
            ORDER BY created_at ASC
            LIMIT ? OFFSET ?
            """,
            (order_id, limit, offset),
        )
        rows = await cur.fetchall()

    out: list[dict[str, Any]] = []
    for r in rows:
        out.append(
            {
                "fill_id": r["fill_id"],
                "order_id": r["order_id"],
                "created_at": int(r["created_at"]),
                "run_id": r["run_id"],
                "venue": r["venue"],
                "account_type": r["account_type"],
                "symbol": r["symbol"],
                "exchange_fill_id": r["exchange_fill_id"],
                "price": float(r["price"]),
                "qty": float(r["qty"]),
                "fee": float(r["fee"]) if r["fee"] is not None else None,
                "fee_asset": r["fee_asset"],
                "liquidity": r["liquidity"],
                "raw_json": r["raw_json"],
            }
        )
    return out


async def list_trading_events_by_run_id(
    *,
    db_path: str,
    run_id: str,
    limit: int = 200,
    offset: int = 0,
) -> list[dict[str, Any]]:
    _require_aiosqlite()
    run_id = str(run_id).strip()
    if not run_id:
        return []

    limit = max(1, min(int(limit), 500))
    offset = max(0, int(offset))

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            """
            SELECT
                event_id,
                created_at,
                run_id,
                entity_type,
                entity_id,
                event_type,
                payload_json
            FROM trading_events
            WHERE run_id = ?
            ORDER BY created_at ASC
            LIMIT ? OFFSET ?
            """,
            (run_id, limit, offset),
        )
        rows = await cur.fetchall()

    out: list[dict[str, Any]] = []
    for r in rows:
        out.append(
            {
                "event_id": r["event_id"],
                "created_at": int(r["created_at"]),
                "run_id": r["run_id"],
                "entity_type": r["entity_type"],
                "entity_id": r["entity_id"],
                "event_type": r["event_type"],
                "payload_json": r["payload_json"],
            }
        )
    return out


async def count_trading_events_by_run_id(
    *,
    db_path: str,
    run_id: str,
) -> int:
    _require_aiosqlite()
    run_id = str(run_id).strip()
    if not run_id:
        return 0

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        cur = await conn.execute(
            "SELECT COUNT(1) FROM trading_events WHERE run_id = ?",
            (run_id,),
        )
        row = await cur.fetchone()

    if not row:
        return 0
    return int(row[0] or 0)


async def list_trading_orders_for_reconcile(
    *,
    db_path: str,
    account_type: str | None,
    now: int,
    min_refresh_age_seconds: int,
    limit: int = 50,
    offset: int = 0,
) -> list[dict[str, Any]]:
    _require_aiosqlite()
    limit = max(1, min(int(limit), 500))
    offset = max(0, int(offset))
    cutoff = int(now) - max(0, int(min_refresh_age_seconds))

    terminal = ("closed", "canceled", "rejected", "expired")

    where_account_type = ""
    params_account_type: tuple[Any, ...] = ()
    if account_type:
        where_account_type = " AND account_type = ?"
        params_account_type = (account_type,)

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            f"""
            SELECT
                order_id,
                client_order_id,
                created_at,
                updated_at,
                run_id,
                venue,
                account_type,
                symbol,
                status,
                exchange_order_id,
                filled_qty,
                last_refreshed_at
            FROM trading_orders
            WHERE
                COALESCE(exchange_order_id, '') != ''
                {where_account_type}
                AND (
                    status NOT IN (?, ?, ?, ?)
                    OR COALESCE(filled_qty, 0.0) > 0
                )
                AND (
                    last_refreshed_at IS NULL
                    OR last_refreshed_at <= ?
                )
            ORDER BY COALESCE(last_refreshed_at, 0) ASC, updated_at ASC
            LIMIT ? OFFSET ?
            """,
            (
                *params_account_type,
                terminal[0],
                terminal[1],
                terminal[2],
                terminal[3],
                cutoff,
                limit,
                offset,
            ),
        )
        rows = await cur.fetchall()

    out: list[dict[str, Any]] = []
    for r in rows:
        out.append(
            {
                "order_id": r["order_id"],
                "client_order_id": r["client_order_id"],
                "created_at": int(r["created_at"]),
                "updated_at": int(r["updated_at"]),
                "run_id": r["run_id"],
                "venue": r["venue"],
                "account_type": r["account_type"],
                "symbol": r["symbol"],
                "status": r["status"],
                "exchange_order_id": r["exchange_order_id"],
                "filled_qty": float(r["filled_qty"]),
                "last_refreshed_at": (
                    int(r["last_refreshed_at"])
                    if r["last_refreshed_at"] is not None
                    else None
                ),
            }
        )

    return out


async def count_trading_orders_for_reconcile(
    *,
    db_path: str,
    account_type: str | None,
    now: int,
    min_refresh_age_seconds: int,
) -> int:
    _require_aiosqlite()
    cutoff = int(now) - max(0, int(min_refresh_age_seconds))
    terminal = ("closed", "canceled", "rejected", "expired")

    where_account_type = ""
    params_account_type: tuple[Any, ...] = ()
    if account_type:
        where_account_type = " AND account_type = ?"
        params_account_type = (account_type,)

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        cur = await conn.execute(
            f"""
            SELECT COUNT(1)
            FROM trading_orders
            WHERE
                COALESCE(exchange_order_id, '') != ''
                {where_account_type}
                AND (
                    status NOT IN (?, ?, ?, ?)
                    OR COALESCE(filled_qty, 0.0) > 0
                )
                AND (
                    last_refreshed_at IS NULL
                    OR last_refreshed_at <= ?
                )
            """,
            (
                *params_account_type,
                terminal[0],
                terminal[1],
                terminal[2],
                terminal[3],
                cutoff,
            ),
        )
        row = await cur.fetchone()
    return int(row[0] if row else 0)


async def list_trading_events(
    *,
    db_path: str,
    entity_type: str,
    entity_id: str,
    limit: int = 200,
    offset: int = 0,
) -> list[dict[str, Any]]:
    limit = max(1, min(int(limit), 500))
    offset = max(0, int(offset))

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            """
            SELECT
                event_id,
                created_at,
                run_id,
                entity_type,
                entity_id,
                event_type,
                payload_json
            FROM trading_events
            WHERE entity_type = ? AND entity_id = ?
            ORDER BY created_at ASC
            LIMIT ? OFFSET ?
            """,
            (entity_type, entity_id, limit, offset),
        )
        rows = await cur.fetchall()

    out: list[dict[str, Any]] = []
    for r in rows:
        out.append(
            {
                "event_id": r["event_id"],
                "created_at": int(r["created_at"]),
                "run_id": r["run_id"],
                "entity_type": r["entity_type"],
                "entity_id": r["entity_id"],
                "event_type": r["event_type"],
                "payload_json": r["payload_json"],
            }
        )

    return out


async def list_trading_events_latest(
    *,
    db_path: str,
    entity_type: str,
    entity_id: str,
    limit: int = 50,
) -> list[dict[str, Any]]:
    limit = max(1, min(int(limit), 500))

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            """
            SELECT
                event_id,
                created_at,
                run_id,
                entity_type,
                entity_id,
                event_type,
                payload_json
            FROM trading_events
            WHERE entity_type = ? AND entity_id = ?
            ORDER BY created_at DESC
            LIMIT ?
            """,
            (entity_type, entity_id, limit),
        )
        rows = await cur.fetchall()

    out: list[dict[str, Any]] = []
    for r in rows:
        out.append(
            {
                "event_id": r["event_id"],
                "created_at": int(r["created_at"]),
                "run_id": r["run_id"],
                "entity_type": r["entity_type"],
                "entity_id": r["entity_id"],
                "event_type": r["event_type"],
                "payload_json": r["payload_json"],
            }
        )

    return out


async def insert_trading_event(
    *,
    db_path: str,
    event_id: str,
    created_at: int,
    run_id: str | None,
    entity_type: str,
    entity_id: str,
    event_type: str,
    payload: str,
) -> None:
    _require_aiosqlite()
    async with aiosqlite.connect(db_path, timeout=30) as conn:
        await conn.execute("PRAGMA foreign_keys=ON;")
        await conn.execute(
            """
            INSERT INTO trading_events(
                event_id,
                created_at,
                run_id,
                entity_type,
                entity_id,
                event_type,
                payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                int(created_at),
                run_id,
                entity_type,
                entity_id,
                event_type,
                payload,
            ),
        )
        await conn.commit()


async def get_trading_order_by_client_order_id(
    *,
    db_path: str,
    client_order_id: str,
) -> dict[str, Any] | None:
    _require_aiosqlite()
    async with aiosqlite.connect(db_path, timeout=30) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            """
            SELECT
                order_id,
                client_order_id,
                created_at,
                updated_at,
                run_id,
                venue,
                account_type,
                symbol,
                side,
                order_type,
                time_in_force,
                price,
                qty,
                status,
                exchange_order_id,
                reduce_only,
                position_side,
                margin_mode,
                leverage,
                filled_qty,
                avg_price,
                exchange_status,
                last_refreshed_at,
                error_text,
                raw_json
            FROM trading_orders
            WHERE client_order_id = ?
            LIMIT 1
            """,
            (client_order_id,),
        )
        row = await cur.fetchone()

    if not row:
        return None

    return _trading_order_row_to_dict(row)


def _trading_order_row_to_dict(row: aiosqlite.Row) -> dict[str, Any]:
    return {
        "order_id": row["order_id"],
        "client_order_id": row["client_order_id"],
        "created_at": int(row["created_at"]),
        "updated_at": int(row["updated_at"]),
        "run_id": row["run_id"],
        "venue": row["venue"],
        "account_type": row["account_type"],
        "symbol": row["symbol"],
        "side": row["side"],
        "order_type": row["order_type"],
        "time_in_force": row["time_in_force"],
        "price": float(row["price"]) if row["price"] is not None else None,
        "qty": float(row["qty"]),
        "status": row["status"],
        "exchange_order_id": row["exchange_order_id"],
        "reduce_only": int(row["reduce_only"]),
        "position_side": row["position_side"],
        "margin_mode": row["margin_mode"],
        "leverage": (
            int(row["leverage"]) if row["leverage"] is not None else None
        ),
        "filled_qty": float(row["filled_qty"]),
        "avg_price": (
            float(row["avg_price"]) if row["avg_price"] is not None else None
        ),
        "exchange_status": row["exchange_status"],
        "last_refreshed_at": (
            int(row["last_refreshed_at"])
            if row["last_refreshed_at"] is not None
            else None
        ),
        "error_text": row["error_text"],
        "raw_json": row["raw_json"],
    }


def _build_trading_orders_where_clause(
    *,
    account_type: str | None,
    symbol: str | None,
    status: str | None,
    run_id: str | None,
    venue: str | None,
    side: str | None,
    order_type: str | None,
    client_order_id_prefix: str | None,
    created_at_from: int | None,
    created_at_to: int | None,
    updated_at_from: int | None,
    updated_at_to: int | None,
) -> tuple[str, list[Any]]:
    where = "WHERE 1=1"
    params: list[Any] = []

    if account_type:
        where += " AND account_type = ?"
        params.append(account_type)
    if symbol:
        where += " AND symbol = ?"
        params.append(symbol)
    if status:
        where += " AND status = ?"
        params.append(status)
    if run_id:
        where += " AND run_id = ?"
        params.append(run_id)
    if venue:
        where += " AND venue = ?"
        params.append(venue)
    if side:
        where += " AND side = ?"
        params.append(side)
    if order_type:
        where += " AND order_type = ?"
        params.append(order_type)
    if client_order_id_prefix:
        where += " AND client_order_id LIKE ?"
        params.append(f"{client_order_id_prefix}%")

    if created_at_from is not None:
        where += " AND created_at >= ?"
        params.append(int(created_at_from))
    if created_at_to is not None:
        where += " AND created_at <= ?"
        params.append(int(created_at_to))
    if updated_at_from is not None:
        where += " AND updated_at >= ?"
        params.append(int(updated_at_from))
    if updated_at_to is not None:
        where += " AND updated_at <= ?"
        params.append(int(updated_at_to))

    return where, params


async def count_trading_orders(
    *,
    db_path: str,
    account_type: str | None,
    symbol: str | None = None,
    status: str | None = None,
    run_id: str | None = None,
    venue: str | None = None,
    side: str | None = None,
    order_type: str | None = None,
    client_order_id_prefix: str | None = None,
    created_at_from: int | None = None,
    created_at_to: int | None = None,
    updated_at_from: int | None = None,
    updated_at_to: int | None = None,
) -> int:
    _require_aiosqlite()
    where, params = _build_trading_orders_where_clause(
        account_type=account_type,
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

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        cur = await conn.execute(
            f"""
            SELECT COUNT(1)
            FROM trading_orders
            {where}
            """,
            (*params,),
        )
        row = await cur.fetchone()

    if not row:
        return 0
    return int(row[0] or 0)


async def list_trading_orders(
    *,
    db_path: str,
    account_type: str | None,
    limit: int = 200,
    offset: int = 0,
    symbol: str | None = None,
    status: str | None = None,
    run_id: str | None = None,
    venue: str | None = None,
    side: str | None = None,
    order_type: str | None = None,
    client_order_id_prefix: str | None = None,
    created_at_from: int | None = None,
    created_at_to: int | None = None,
    updated_at_from: int | None = None,
    updated_at_to: int | None = None,
) -> list[dict[str, Any]]:
    _require_aiosqlite()
    limit = max(1, min(int(limit), 500))
    offset = max(0, int(offset))

    where, params = _build_trading_orders_where_clause(
        account_type=account_type,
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

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            f"""
            SELECT
                order_id,
                client_order_id,
                created_at,
                updated_at,
                run_id,
                venue,
                account_type,
                symbol,
                side,
                order_type,
                time_in_force,
                price,
                qty,
                status,
                exchange_order_id,
                reduce_only,
                position_side,
                margin_mode,
                leverage,
                filled_qty,
                avg_price,
                exchange_status,
                last_refreshed_at,
                error_text,
                raw_json
            FROM trading_orders
            {where}
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?
            """,
            (*params, limit, offset),
        )
        rows = await cur.fetchall()

    return [_trading_order_row_to_dict(r) for r in rows]


async def insert_trading_order(
    *,
    db_path: str,
    order_id: str,
    client_order_id: str,
    created_at: int,
    updated_at: int,
    run_id: str | None,
    venue: str,
    account_type: str,
    symbol: str,
    side: str,
    order_type: str,
    time_in_force: str | None,
    price: float | None,
    qty: float,
    status: str,
    exchange_order_id: str | None,
    reduce_only: int,
    position_side: str | None,
    margin_mode: str | None,
    leverage: int | None,
    error_text: str | None,
    raw: dict[str, Any] | None,
) -> None:
    raw_json = json.dumps(
        raw or {}, ensure_ascii=False, separators=(",", ":")
    )
    async with aiosqlite.connect(db_path, timeout=30) as conn:
        await conn.execute("PRAGMA foreign_keys=ON;")
        await conn.execute(
            """
            INSERT INTO trading_orders(
                order_id,
                client_order_id,
                created_at,
                updated_at,
                run_id,
                venue,
                account_type,
                symbol,
                side,
                order_type,
                time_in_force,
                price,
                qty,
                status,
                exchange_order_id,
                reduce_only,
                position_side,
                margin_mode,
                leverage,
                error_text,
                raw_json
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            (
                order_id,
                client_order_id,
                int(created_at),
                int(updated_at),
                run_id,
                venue,
                account_type,
                symbol,
                side,
                order_type,
                time_in_force,
                float(price) if price is not None else None,
                float(qty),
                status,
                exchange_order_id,
                int(reduce_only),
                position_side,
                margin_mode,
                int(leverage) if leverage is not None else None,
                error_text,
                raw_json,
            ),
        )
        await conn.commit()


async def update_trading_order_by_client_order_id(
    *,
    db_path: str,
    client_order_id: str,
    updated_at: int,
    status: str | None = None,
    exchange_order_id: str | None = None,
    filled_qty: float | None = None,
    avg_price: float | None = None,
    exchange_status: str | None = None,
    last_refreshed_at: int | None = None,
    error_text: str | None = None,
    raw: dict[str, Any] | None = None,
) -> None:
    _require_aiosqlite()
    # 【防止状态机“时光倒流”与乱序覆盖】
    # 在这个函数中，我们其实可以加入更严格的乐观锁（Optimistic Locking）机制。
    # 因为在异步系统/分布式节点下，网络回调可能是乱序到达的。
    # 比如：1. 单子成交了 (filled)，且先推给了服务器。
    #      2. 但刚才发单时的 200 OK HTTP 响应因为中间路由节点延迟，在 filled 之后才抵达。
    # 如果不保护，订单状态就会变成荒谬的 filled -> open/new。
    # 工业级的做法是在 UPDATE 末尾加上限制，比如：
    # "WHERE client_order_id = ? AND updated_at <= ?" 
    # 或者用状态机单向规则：
    # "AND status NOT IN ('filled', 'canceled', 'rejected')"
    # 本项目目前采用了按时间线强势覆盖，未来如果采用多 WebSocket 节点接收回报，这里需要升级。
    sets: list[str] = ["updated_at = ?"]
    params: list[Any] = [int(updated_at)]

    if status is not None:
        sets.append("status = ?")
        params.append(status)
    if exchange_order_id is not None:
        sets.append("exchange_order_id = ?")
        params.append(exchange_order_id)
    if filled_qty is not None:
        sets.append("filled_qty = ?")
        params.append(float(filled_qty))
    if avg_price is not None:
        sets.append("avg_price = ?")
        params.append(float(avg_price))
    if exchange_status is not None:
        sets.append("exchange_status = ?")
        params.append(exchange_status)
    if last_refreshed_at is not None:
        sets.append("last_refreshed_at = ?")
        params.append(int(last_refreshed_at))
    if error_text is not None:
        sets.append("error_text = ?")
        params.append(error_text)
    if raw is not None:
        sets.append("raw_json = ?")
        params.append(
            json.dumps(
                raw, ensure_ascii=False, separators=(",", ":")
            )
        )

    params.append(client_order_id)

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        await conn.execute("PRAGMA foreign_keys=ON;")
        await conn.execute(
            f"UPDATE trading_orders SET {', '.join(sets)} "
            "WHERE client_order_id = ?",
            tuple(params),
        )
        await conn.commit()


async def upsert_trading_balances(
    *,
    db_path: str,
    updated_at: int,
    run_id: str | None,
    venue: str,
    account_type: str,
    balances: list[dict[str, Any]],
) -> int:
    _require_aiosqlite()
    rows: list[tuple[Any, ...]] = []
    for b in balances:
        asset = str(b.get("asset") or "").strip()
        if not asset:
            continue
        balance_key = f"{account_type}:{asset}"
        raw_json = json.dumps(
            b.get("raw") or {}, ensure_ascii=False, separators=(",", ":")
        )
        rows.append(
            (
                balance_key,
                int(updated_at),
                run_id,
                venue,
                account_type,
                asset,
                float(b.get("total") or 0.0),
                float(b.get("free") or 0.0),
                float(b.get("used") or 0.0),
                raw_json,
            )
        )

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        await conn.execute("PRAGMA foreign_keys=ON;")
        await conn.executemany(
            """
            INSERT INTO trading_balances(
                balance_key,
                updated_at,
                run_id,
                venue,
                account_type,
                asset,
                total,
                free,
                used,
                raw_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(balance_key) DO UPDATE SET
                updated_at=excluded.updated_at,
                run_id=excluded.run_id,
                venue=excluded.venue,
                account_type=excluded.account_type,
                asset=excluded.asset,
                total=excluded.total,
                free=excluded.free,
                used=excluded.used,
                raw_json=excluded.raw_json
            """,
            rows,
        )
        await conn.commit()
    return len(rows)


async def upsert_trading_positions(
    *,
    db_path: str,
    updated_at: int,
    run_id: str | None,
    venue: str,
    account_type: str,
    positions: list[dict[str, Any]],
) -> int:
    _require_aiosqlite()
    rows: list[tuple[Any, ...]] = []
    for p in positions:
        symbol = str(p.get("symbol") or "").strip()
        if not symbol:
            continue
        position_side = str(p.get("position_side") or "NET")
        position_key = f"{account_type}:{symbol}:{position_side}"
        raw_json = json.dumps(
            p.get("raw") or {}, ensure_ascii=False, separators=(",", ":")
        )
        rows.append(
            (
                position_key,
                int(updated_at),
                run_id,
                venue,
                account_type,
                symbol,
                position_side,
                float(p.get("qty") or 0.0),
                p.get("entry_price"),
                p.get("mark_price"),
                p.get("unrealized_pnl"),
                p.get("leverage"),
                p.get("margin_mode"),
                raw_json,
            )
        )

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        await conn.execute("PRAGMA foreign_keys=ON;")
        await conn.executemany(
            """
            INSERT INTO trading_positions(
                position_key,
                updated_at,
                run_id,
                venue,
                account_type,
                symbol,
                position_side,
                qty,
                entry_price,
                mark_price,
                unrealized_pnl,
                leverage,
                margin_mode,
                raw_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(position_key) DO UPDATE SET
                updated_at=excluded.updated_at,
                run_id=excluded.run_id,
                venue=excluded.venue,
                account_type=excluded.account_type,
                symbol=excluded.symbol,
                position_side=excluded.position_side,
                qty=excluded.qty,
                entry_price=excluded.entry_price,
                mark_price=excluded.mark_price,
                unrealized_pnl=excluded.unrealized_pnl,
                leverage=excluded.leverage,
                margin_mode=excluded.margin_mode,
                raw_json=excluded.raw_json
            """,
            rows,
        )
        await conn.commit()
    return len(rows)


async def list_trading_balances(
    *,
    db_path: str,
    account_type: str,
    limit: int = 500,
    offset: int = 0,
) -> list[dict[str, Any]]:
    _require_aiosqlite()
    limit = max(1, min(int(limit), 1000))
    offset = max(0, int(offset))

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            """
            SELECT
                balance_key,
                updated_at,
                run_id,
                venue,
                account_type,
                asset,
                total,
                free,
                used,
                raw_json
            FROM trading_balances
            WHERE account_type = ?
            ORDER BY total DESC
            LIMIT ? OFFSET ?
            """,
            (account_type, limit, offset),
        )
        rows = await cur.fetchall()

    out: list[dict[str, Any]] = []
    for r in rows:
        out.append(
            {
                "balance_key": r["balance_key"],
                "updated_at": int(r["updated_at"]),
                "run_id": r["run_id"],
                "venue": r["venue"],
                "account_type": r["account_type"],
                "asset": r["asset"],
                "total": float(r["total"]),
                "free": float(r["free"]) if r["free"] is not None else None,
                "used": float(r["used"]) if r["used"] is not None else None,
                "raw_json": r["raw_json"],
            }
        )
    return out


async def list_trading_positions(
    *,
    db_path: str,
    account_type: str,
    limit: int = 500,
    offset: int = 0,
) -> list[dict[str, Any]]:
    _require_aiosqlite()
    limit = max(1, min(int(limit), 1000))
    offset = max(0, int(offset))

    async with aiosqlite.connect(db_path, timeout=30) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            """
            SELECT
                position_key,
                updated_at,
                run_id,
                venue,
                account_type,
                symbol,
                position_side,
                qty,
                entry_price,
                mark_price,
                unrealized_pnl,
                leverage,
                margin_mode,
                raw_json
            FROM trading_positions
            WHERE account_type = ?
            ORDER BY updated_at DESC
            LIMIT ? OFFSET ?
            """,
            (account_type, limit, offset),
        )
        rows = await cur.fetchall()

    out: list[dict[str, Any]] = []
    for r in rows:
        out.append(
            {
                "position_key": r["position_key"],
                "updated_at": int(r["updated_at"]),
                "run_id": r["run_id"],
                "venue": r["venue"],
                "account_type": r["account_type"],
                "symbol": r["symbol"],
                "position_side": r["position_side"],
                "qty": float(r["qty"]),
                "entry_price": (
                    float(r["entry_price"])
                    if r["entry_price"] is not None
                    else None
                ),
                "mark_price": (
                    float(r["mark_price"])
                    if r["mark_price"] is not None
                    else None
                ),
                "unrealized_pnl": (
                    float(r["unrealized_pnl"])
                    if r["unrealized_pnl"] is not None
                    else None
                ),
                "leverage": (
                    int(r["leverage"])
                    if r["leverage"] is not None
                    else None
                ),
                "margin_mode": r["margin_mode"],
                "raw_json": r["raw_json"],
            }
        )
    return out
