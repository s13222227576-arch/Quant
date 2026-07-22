"""
API 路由端点
"""
import logging
import threading
import time
from datetime import date, datetime, timedelta
from functools import lru_cache

import baostock as bs
import pandas as pd
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.core.database import get_db
from app.models.stock import StockBasic, SignalPool, Watchlist
from app.services.screener import run_daily_screener
from app.services.backtest import run_backtest

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1", tags=["quant"])


class WatchlistAddRequest(BaseModel):
    symbol: str


@router.get("/health")
def health_check():
    return {"status": "ok", "version": "0.1.0"}


# ═══════════════════════════════════════════════════════════════
# 选股
# ═══════════════════════════════════════════════════════════════

@router.post("/screener/run")
def run_screener(trade_date: str | None = None, db: Session = Depends(get_db)):
    try:
        signals = run_daily_screener(trade_date=trade_date, db=db)
        return {"success": True, "trade_date": trade_date, "count": len(signals), "signals": signals}
    except Exception as e:
        logger.exception("选股异常")
        raise HTTPException(status_code=500, detail=f"选股失败: {str(e)}")


@router.get("/signals/today")
def get_today_signals(db: Session = Depends(get_db)):
    results = (
        db.query(
            SignalPool.ts_code, StockBasic.name, StockBasic.industry,
            SignalPool.trade_date, SignalPool.strategy_name,
            SignalPool.signal_score, SignalPool.action,
            SignalPool.reason, SignalPool.reference_price,
            SignalPool.create_time,
        )
        .join(StockBasic, SignalPool.ts_code == StockBasic.ts_code)
        .order_by(SignalPool.signal_score.desc(), SignalPool.reference_price.desc())
        .all()
    )

    return {
        "count": len(results),
        "results": [
            {
                "ts_code": r.ts_code, "name": r.name, "industry": r.industry,
                "trade_date": str(r.trade_date), "strategy_name": r.strategy_name,
                "signal_score": r.signal_score,
                "action": r.action, "reason": r.reason,
                "reference_price": r.reference_price,
                "create_time": str(r.create_time),
            }
            for r in results
        ],
    }


# ═══════════════════════════════════════════════════════════════
# K 线历史
# ═══════════════════════════════════════════════════════════════

# Baostock 全局锁 + 缓存（每次启动清空旧缓存）
_BS_LOCK = threading.Lock()


def _clear_kline_cache():
    """清除所有 K 线缓存（避免 stale 数据和旧逻辑残留）"""
    _fetch_kline_cached.cache_clear()
    logger.info("[缓存] K线缓存已清空")


def _to_baostock_code(symbol: str) -> str:
    s = symbol.strip()
    return f"sz.{s}" if s.startswith(("0", "3")) else f"sh.{s}"


@lru_cache(maxsize=128)
def _fetch_kline_cached(symbol: str, cache_date: str) -> dict:
    """
    带锁 + 重试 + 缓存 的 K 线数据拉取
    cache_date 确保每日自动刷新缓存
    """
    bs_code = _to_baostock_code(symbol)
    ed = date.today().strftime("%Y-%m-%d")
    sd = (date.today() - timedelta(days=400)).strftime("%Y-%m-%d")

    fail = lambda msg: {"records": [], "ma10": [], "signals": [], "stop_loss_price": None, "latest_close": None, "error": msg}

    with _BS_LOCK:
        # ── 带重试的登录 ──
        lg = None
        for attempt in range(1, 4):
            try:
                lg = bs.login()
            except Exception as e:
                logger.warning(f"[K线] {symbol} 登录第{attempt}次异常: {e}")
            if lg is not None and lg.error_code == "0":
                break
            if attempt < 3:
                time.sleep(1)
        else:
            return fail(f"baostock 登录失败（重试3次）: {lg.error_msg if lg else 'Socket异常'}")

        try:
            # ── 带重试的查询 ──
            records = []
            for attempt in range(1, 4):
                try:
                    rs = bs.query_history_k_data_plus(
                        bs_code, "date,open,high,low,close,volume,amount",
                        start_date=sd, end_date=ed, frequency="d", adjustflag="2",
                    )
                    if rs is not None and rs.error_code == "0":
                        while rs.next():
                            row = rs.get_row_data()
                            try:
                                records.append({
                                    "trade_date": row[0], "open": float(row[1]),
                                    "close": float(row[4]), "high": float(row[2]),
                                    "low": float(row[3]), "vol": float(row[5]),
                                    "amount": float(row[6]),
                                })
                            except (ValueError, IndexError):
                                continue
                        if records:
                            break
                except Exception as e:
                    logger.warning(f"[K线] {symbol} 查询第{attempt}次异常: {e}")
                if attempt < 3:
                    time.sleep(1)
            else:
                return fail("数据查询失败（重试3次）")

            if not records:
                return fail(f"无数据: {symbol}")

            # ── pandas 计算 MA10 / MA_Vol_5 + 买入信号 ──
            df = pd.DataFrame(records)
            close_s = pd.to_numeric(df["close"], errors="coerce")
            vol_s = pd.to_numeric(df["vol"], errors="coerce")
            df["ma10"] = close_s.rolling(window=10).mean()
            df["ma_vol_5"] = vol_s.rolling(window=5).mean()

            ma10_list = [
                round(float(v), 2) if pd.notna(v) else None
                for v in df["ma10"]
            ]
            for i, rec in enumerate(records):
                rec["ma10"] = ma10_list[i]

            # ── B/S 状态机：严格交替的买卖信号 ──
            is_holding = False
            all_signals = []

            for _, row in df.iterrows():
                if pd.isna(row["ma10"]) or pd.isna(row["ma_vol_5"]):
                    continue

                c = float(row["close"])
                m = float(row["ma10"])
                v = float(row["vol"])
                vm = float(row["ma_vol_5"])

                if not is_holding:
                    # 空仓 → 寻找买入：收盘突破 MA10 且放量
                    if c > m and v > 1.2 * vm:
                        is_holding = True
                        all_signals.append({
                            "date": str(row["trade_date"]),
                            "close": round(c, 2),
                            "low": round(float(row["low"]), 2),
                            "high": round(float(row["high"]), 2),
                            "type": "B",
                        })
                else:
                    # 持仓 → 寻找卖出：收盘跌破 MA10
                    if c < m:
                        is_holding = False
                        all_signals.append({
                            "date": str(row["trade_date"]),
                            "close": round(c, 2),
                            "low": round(float(row["low"]), 2),
                            "high": round(float(row["high"]), 2),
                            "type": "S",
                        })

            # 当前 MA10 + 最新收盘价
            last_ma10 = ma10_list[-1] if ma10_list else None
            stop_loss_price = round(float(last_ma10), 2) if last_ma10 is not None else None
            latest_close = round(float(records[-1]["close"]), 2) if records else None

            return {
                "records": records,
                "ma10": ma10_list,
                "signals": all_signals,
                "stop_loss_price": stop_loss_price,
                "latest_close": latest_close,
                "error": None,
            }
        finally:
            try:
                bs.logout()
            except Exception:
                pass


@router.get("/stocks/{symbol}/history")
def get_stock_history(symbol: str):
    symbol = symbol.strip()
    if not symbol.isdigit() or len(symbol) != 6:
        raise HTTPException(status_code=400, detail=f"无效代码: {symbol}")

    result = _fetch_kline_cached(symbol, date.today().strftime("%Y%m%d"))
    if result["error"]:
        err = result["error"]
        if "登录" in err:
            raise HTTPException(status_code=502, detail=err)
        elif "无数据" in err:
            raise HTTPException(status_code=404, detail=err)
        else:
            raise HTTPException(status_code=502, detail=err)

    return {
        "symbol": symbol,
        "count": len(result["records"]),
        "data": result["records"],
        "ma10": result["ma10"],
        "signals": result["signals"],
        "stop_loss_price": result["stop_loss_price"],
        "latest_close": result["latest_close"],
    }


# ═══════════════════════════════════════════════════════════════
# 回测
# ═══════════════════════════════════════════════════════════════

@router.get("/backtest/run")
def run_backtest_endpoint(symbol: str = "000001"):
    symbol = symbol.strip()
    if not symbol.isdigit() or len(symbol) != 6:
        raise HTTPException(status_code=400, detail=f"无效代码: {symbol}")
    try:
        result = run_backtest(symbol)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except RuntimeError as e:
        raise HTTPException(status_code=502, detail=str(e))
    except Exception as e:
        logger.exception(f"[回测] {symbol} 异常")
        raise HTTPException(status_code=500, detail=f"回测失败: {str(e)}")
    return {"symbol": result.symbol, "metrics": result.metrics, "equity_curve": result.equity_curve, "trades": result.trades}


# ═══════════════════════════════════════════════════════════════
# 自选
# ═══════════════════════════════════════════════════════════════

@router.post("/watchlist")
def add_to_watchlist(body: WatchlistAddRequest, db: Session = Depends(get_db)):
    symbol = body.symbol.strip()
    if not symbol.isdigit() or len(symbol) != 6:
        raise HTTPException(status_code=400, detail=f"无效代码: {symbol}")
    existing = db.query(Watchlist).filter(Watchlist.symbol == symbol).first()
    if existing:
        return {"success": True, "symbol": symbol, "action": "already_exists"}
    db.add(Watchlist(symbol=symbol, create_time=datetime.utcnow()))
    db.commit()
    return {"success": True, "symbol": symbol, "action": "added"}


@router.delete("/watchlist/{symbol}")
def remove_from_watchlist(symbol: str, db: Session = Depends(get_db)):
    symbol = symbol.strip()
    item = db.query(Watchlist).filter(Watchlist.symbol == symbol).first()
    if not item:
        raise HTTPException(status_code=404, detail=f"{symbol} 不在自选")
    db.delete(item)
    db.commit()
    return {"success": True, "symbol": symbol, "action": "removed"}


@router.get("/watchlist")
def get_watchlist(db: Session = Depends(get_db)):
    results = (
        db.query(Watchlist.symbol, StockBasic.ts_code, StockBasic.name, StockBasic.industry,
                 StockBasic.total_mv, StockBasic.pe_ttm, Watchlist.create_time)
        .join(StockBasic, Watchlist.symbol == StockBasic.symbol, isouter=True)
        .order_by(Watchlist.create_time.desc())
        .all()
    )
    return {
        "count": len(results),
        "results": [
            {"symbol": r.symbol, "ts_code": r.ts_code or "", "name": r.name or "",
             "industry": r.industry or "", "total_mv": r.total_mv, "pe_ttm": r.pe_ttm,
             "create_time": str(r.create_time)}
            for r in results
        ],
    }
