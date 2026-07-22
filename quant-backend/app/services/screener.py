"""
核心选股服务 · 散户交易助手
数据源：baostock · 股票池：中证 500 · 策略：近3日放量突破 MA10
"""

import logging
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from typing import Any

import baostock as bs
import numpy as np
import pandas as pd
from sqlalchemy.orm import Session

from app.models.stock import StockBasic, SignalPool

logger = logging.getLogger(__name__)

MAX_WORKERS = 4
REQUEST_DELAY = 0.3
LOOKBACK_DAYS = 60
TOP_N = 10
SINGLE_STOCK_TIMEOUT = 60
BREAKOUT_LOOKBACK = 3       # 回溯天数
VOL_RATIO_THRESHOLD = 1.2   # 放量最低门槛
MAX_RETRIES = 1             # 失败重试次数
RETRY_DELAY = 1.0           # 重试前等待（秒）

_BS_LOCK = threading.Lock()


# ── 工具函数 ──────────────────────────────────────────────────

def _to_date(val: Any) -> date | None:
    if val is None: return None
    if isinstance(val, (date, datetime)): return val if isinstance(val, date) else val.date()
    if isinstance(val, pd.Timestamp): return val.date()
    s = str(val).strip()
    if pd.isna(val) or s in ("", "NaT", "nan"): return None
    if len(s) == 8 and s.isdigit():
        try: return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
        except (ValueError, TypeError): return None
    if "-" in s:
        try: return pd.Timestamp(s).date()
        except (ValueError, TypeError): return None
    return None

def _bs_to_ts_code(bs_code: str) -> str:
    parts = bs_code.split(".")
    return f"{parts[1]}.{parts[0].upper()}" if len(parts) == 2 else bs_code

def _from_ts_code(ts_code: str) -> str:
    return ts_code.split(".")[0]

def _normalize_bs_code(raw: str) -> str:
    code = str(raw).strip().lower()
    if code.startswith(("sh.", "sz.", "bj.")):
        return code
    if "." in code and len(code) > 7:
        parts = code.split(".")
        num, exchange = parts[0], parts[1].lower()
        if exchange in ("sh", "sz", "bj"):
            return f"{exchange}.{num}"
    if code.isdigit() and len(code) == 6:
        return f"sh.{code}" if code.startswith("6") else f"sz.{code}"
    return code


# ═══════════════════════════════════════════════════════════════
# 公开入口
# ═══════════════════════════════════════════════════════════════

def run_daily_screener(
    trade_date: str | None = None, db: Session | None = None
) -> list[dict]:
    if trade_date is None:
        trade_date = date.today().strftime("%Y%m%d")

    logger.info(f"========== 散户助手扫描 · {trade_date} ==========")

    # ── 带重试的登录（最多 3 次，每次间隔 5 秒）──
    lg = None
    for login_attempt in range(1, 4):
        try:
            lg = bs.login()
        except Exception as e:
            logger.warning(f"[BS] 登录第{login_attempt}次异常: {e}")
        if lg is not None and lg.error_code == "0":
            logger.info(f"[BS] 全局登录成功 (第{login_attempt}次)")
            break
        logger.warning(f"[BS] 登录第{login_attempt}次失败: {lg.error_msg if lg else 'Socket异常'}")
        if login_attempt < 3:
            time.sleep(5)
    else:
        logger.error("[BS] 登录重试3次全部失败，请检查网络或baostock服务器状态")
        return []

    try:
        pool = _get_zz500_pool()
        if not pool:
            return []
        logger.info(f"[池] 中证 500: {len(pool)} 只")

        scored = _concurrent_scan(pool, trade_date)
        logger.info(f"[扫描] 成功: {len(scored)} / {len(pool)}")

        if not scored:
            return []

        # 排序：BUY 在前（按量比降序），WATCH 在后
        buy_list = [s for s in scored if s.get("action") == "BUY"]
        watch_list = [s for s in scored if s.get("action") != "BUY"]
        buy_list.sort(key=lambda x: x.get("vol_ratio", 0), reverse=True)
        top = (buy_list + watch_list)[:TOP_N]

        logger.info(f"[结果] BUY={len(buy_list)}  WATCH={len(watch_list)}  Top{TOP_N}={len(top)}")
        for i, s in enumerate(top, 1):
            logger.info(
                f"  #{i:2d}  {s['ts_code']}  {s['name']:<8s}  "
                f"{s['action']:<5s}  {s['reason']:<20s}  "
                f"ref={s.get('reference_price',0):.2f}  "
                f"量比={s.get('vol_ratio',0):.2f}"
            )

        signals = []
        for row in top:
            signals.append({
                "ts_code": row["ts_code"],
                "name": row.get("name", ""),
                "industry": row.get("industry", ""),
                "trade_date": _to_date(trade_date),
                "strategy_name": "散户交易助手",
                "action": row["action"],
                "reason": row["reason"],
                "reference_price": row["reference_price"],
                "close": row["close"],
                "ma10": row["MA10"],
                "vol_ratio": row["vol_ratio"],
                "dif": row["DIF"],
                "dea": row["DEA"],
            })

        if db is not None:
            _sync_stock_basic(db, top)
            _save_signals(db, signals, trade_date)

        logger.info(f"[DONE] 返回 {len(signals)} 条建议")
        return signals

    finally:
        bs.logout()
        logger.info("[BS] 全局登出")


# ═══════════════════════════════════════════════════════════════
# 1. 中证 500 成分股
# ═══════════════════════════════════════════════════════════════

def _get_zz500_pool() -> list[dict]:
    try:
        with _BS_LOCK:
            rs = bs.query_zz500_stocks()
        if rs.error_code != "0":
            logger.error(f"query_zz500_stocks 失败: {rs.error_msg}")
            return []
        # 字段: [updateDate, code, code_name]
        pool = []
        while rs.next():
            row = rs.get_row_data()
            bs_code = _normalize_bs_code(row[1])
            name = row[2] if len(row) > 2 else ""
            pool.append({"bs_code": bs_code, "name": name, "ts_code": _bs_to_ts_code(bs_code)})
        logger.info(f"[池] 中证 500 预览: {[p['ts_code'] for p in pool[:6]]}...")
        return pool
    except Exception as e:
        logger.error(f"[池] 异常: {e}")
        return []


# ═══════════════════════════════════════════════════════════════
# 2. 并发扫描
# ═══════════════════════════════════════════════════════════════

def _concurrent_scan(pool: list[dict], trade_date: str) -> list[dict]:
    start_date = (date.today() - timedelta(days=150)).strftime("%Y-%m-%d")
    end_date = date.today().strftime("%Y-%m-%d")
    results: list[dict] = []
    total = len(pool)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        fm = {
            executor.submit(
                _score_single_stock,
                s["bs_code"], s["ts_code"], s.get("name", ""),
                start_date, end_date,
            ): s for s in pool
        }
        for i, future in enumerate(as_completed(fm), 1):
            stock = fm[future]
            try:
                result = future.result(timeout=SINGLE_STOCK_TIMEOUT)
                if result is not None:
                    results.append(result)
            except Exception as e:
                logger.warning(f"[并发] {stock['ts_code']} 异常: {e}")
            if i % 50 == 0 or i == total:
                logger.info(f"[并发] {i}/{total} (成功: {len(results)})")
    return results


# ═══════════════════════════════════════════════════════════════
# 3. 单票判定（散户逻辑）
# ═══════════════════════════════════════════════════════════════

def _score_single_stock(
    bs_code: str, ts_code: str, name: str,
    start_date: str, end_date: str,
) -> dict | None:
    import pandas_ta as ta

    time.sleep(REQUEST_DELAY)
    bs_code = _normalize_bs_code(bs_code)

    # ── 带重试的 baostock 数据拉取 ──
    rows = None
    last_error = ""
    for attempt in range(MAX_RETRIES + 1):
        try:
            with _BS_LOCK:
                rs = bs.query_history_k_data_plus(
                    bs_code,
                    "date,open,high,low,close,volume,pctChg",
                    start_date=start_date, end_date=end_date,
                    frequency="d", adjustflag="2",
                )
            if rs is not None and rs.error_code == "0":
                with _BS_LOCK:
                    rows = []
                    while rs.next():
                        rows.append(rs.get_row_data())
                if len(rows) >= 20:
                    break  # 成功
                else:
                    last_error = f"数据不足({len(rows)}行)"
            else:
                last_error = f"error_code={rs.error_code if rs else 'None'}"
        except Exception as e:
            last_error = str(e)

        if attempt < MAX_RETRIES:
            logger.debug(f"[重试] {ts_code} 第{attempt+1}次失败({last_error})，{RETRY_DELAY}s后重试...")
            time.sleep(RETRY_DELAY)

    if rows is None or len(rows) < 20:
        return None

    try:
        df = pd.DataFrame(rows, columns=rs.fields)
        df.rename(columns={"date": "trade_date", "volume": "vol", "pctChg": "pct_chg"}, inplace=True)
        df["trade_date"] = pd.to_datetime(df["trade_date"], errors="coerce").apply(
            lambda x: x.date() if pd.notna(x) else None
        )
        for col in ["open", "high", "low", "close", "vol", "pct_chg"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        df = df.dropna(subset=["close"]).sort_values("trade_date")
        df = df.tail(LOOKBACK_DAYS).copy()
        if len(df) < 20:
            return None

        close = df["close"].astype(float)
        vol = df["vol"].astype(float)
        df["MA10"] = close.rolling(window=10).mean()
        df["MA_Vol_5"] = vol.rolling(window=5).mean()

        macd_df = ta.macd(close, fast=12, slow=26, signal=9)
        df["DIF"] = macd_df["MACD_12_26_9"]
        df["DEA"] = macd_df["MACDs_12_26_9"]

        latest = df.iloc[-1]
        if pd.isna(latest["MA10"]) or pd.isna(latest["MA_Vol_5"]):
            return None

        close_val = float(latest["close"])
        ma10_val = float(latest["MA10"])
        vol_ratio = (
            float(latest["vol"]) / float(latest["MA_Vol_5"])
            if latest["MA_Vol_5"] > 0 else 1.0
        )
        pct_chg_val = float(latest["pct_chg"]) if pd.notna(latest.get("pct_chg")) else 0.0
        dif_val = float(latest["DIF"]) if pd.notna(latest.get("DIF")) else 0.0
        dea_val = float(latest["DEA"]) if pd.notna(latest.get("DEA")) else 0.0

        # ── 近 3 日放量突破检测 ──
        lookback = df.tail(BREAKOUT_LOOKBACK)
        breakout_found = False
        best_vr = 1.0
        best_close = close_val

        for _, row in lookback.iterrows():
            if pd.notna(row["MA10"]) and pd.notna(row["MA_Vol_5"]):
                c = float(row["close"])
                m = float(row["MA10"])
                v = float(row["vol"])
                vm = float(row["MA_Vol_5"])
                if c > m and v > VOL_RATIO_THRESHOLD * vm:
                    breakout_found = True
                    vr = v / vm
                    if vr > best_vr:
                        best_vr = vr
                        best_close = c

        if breakout_found:
            action = "BUY"
            reason = "近3日放量突破MA10"
        else:
            action = "WATCH"
            reason = "未出现放量突破信号"

        return {
            "ts_code": ts_code, "name": name, "industry": "中证500",
            "action": action, "reason": reason,
            "reference_price": round(best_close, 2),
            "close": close_val, "MA10": round(ma10_val, 2),
            "vol_ratio": round(best_vr, 2),
            "DIF": round(dif_val, 4), "DEA": round(dea_val, 4),
            "pct_chg": round(pct_chg_val, 2),
        }

    except Exception:
        return None


# ═══════════════════════════════════════════════════════════════
# 4. 入库
# ═══════════════════════════════════════════════════════════════

def _sync_stock_basic(db: Session, top_stocks: list[dict]) -> None:
    updated, inserted = 0, 0
    for s in top_stocks:
        ts_code = s["ts_code"]
        existing = db.query(StockBasic).filter(StockBasic.ts_code == ts_code).first()
        if existing:
            existing.symbol = _from_ts_code(ts_code)
            existing.name = s.get("name", existing.name)
            existing.industry = s.get("industry", existing.industry)
            existing.updated_at = datetime.utcnow()
            updated += 1
        else:
            db.add(StockBasic(
                ts_code=ts_code, symbol=_from_ts_code(ts_code),
                name=s.get("name", ""), industry=s.get("industry", ""),
            ))
            inserted += 1
    db.commit()
    logger.info(f"[DB] StockBasic: +{inserted} ~{updated}")


def _save_signals(db: Session, signals: list[dict], trade_date: str) -> None:
    dt = _to_date(trade_date)
    if dt is None: return
    deleted = db.query(SignalPool).delete(synchronize_session="fetch")
    logger.info(f"[DB] 清空旧信号: {deleted} 条")
    db.flush()
    for sig in signals:
        db.add(SignalPool(
            ts_code=sig["ts_code"], trade_date=dt,
            strategy_name="散户交易助手",
            signal_score=1 if sig.get("action") == "BUY" else 0,
            action=sig.get("action", "WATCH"),
            reason=sig.get("reason", ""),
            reference_price=sig.get("reference_price"),
            create_time=datetime.utcnow(),
        ))
    db.commit()
    logger.info(f"[DB] 写入 {len(signals)} 条信号")
