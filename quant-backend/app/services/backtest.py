"""
单票策略回测引擎
策略：量价齐升 B/S 状态机（与 K 线图信号完全一致）
"""

import logging
from datetime import date, timedelta
from dataclasses import dataclass, field

import baostock as bs
import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

INITIAL_CAPITAL = 100_000.0
LOOKBACK_YEARS = 2
MA_PERIOD = 10
VOL_MA_PERIOD = 5
VOL_RATIO = 1.2


@dataclass
class BacktestResult:
    symbol: str
    name: str = ""
    metrics: dict = field(default_factory=dict)
    equity_curve: list[dict] = field(default_factory=list)
    trades: list[dict] = field(default_factory=list)


def run_backtest(raw_symbol: str) -> BacktestResult:
    symbol = raw_symbol.strip()
    if "." in symbol:
        symbol = symbol.split(".")[0]

    bs_code = _to_bs_code(symbol)

    df = _fetch(bs_code, symbol)
    if df.empty:
        raise ValueError(f"无数据: {symbol}")

    df = _compute_indicators(df)
    df, trades = _simulate(df)
    metrics = _compute_metrics(df, trades)

    equity_curve = [
        {"date": str(r["trade_date"]), "total_assets": round(float(r["equity"]), 2)}
        for _, r in df.iterrows()
    ]

    return BacktestResult(symbol=symbol, metrics=metrics, equity_curve=equity_curve, trades=trades)


def _to_bs_code(s: str) -> str:
    s = s.strip()
    return f"sz.{s}" if s.startswith(("0", "3")) else f"sh.{s}"


def _fetch(bs_code: str, symbol: str) -> pd.DataFrame:
    ed = date.today().strftime("%Y-%m-%d")
    sd = (date.today() - timedelta(days=LOOKBACK_YEARS * 400)).strftime("%Y-%m-%d")

    lg = bs.login()
    if lg.error_code != "0":
        raise RuntimeError(f"baostock 登录失败: {lg.error_msg}")
    try:
        rs = bs.query_history_k_data_plus(
            bs_code, "date,open,high,low,close,volume",
            start_date=sd, end_date=ed, frequency="d", adjustflag="2",
        )
        if rs.error_code != "0":
            raise RuntimeError(f"查询失败: {rs.error_msg}")
        rows = []
        while rs.next():
            rows.append(rs.get_row_data())
        if not rows:
            raise RuntimeError(f"无数据")
    finally:
        bs.logout()

    df = pd.DataFrame(rows, columns=rs.fields)
    df.rename(columns={"date": "trade_date", "volume": "vol"}, inplace=True)
    df["trade_date"] = pd.to_datetime(df["trade_date"], errors="coerce").apply(
        lambda x: x.date() if pd.notna(x) else None
    )
    for col in ["open", "high", "low", "close", "vol"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["close"]).sort_values("trade_date").reset_index(drop=True)
    logger.info(f"[回测] {symbol}: {len(df)} 条数据")
    return df


def _compute_indicators(df: pd.DataFrame) -> pd.DataFrame:
    close = df["close"].astype(float)
    vol = df["vol"].astype(float)
    df["MA10"] = close.rolling(window=MA_PERIOD).mean()
    df["MA_Vol_5"] = vol.rolling(window=VOL_MA_PERIOD).mean()
    return df


def _simulate(df: pd.DataFrame) -> tuple[pd.DataFrame, list[dict]]:
    """
    B/S 状态机模拟：
    - 空仓 + (close>MA10 & vol>1.2*MA_Vol_5) → B 买入信号
    - 持仓 + close<MA10 → S 卖出信号
    执行：信号当日收盘触发，次日开盘执行
    """
    # ── 生成信号 ──
    is_holding = False
    signals = {}  # date_index -> 'B' | 'S'

    for idx, row in df.iterrows():
        if pd.isna(row["MA10"]) or pd.isna(row["MA_Vol_5"]):
            continue
        c = float(row["close"])
        m = float(row["MA10"])
        v = float(row["vol"])
        vm = float(row["MA_Vol_5"])

        if not is_holding:
            if c > m and v > VOL_RATIO * vm:
                is_holding = True
                signals[idx] = "B"
        else:
            if c < m:
                is_holding = False
                signals[idx] = "S"

    # ── 模拟执行（次日开盘价成交）──
    capital = INITIAL_CAPITAL
    position = 0       # 持仓股数
    cash = INITIAL_CAPITAL
    equity_list = []
    trades = []

    entry_date = None
    entry_price = 0.0

    for idx, row in df.iterrows():
        if idx in signals:
            sig = signals[idx]
            # 次日开盘执行（取下一行开盘价，若已是最后一行则忽略）
            next_idx = idx + 1  # DataFrame 的整数索引
            # 找到下一个有效行
            next_rows = df.loc[df.index > idx]
            if next_rows.empty:
                continue
            next_row = next_rows.iloc[0]
            exec_price = float(next_row["open"])

            if sig == "B" and position == 0:
                position = cash / exec_price
                cash = 0.0
                entry_date = next_row["trade_date"]
                entry_price = exec_price
            elif sig == "S" and position > 0:
                cash = position * exec_price
                pnl_pct = (exec_price - entry_price) / entry_price * 100
                trades.append({
                    "entry_date": str(entry_date),
                    "entry_price": round(entry_price, 2),
                    "exit_date": str(next_row["trade_date"]),
                    "exit_price": round(exec_price, 2),
                    "pnl_pct": round(pnl_pct, 2),
                    "win": pnl_pct > 0,
                })
                position = 0
                entry_date = None
                entry_price = 0.0

        # 当日权益
        total = cash + position * float(row["close"])
        equity_list.append(total)

    df["equity"] = equity_list

    # 强制平仓
    if position > 0:
        last_close = float(df.iloc[-1]["close"])
        cash = position * last_close
        pnl_pct = (last_close - entry_price) / entry_price * 100
        trades.append({
            "entry_date": str(entry_date),
            "entry_price": round(entry_price, 2),
            "exit_date": str(df.iloc[-1]["trade_date"]),
            "exit_price": round(last_close, 2),
            "pnl_pct": round(pnl_pct, 2),
            "win": pnl_pct > 0,
            "forced_close": True,
        })
        position = 0
        df["equity"].iloc[-1] = cash

    return df, trades


def _compute_metrics(df: pd.DataFrame, trades: list[dict]) -> dict:
    final_equity = float(df["equity"].iloc[-1])
    total_return = (final_equity - INITIAL_CAPITAL) / INITIAL_CAPITAL * 100

    cummax = df["equity"].cummax()
    drawdown = (df["equity"] - cummax) / cummax
    max_drawdown = float(drawdown.min()) * 100

    total_trades = len(trades)
    winning_trades = sum(1 for t in trades if t["win"])
    win_rate = (winning_trades / total_trades * 100) if total_trades > 0 else 0.0
    avg_pnl = sum(t["pnl_pct"] for t in trades) / total_trades if total_trades > 0 else 0.0

    return {
        "total_return": round(total_return, 2),
        "max_drawdown": round(max_drawdown, 2),
        "win_rate": round(win_rate, 2),
        "total_trades": total_trades,
        "winning_trades": winning_trades,
        "avg_pnl": round(avg_pnl, 2),
        "final_equity": round(final_equity, 2),
        "initial_capital": INITIAL_CAPITAL,
    }
