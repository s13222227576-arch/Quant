"""
SQLAlchemy 表模型定义
StockBasic / DailyBar / SignalPool / Watchlist
"""

from datetime import date, datetime

from sqlalchemy import String, Float, Date, DateTime, Integer, Index
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class StockBasic(Base):
    __tablename__ = "stock_basic"

    ts_code: Mapped[str] = mapped_column(String(20), primary_key=True)
    symbol: Mapped[str] = mapped_column(String(10))
    name: Mapped[str] = mapped_column(String(50))
    industry: Mapped[str | None] = mapped_column(String(50), default=None)
    list_date: Mapped[date | None] = mapped_column(Date, default=None)
    total_mv: Mapped[float | None] = mapped_column(Float, default=None)
    pe_ttm: Mapped[float | None] = mapped_column(Float, default=None)
    roe: Mapped[float | None] = mapped_column(Float, default=None)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class DailyBar(Base):
    __tablename__ = "daily_bar"
    __table_args__ = (Index("idx_daily_ts_code_date", "ts_code", "trade_date"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    ts_code: Mapped[str] = mapped_column(String(20), index=True)
    trade_date: Mapped[date] = mapped_column(Date, index=True)
    open: Mapped[float | None] = mapped_column(Float, default=None)
    high: Mapped[float | None] = mapped_column(Float, default=None)
    low: Mapped[float | None] = mapped_column(Float, default=None)
    close: Mapped[float | None] = mapped_column(Float, default=None)
    vol: Mapped[float | None] = mapped_column(Float, default=None)
    amount: Mapped[float | None] = mapped_column(Float, default=None)


class SignalPool(Base):
    __tablename__ = "signal_pool"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    ts_code: Mapped[str] = mapped_column(String(20), index=True)
    trade_date: Mapped[date] = mapped_column(Date, index=True)
    strategy_name: Mapped[str] = mapped_column(String(50), default="FA_TA")
    signal_score: Mapped[float | None] = mapped_column(Float, default=None)
    action: Mapped[str | None] = mapped_column(String(10), default=None, comment="BUY / WATCH")
    reason: Mapped[str | None] = mapped_column(String(100), default=None, comment="推荐理由")
    reference_price: Mapped[float | None] = mapped_column(Float, default=None, comment="建议参考价")
    create_time: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)


class Watchlist(Base):
    __tablename__ = "watchlist"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol: Mapped[str] = mapped_column(String(10), unique=True, index=True)
    create_time: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
