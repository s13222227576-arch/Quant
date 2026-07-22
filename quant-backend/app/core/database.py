"""
数据库引擎与会话管理
SQLAlchemy + SQLite (MVP 使用同步模式，求稳)
"""

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, DeclarativeBase

from app.core.config import settings

# SQLite 引擎（check_same_thread=False 允许多线程访问）
engine = create_engine(
    settings.DATABASE_URL,
    echo=settings.DEBUG,
    connect_args={"check_same_thread": False},
)

# 会话工厂
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class Base(DeclarativeBase):
    """ORM 基类"""
    pass


def get_db():
    """
    FastAPI 依赖注入：每个请求获取独立数据库会话
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db():
    """初始化数据库表（MVP 阶段直接建表，后续迁移到 Alembic）"""
    Base.metadata.create_all(bind=engine)
