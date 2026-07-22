"""
应用核心配置
通过 python-dotenv 加载 .env 文件中的环境变量
"""

import os
from dotenv import load_dotenv

# 加载项目根目录下的 .env 文件
load_dotenv(os.path.join(os.path.dirname(__file__), "..", "..", ".env"))


class Settings:
    """全局配置（开发阶段使用类属性，后续可迁移至 pydantic-settings）"""

    PROJECT_NAME: str = "Quant Screener"
    VERSION: str = "0.1.0"
    DEBUG: bool = os.getenv("DEBUG", "true").lower() == "true"

    # 数据库
    DATABASE_URL: str = os.getenv("DATABASE_URL", "sqlite:///./quant.db")

    # 服务
    HOST: str = os.getenv("HOST", "0.0.0.0")
    PORT: int = int(os.getenv("PORT", "8000"))

    # Tushare
    TUSHARE_TOKEN: str = os.getenv("TUSHARE_TOKEN", "")


settings = Settings()
