import os
from dotenv import load_dotenv

# 加载环境变量（override=True 强制覆盖已存在的环境变量）
load_dotenv(override=True)

# DeepSeek API配置
DEEPSEEK_API_KEY = os.getenv("DEEPSEEK_API_KEY", "sk-e89dd94453f34c7ca917cffae4428d0c")
DEEPSEEK_BASE_URL = os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com/v1")

# 默认AI模型名称（支持任何OpenAI兼容的模型）
DEFAULT_MODEL_NAME = os.getenv("DEFAULT_MODEL_NAME", "deepseek-v4-pro")

# 其他配置
TUSHARE_TOKEN = os.getenv("TUSHARE_TOKEN", "4aa46fcc537ea5f31f12bde3e426c17fe01e99db8aa662c48aece399")

# 股票数据源配置
DEFAULT_PERIOD = "1y"  # 默认获取1年数据
DEFAULT_INTERVAL = "1d"  # 默认日线数据

# MiniQMT量化交易配置
MINIQMT_CONFIG = {
    'enabled': os.getenv("MINIQMT_ENABLED", "false").lower() == "true",
    'account_id': os.getenv("MINIQMT_ACCOUNT_ID", ""),
    'host': os.getenv("MINIQMT_HOST", "127.0.0.1"),
    'port': int(os.getenv("MINIQMT_PORT", "58610")),
}

# TDX股票数据API配置项目地址github.com/oficcejo/tdx-api
TDX_CONFIG = {
    'enabled': os.getenv("TDX_ENABLED", "false").lower() == "true",
    'base_url': os.getenv("TDX_BASE_URL", "http://192.168.1.222:8181"),
}


# 掘金量化(GoldMine)数据源配置
GM_CONFIG = {
    'enabled': os.getenv("GM_ENABLED", "false").lower() == "true",
    'token': os.getenv("GM_TOKEN", ""),
    'base_url': os.getenv('GM_BASE_URL', ''),
    'grpc_addr': os.getenv('GM_GRPC_ADDR', ''),
}
