"""
数据源管理器
实现akshare和tushare的自动切换机制
"""

import os
import pandas as pd
from datetime import datetime, timedelta
from dotenv import load_dotenv
import time
from typing import Any, Dict, Optional, Tuple
import json
import random
import subprocess

# 加载环境变量
load_dotenv()


class DataSourceManager:
    """数据源管理器 - 实现akshare与tushare自动切换"""
    
    def __init__(self):
        # tushare token 来源优先级：环境变量 > config.py 默认值
        self.tushare_token = os.getenv('TUSHARE_TOKEN', '')
        if not self.tushare_token:
            try:
                import config

                self.tushare_token = getattr(config, "TUSHARE_TOKEN", "") or ""
            except Exception:
                self.tushare_token = ""

        # 统一写回环境变量，保证其他模块读取一致
        if self.tushare_token and not os.getenv('TUSHARE_TOKEN'):
            os.environ['TUSHARE_TOKEN'] = self.tushare_token
        self.tushare_available = False
        self.tushare_api = None

        # tushare 调用频控 & 缓存（避免免费版/低权限接口频率超限）
        self._ts_last_call_ts: Dict[str, float] = {}
        self._ts_cache: Dict[Tuple[str, Tuple[Tuple[str, Any], ...]], Tuple[float, Any]] = {}

        # 当触发频控需要等待时，用于通知上层(UI)展示提示
        # callback signature: (api_name: str, wait_seconds: float, resume_at_ts: float, reason: str) -> None
        self.wait_callback = None

        # 东财接口：requests 在部分环境会被直接断链；优先使用 curl_cffi(=libcurl) 或系统 curl
        self._eastmoney_session = None
        try:
            from curl_cffi import requests as curl_requests  # type: ignore

            self._eastmoney_session = curl_requests
        except Exception:
            self._eastmoney_session = None

        # 初始化 tushare
        if self.tushare_token:
            try:
                import tushare as ts

                ts.set_token(self.tushare_token)
                self.tushare_api = ts.pro_api()
                self.tushare_available = True
                print("[OK] Tushare数据源初始化成功")
            except Exception as e:
                print(f"[WARN] Tushare数据源初始化失败: {e}")
                self.tushare_available = False
        else:
            print("[INFO] 未配置Tushare Token，将仅使用Akshare数据源")

        # 掘金量化(GoldMine)数据源
        self.gm_available = False
        self.gm_connector = None
        try:
            import config as cfg
            gm_cfg = getattr(cfg, 'GM_CONFIG', {})
            if gm_cfg.get('enabled') and gm_cfg.get('token'):
                from datasource.gm_data_source import GmDirectConnector
                self.gm_connector = GmDirectConnector(
                    token=gm_cfg['token'],
                    grpc_addr=gm_cfg.get('grpc_addr', '')
                )
                self.gm_available = self.gm_connector.available
                if self.gm_available:
                    print("GM GoldMine data source ready")
        except Exception as e:
            print(f"GM init failed: {e}")
            self.gm_available = False


    def eastmoney_get_json(self, url: str, params: Dict[str, Any], headers: Optional[Dict[str, str]] = None,
                           timeout: int = 15, impersonate: str = "chrome110") -> Dict[str, Any]:
        """访问东方财富接口并返回 JSON。

        背景：你已经验证 curl 能 200，但 python requests/urllib3 会被对端直接断开。
        因此这里优先走 libcurl（curl_cffi），否则退化到 subprocess 调系统 curl。
        """
        headers = headers or {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.0.0 Safari/537.36",
            "Accept": "application/json,text/plain,*/*",
        }

        # 先尝试 curl_cffi（libcurl）
        if self._eastmoney_session is not None:
            try:
                # curl_cffi 会走 libcurl，TLS/JA3 指纹更接近 curl/浏览器
                r = self._eastmoney_session.get(
                    url,
                    params=params,
                    headers=headers,
                    timeout=timeout,
                    impersonate=impersonate,
                )
                r.raise_for_status()
                return r.json()
            except Exception:
                # 某些东财子域会对特定指纹直接断链，失败时回退到系统 curl
                pass

        # 兜底：系统 curl
        cmd = [
            "curl",
            "-sS",
            "--compressed",
            "--max-time",
            str(timeout),
        ]
        for k, v in headers.items():
            cmd.extend(["-H", f"{k}: {v}"])
        # curl 传参：拼接 query string
        from urllib.parse import urlencode

        full_url = f"{url}?{urlencode(params)}"
        cmd.append(full_url)
        out = subprocess.check_output(cmd)
        return json.loads(out.decode("utf-8", errors="ignore"))

    def eastmoney_fetch_paginated_diff(self, url: str, base_params: Dict[str, Any], timeout: int = 15) -> pd.DataFrame:
        """复刻 akshare.utils.func.fetch_paginated_data，但底层请求改为 curl_cffi/curl。

        返回 DataFrame，含 akshare 同款的 index 字段。
        """
        params = dict(base_params)
        data_json = self.eastmoney_get_json(url, params=params, timeout=timeout)
        if not data_json or not data_json.get("data"):
            return pd.DataFrame()

        diff = data_json["data"].get("diff") or []
        total = data_json["data"].get("total") or len(diff)
        per_page_num = max(1, len(diff))
        total_page = int((total + per_page_num - 1) / per_page_num)

        frames = [pd.DataFrame(diff)]
        for page in range(2, total_page + 1):
            params["pn"] = str(page)
            time.sleep(random.uniform(0.5, 1.5))
            page_json = self.eastmoney_get_json(url, params=params, timeout=timeout)
            page_diff = (page_json.get("data") or {}).get("diff") or []
            frames.append(pd.DataFrame(page_diff))

        temp_df = pd.concat(frames, ignore_index=True)
        if "f3" in temp_df.columns:
            temp_df["f3"] = pd.to_numeric(temp_df["f3"], errors="coerce")
            temp_df.sort_values(by=["f3"], ascending=False, inplace=True, ignore_index=True)
        temp_df.reset_index(inplace=True)
        temp_df["index"] = temp_df["index"].astype(int) + 1
        return temp_df

    def _retry(self, label: str, fn, retries: int = 3, base_sleep: float = 1.0):
        """对网络抖动做简单重试（主要兜底 RemoteDisconnected/ConnectionError）。"""
        last_err = None
        for i in range(retries):
            try:
                return fn()
            except Exception as e:
                last_err = e
                time.sleep(base_sleep * (2 ** i))
        raise last_err
        
        # 初始化tushare
        if self.tushare_token:
            try:
                import tushare as ts
                ts.set_token(self.tushare_token)
                self.tushare_api = ts.pro_api()
                self.tushare_available = True
                print("[OK] Tushare数据源初始化成功")
            except Exception as e:
                print(f"[WARN] Tushare数据源初始化失败: {e}")
                self.tushare_available = False
        else:
            print("[INFO] 未配置Tushare Token，将仅使用Akshare数据源")

    def _tushare_min_interval_sec(self, api_name: str) -> float:
        """tushare 接口最小调用间隔（秒）。

        说明：不同账号权限/接口策略会有差异，这里用保守值避免“频率超限”。
        """
        limits = {
            # 你日志里明确提示：daily_basic 1次/分钟
            "daily_basic": 60.0,
            # 你日志里明确提示：index_daily 1次/小时
            "index_daily": 3600.0,
            # 你日志里提示：stock_basic 1次/小时
            "stock_basic": 3600.0,
            # 常见限制：adj_factor 1次/分钟；部分情况下会更严
            "adj_factor": 60.0,
            # 资金流向
            "moneyflow": 60.0,
        }
        return limits.get(api_name, 0.0)

    @staticmethod
    def _make_cache_key(api_name: str, kwargs: Dict[str, Any]) -> Tuple[str, Tuple[Tuple[str, Any], ...]]:
        # kwargs 需要可 hash；这里尽量把 list/dict 转成 str（足够用于缓存区分）
        items = []
        for k, v in sorted(kwargs.items(), key=lambda x: x[0]):
            if isinstance(v, (list, dict, set, tuple)):
                v = str(v)
            items.append((k, v))
        return api_name, tuple(items)

    def call_tushare(
        self,
        api_name: str,
        *,
        cache_ttl_sec: Optional[float] = None,
        allow_sleep: bool = True,
        **kwargs,
    ):
        """统一封装 tushare 调用：带频控、缓存、以及“频率超限”自动等待重试。

        - cache_ttl_sec: 缓存有效期（秒）。适合 index_daily 这种 1小时/次 的接口。
        """
        if not self.tushare_available or self.tushare_api is None:
            return None

        cache_key = self._make_cache_key(api_name, kwargs)
        now = time.time()

        if cache_ttl_sec is not None:
            hit = self._ts_cache.get(cache_key)
            if hit is not None:
                cached_at, cached_val = hit
                if now - cached_at <= cache_ttl_sec:
                    return cached_val

        # 频控：不足间隔则 sleep（在交互式/批量场景可能不希望阻塞，allow_sleep=False 时直接返回 None）
        min_interval = self._tushare_min_interval_sec(api_name)
        last = self._ts_last_call_ts.get(api_name)
        if last is not None and min_interval > 0:
            wait = min_interval - (now - last)
            if wait > 0:
                if not allow_sleep:
                    # 不允许阻塞时：优先返回“过期缓存”（如果存在），否则返回 None
                    stale = self._ts_cache.get(cache_key)
                    return stale[1] if stale is not None else None

                resume_at = time.time() + wait
                if callable(self.wait_callback):
                    try:
                        self.wait_callback(api_name, float(wait), float(resume_at), "min_interval")
                    except Exception:
                        pass
                time.sleep(wait)

        func = getattr(self.tushare_api, api_name, None)
        if func is None:
            raise AttributeError(f"tushare_api 不存在接口: {api_name}")

        # 最多重试 1 次（主要用于“频率超限”场景）
        for attempt in range(2):
            try:
                result = func(**kwargs)
                self._ts_last_call_ts[api_name] = time.time()
                if cache_ttl_sec is not None:
                    self._ts_cache[cache_key] = (time.time(), result)
                return result
            except Exception as e:
                msg = str(e)
                # tushare 返回的“频率超限”属于业务异常，自动等待后重试一次
                if attempt == 0 and ("频率超限" in msg or "rate" in msg.lower()):
                    if not allow_sleep:
                        stale = self._ts_cache.get(cache_key)
                        return stale[1] if stale is not None else None
                    # 等待一个最小间隔，尽量覆盖限制
                    sleep_sec = max(min_interval, 60.0)

                    resume_at = time.time() + sleep_sec
                    if callable(self.wait_callback):
                        try:
                            self.wait_callback(api_name, float(sleep_sec), float(resume_at), "rate_limit")
                        except Exception:
                            pass
                    time.sleep(sleep_sec)
                    continue
                raise

        # 成功返回前，清理等待提示
        if callable(self.wait_callback):
            try:
                self.wait_callback(api_name, 0.0, time.time(), "resume")
            except Exception:
                pass
    
    def get_stock_hist_data(self, symbol, start_date=None, end_date=None, adjust='qfq'):
        """
        获取股票历史数据（优先akshare，失败时使用tushare）
        
        Args:
            symbol: 股票代码（6位数字）
            start_date: 开始日期（格式：'20240101'或'2024-01-01'）
            end_date: 结束日期
            adjust: 复权类型（'qfq'前复权, 'hfq'后复权, ''不复权）
            
        Returns:
            DataFrame: 包含日期、开盘、收盘、最高、最低、成交量等列
        """
        # 标准化日期格式
        if start_date:
            start_date = start_date.replace('-', '')
        if end_date:
            end_date = end_date.replace('-', '')
        else:
            end_date = datetime.now().strftime('%Y%m%d')
        
        # GM日期格式 (YYYY-MM-DD HH:MM:SS)
        if start_date:
            _ds = start_date.replace("-", "")[:8]
        else:
            _ds = (datetime.now() - timedelta(days=30)).strftime("%Y%m%d")
        gm_start = f"{_ds[:4]}-{_ds[4:6]}-{_ds[6:8]} 09:30:00"
        if end_date:
            _de = end_date.replace("-", "")[:8]
        else:
            _de = datetime.now().strftime("%Y%m%d")
        gm_end = f"{_de[:4]}-{_de[4:6]}-{_de[6:8]} 16:00:00"

        # 1) 优先使用掘金量化 GM
        if getattr(self, "gm_available", False) and self.gm_connector is not None:
            try:
                df_gm = self.gm_connector.get_history_bars(
                    symbol=symbol, frequency="1d",
                    start_time=gm_start, end_time=gm_end, adjust=adjust,
                )
                if df_gm is not None and not df_gm.empty:
                    print(f"[GoldMine] 获取 {symbol} 成功, {len(df_gm)}条")
                    return df_gm
            except Exception as e:
                print(f"[GoldMine] {symbol} 失败: {e}")

        # 2) 备用 akshare
        # 优先使用akshare
        try:
            import akshare as ak
            print(f"[Akshare] 正在获取 {symbol} 的历史数据...")
            
            df = self._retry(
                "ak.stock_zh_a_hist",
                lambda: ak.stock_zh_a_hist(
                    symbol=symbol,
                    period="daily",
                    start_date=start_date,
                    end_date=end_date,
                    adjust=adjust,
                ),
            )
            
            if df is not None and not df.empty:
                # 标准化列名
                df = df.rename(columns={
                    '日期': 'date',
                    '开盘': 'open',
                    '收盘': 'close',
                    '最高': 'high',
                    '最低': 'low',
                    '成交量': 'volume',
                    '成交额': 'amount',
                    '振幅': 'amplitude',
                    '涨跌幅': 'pct_change',
                    '涨跌额': 'change',
                    '换手率': 'turnover'
                })
                df['date'] = pd.to_datetime(df['date'])
                print(f"[Akshare] [OK] 成功获取 {len(df)} 条数据")
                return df
        except Exception as e:
            print(f"[Akshare] [FAIL] 获取失败: {e}")

            # 备用：直接调用东财 K 线接口（push2his），绕过 python requests 被断链问题
            try:
                print(f"[Eastmoney] 正在获取 {symbol} 的历史数据（备用直连）...")
                market_code = 1 if str(symbol).startswith("6") else 0
                adjust_dict = {'qfq': '1', 'hfq': '2', '': '0', None: '0'}
                adj_code = adjust_dict.get(adjust, '1')
                url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
                params = {
                    "fields1": "f1,f2,f3,f4,f5,f6",
                    "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f116",
                    "ut": "7eea3edcaed734bea9cbfc24409ed989",
                    "klt": "101",  # daily
                    "fqt": adj_code,
                    "secid": f"{market_code}.{symbol}",
                    "beg": start_date or "19700101",
                    "end": end_date or datetime.now().strftime('%Y%m%d'),
                }
                j = self.eastmoney_get_json(url, params=params, timeout=15)
                klines = ((j.get("data") or {}).get("klines")) or []
                if klines:
                    temp_df = pd.DataFrame([item.split(",") for item in klines])
                    temp_df.columns = [
                        "date",
                        "open",
                        "close",
                        "high",
                        "low",
                        "volume",
                        "amount",
                        "amplitude",
                        "pct_change",
                        "change",
                        "turnover",
                        "_",
                    ]
                    temp_df["date"] = pd.to_datetime(temp_df["date"], errors="coerce")
                    for c in ["open","close","high","low","volume","amount","amplitude","pct_change","change","turnover"]:
                        if c in temp_df.columns:
                            temp_df[c] = pd.to_numeric(temp_df[c], errors="coerce")
                    temp_df = temp_df.drop(columns=["_"], errors="ignore")
                    print(f"[Eastmoney] [OK] 成功获取 {len(temp_df)} 条数据")
                    return temp_df
            except Exception as ee:
                print(f"[Eastmoney] [FAIL] 获取失败: {ee}")
        
        # akshare失败，尝试tushare
        if self.tushare_available:
            try:
                print(f"[Tushare] 正在获取 {symbol} 的历史数据（备用数据源）...")
                
                # 转换股票代码格式（添加市场后缀）
                ts_code = self._convert_to_ts_code(symbol)

                # 说明：ts.pro_bar(adj=...) 会在内部调用 adj_factor，且不走我们的频控封装，
                # 在你当前账号/环境下会疯狂触发 "adj_factor 频率超限"。
                # 因此这里改为：
                # 1) 先用 pro.daily 拉不复权行情（稳定、不会隐式调用 adj_factor）
                # 2) 如需要 qfq/hfq，再显式调用 adj_factor（走 call_tushare，带等待提示/缓存）

                daily_df = self.call_tushare(
                    "daily",
                    ts_code=ts_code,
                    start_date=start_date,
                    end_date=end_date,
                    fields="ts_code,trade_date,open,high,low,close,vol,amount",
                    cache_ttl_sec=3600,
                    allow_sleep=True,
                )

                if daily_df is None or daily_df.empty:
                    return None

                df = daily_df.copy()

                # 标准化列名和数据格式
                df = df.rename(columns={
                    'trade_date': 'date',
                    'vol': 'volume',
                    'amount': 'amount'
                })
                df['date'] = pd.to_datetime(df['date'])
                df = df.sort_values('date')
                # 转换成交量单位（手->股）
                df['volume'] = df['volume'] * 100
                # 转换成交额单位（千元->元）
                df['amount'] = df['amount'] * 1000

                if adjust in ("qfq", "hfq"):
                    adj_df = self.call_tushare(
                        "adj_factor",
                        ts_code=ts_code,
                        start_date=start_date,
                        end_date=end_date,
                        fields="ts_code,trade_date,adj_factor",
                        cache_ttl_sec=24 * 3600,
                        allow_sleep=True,
                    )
                    if adj_df is not None and not adj_df.empty:
                        adj_df = adj_df.rename(columns={'trade_date': 'date'})
                        adj_df['date'] = pd.to_datetime(adj_df['date'])
                        adj_df = adj_df.sort_values('date')
                        df = df.merge(adj_df[['date', 'adj_factor']], on='date', how='left')

                        # 计算复权因子基准
                        # 前复权：以最后一个因子为基准；后复权：以第一个因子为基准
                        if adjust == 'qfq':
                            base = df['adj_factor'].iloc[-1]
                        else:
                            base = df['adj_factor'].iloc[0]

                        if pd.notna(base) and base != 0:
                            factor = df['adj_factor'] / base
                            for col in ['open', 'high', 'low', 'close']:
                                if col in df.columns:
                                    df[col] = df[col] * factor
                        df = df.drop(columns=['adj_factor'], errors='ignore')
                
                print(f"[Tushare] [OK] 成功获取 {len(df)} 条数据")
                return df
            except Exception as e:
                print(f"[Tushare] [FAIL] 获取失败: {e}")
        
        # 两个数据源都失败
        print("[FAIL] 所有数据源均获取失败")
        return None
    
    def get_stock_basic_info(self, symbol):
        """
        获取股票基本信息（优先akshare，失败时使用tushare）
        
        Args:
            symbol: 股票代码
            
        Returns:
            dict: 股票基本信息
        """
        info = {
            "symbol": symbol,
            "name": "未知",
            "industry": "未知",
            "market": "未知"
        }
        
        # 优先使用akshare
        try:
            import akshare as ak
            print(f"[Akshare] 正在获取 {symbol} 的基本信息...")
            
            stock_info = self._retry(
                "ak.stock_individual_info_em",
                lambda: ak.stock_individual_info_em(symbol=symbol),
            )
            if stock_info is not None and not stock_info.empty:
                for _, row in stock_info.iterrows():
                    key = row['item']
                    value = row['value']
                    
                    if key == '股票简称':
                        info['name'] = value
                    elif key == '所处行业':
                        info['industry'] = value
                    elif key == '上市时间':
                        info['list_date'] = value
                    elif key == '总市值':
                        info['market_cap'] = value
                    elif key == '流通市值':
                        info['circulating_market_cap'] = value
                
                print(f"[Akshare] [OK] 成功获取基本信息")
                return info
        except Exception as e:
            print(f"[Akshare] [FAIL] 获取失败: {e}")
        
        # akshare失败，尝试tushare
        if self.tushare_available:
            try:
                print(f"[Tushare] 正在获取 {symbol} 的基本信息（备用数据源）...")
                
                ts_code = self._convert_to_ts_code(symbol)
                # stock_basic 频率可能极低（你日志里 1次/小时），这里必须：缓存 + 可等待
                df = self.call_tushare(
                    "stock_basic",
                    ts_code=ts_code,
                    fields='ts_code,name,area,industry,market,list_date',
                    cache_ttl_sec=24 * 3600,
                    allow_sleep=True,
                )
                
                if df is not None and not df.empty:
                    info['name'] = df.iloc[0]['name']
                    info['industry'] = df.iloc[0]['industry']
                    info['market'] = df.iloc[0]['market']
                    info['list_date'] = df.iloc[0]['list_date']
                    
                    print(f"[Tushare] [OK] 成功获取基本信息")
                    return info
            except Exception as e:
                print(f"[Tushare] [FAIL] 获取失败: {e}")
        
        return info
    
    def get_realtime_quotes(self, symbol):
        """
        获取实时行情数据（优先akshare，失败时使用tushare）
        
        Args:
            symbol: 股票代码
            
        Returns:
            dict: 实时行情数据
        """
        quotes = {}
        
        # 优先使用akshare
        try:
            import akshare as ak
            print(f"[Akshare] 正在获取 {symbol} 的实时行情...")
            
            df = self._retry("ak.stock_zh_a_spot_em", lambda: ak.stock_zh_a_spot_em())
            stock_df = df[df['代码'] == symbol]
            
            if not stock_df.empty:
                row = stock_df.iloc[0]
                quotes = {
                    'symbol': symbol,
                    'name': row['名称'],
                    'price': row['最新价'],
                    'change_percent': row['涨跌幅'],
                    'change': row['涨跌额'],
                    'volume': row['成交量'],
                    'amount': row['成交额'],
                    'high': row['最高'],
                    'low': row['最低'],
                    'open': row['今开'],
                    'pre_close': row['昨收']
                }
                print(f"[Akshare] [OK] 成功获取实时行情")
                return quotes
        except Exception as e:
            print(f"[Akshare] [FAIL] 获取失败: {e}")
        
        # akshare失败，尝试tushare
        if self.tushare_available:
            try:
                print(f"[Tushare] 正在获取 {symbol} 的实时行情（备用数据源）...")
                
                ts_code = self._convert_to_ts_code(symbol)
                df = self.tushare_api.daily(
                    ts_code=ts_code,
                    start_date=datetime.now().strftime('%Y%m%d'),
                    end_date=datetime.now().strftime('%Y%m%d')
                )
                
                if df is not None and not df.empty:
                    row = df.iloc[0]
                    quotes = {
                        'symbol': symbol,
                        'price': row['close'],
                        'change_percent': row['pct_chg'],
                        'volume': row['vol'] * 100,
                        'amount': row['amount'] * 1000,
                        'high': row['high'],
                        'low': row['low'],
                        'open': row['open'],
                        'pre_close': row['pre_close']
                    }
                    print(f"[Tushare] [OK] 成功获取实时行情")
                    return quotes
            except Exception as e:
                print(f"[Tushare] [FAIL] 获取失败: {e}")
        
        return quotes
    
    def get_financial_data(self, symbol, report_type='income'):
        """
        获取财务数据（优先akshare，失败时使用tushare）
        
        Args:
            symbol: 股票代码
            report_type: 报表类型（'income'利润表, 'balance'资产负债表, 'cashflow'现金流量表）
            
        Returns:
            DataFrame: 财务数据
        """
        # 优先使用akshare
        try:
            import akshare as ak
            print(f"[Akshare] 正在获取 {symbol} 的财务数据...")
            
            if report_type == 'income':
                df = ak.stock_financial_report_sina(stock=symbol, symbol="利润表")
            elif report_type == 'balance':
                df = ak.stock_financial_report_sina(stock=symbol, symbol="资产负债表")
            elif report_type == 'cashflow':
                df = ak.stock_financial_report_sina(stock=symbol, symbol="现金流量表")
            else:
                df = None
            
            if df is not None and not df.empty:
                print(f"[Akshare] [OK] 成功获取财务数据")
                return df
        except Exception as e:
            print(f"[Akshare] [FAIL] 获取失败: {e}")
        
        # akshare失败，尝试tushare
        if self.tushare_available:
            try:
                print(f"[Tushare] 正在获取 {symbol} 的财务数据（备用数据源）...")
                
                ts_code = self._convert_to_ts_code(symbol)
                
                if report_type == 'income':
                    df = self.tushare_api.income(ts_code=ts_code)
                elif report_type == 'balance':
                    df = self.tushare_api.balancesheet(ts_code=ts_code)
                elif report_type == 'cashflow':
                    df = self.tushare_api.cashflow(ts_code=ts_code)
                else:
                    df = None
                
                if df is not None and not df.empty:
                    print(f"[Tushare] [OK] 成功获取财务数据")
                    return df
            except Exception as e:
                print(f"[Tushare] [FAIL] 获取失败: {e}")
        
        return None
    
    def _convert_to_ts_code(self, symbol):
        """
        将6位股票代码转换为tushare格式（带市场后缀）
        
        Args:
            symbol: 6位股票代码
            
        Returns:
            str: tushare格式代码（如：000001.SZ）
        """
        if not symbol or len(symbol) != 6:
            return symbol
        
        # 根据代码判断市场
        if symbol.startswith('6'):
            # 上海主板
            return f"{symbol}.SH"
        elif symbol.startswith('0') or symbol.startswith('3'):
            # 深圳主板和创业板
            return f"{symbol}.SZ"
        elif symbol.startswith('8') or symbol.startswith('4'):
            # 北交所
            return f"{symbol}.BJ"
        else:
            # 默认深圳
            return f"{symbol}.SZ"
    
    def _convert_from_ts_code(self, ts_code):
        """
        将tushare格式代码转换为6位代码
        
        Args:
            ts_code: tushare格式代码（如：000001.SZ）
            
        Returns:
            str: 6位股票代码
        """
        if '.' in ts_code:
            return ts_code.split('.')[0]
        return ts_code


# 全局数据源管理器实例
data_source_manager = DataSourceManager()



