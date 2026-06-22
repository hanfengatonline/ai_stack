# -*- coding: utf-8 -*-
"""
???? (GoldMine) ??????

?????????? (127.0.0.1:7001) ???? gRPC ?????????
?? gm.pb protobuf ?? + gRPC ?? K ????

??? gm.csdk.c_sdk (.pyd ??? Python 3.6)??? ctypes ??? gRPC ???

?????
  1. pip install gm grpcio protobuf pandas
  2. ???????????: https://www.myquant.cn/
  3. ? .env ??? GM_TOKEN
"""
from __future__ import print_function, absolute_import

import logging
import os
import re
import socket
from datetime import datetime, timedelta
from typing import Optional, Union

import grpc
import pandas as pd

logger = logging.getLogger(__name__)

# ?? ?? gm.pb protobuf ??
os.environ.setdefault("PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION", "python")
_hpb = None
_hgrpc = None
_PB_AVAILABLE = False

def _ensure_pb():
    global _hpb, _hgrpc, _PB_AVAILABLE
    if _hpb is not None:
        return True
    try:
        from gm.pb import history_pb2 as _hpb_temp
        from gm.pb import history_pb2_grpc as _hgrpc_temp
        _hpb = _hpb_temp
        _hgrpc = _hgrpc_temp
        _PB_AVAILABLE = True
        return True
    except ImportError:
        _PB_AVAILABLE = False
        return False

# ?? ?? ??
DISCOVERY_ADDR = "127.0.0.1:7001"
ADJUST_NONE = 0
ADJUST_PREV = 1
ADJUST_POST = 2

_EXCHANGE_MAP = {
    ("6", "9"): "SHSE",
    ("0", "3", "2"): "SZSE",
    ("4", "8"): "BJSE",
}


def to_gm_code(symbol: Union[str, int]) -> str:
    """A??? ? GM ?? (? 601899 ? SHSE.601899)"""
    s = str(symbol).strip().zfill(6)
    first = s[0]
    for prefixes, exchange in _EXCHANGE_MAP.items():
        if first in prefixes:
            return f"{exchange}.{s}"
    return f"SZSE.{s}"


def _discover_history_addr(token: str, timeout: int = 5) -> Optional[str]:
    """
    ???????????? ds-history-rpc ? gRPC ???

    ?? 127.0.0.1:7001 ? DiscoveryService.GetServices?
    ???? protobuf ???? ds-history-rpc ? IP:Port?
    """
    if not _terminal_running():
        logger.warning("GM ????? (127.0.0.1:7001)")
        return None

    try:
        channel = grpc.insecure_channel(DISCOVERY_ADDR, options=[
            ("grpc.max_send_message_length", 128 * 1024 * 1024),
            ("grpc.max_receive_message_length", 128 * 1024 * 1024),
            ("grpc.connect_timeout_ms", timeout * 1000),
        ])
        grpc.channel_ready_future(channel).result(timeout=timeout)

        # ?? DiscoveryService.GetServices?????????
        resp = channel.unary_unary(
            "/discovery.api.DiscoveryService/GetServices",
            request_serializer=lambda x: x,
            response_deserializer=lambda x: x,
        )(b"", timeout=timeout, metadata=[
            ("authorization", f"bearer {token}"),
        ])

        channel.close()

        # ? protobuf ?????? ds-history-rpc ??
        # ??: \x0eds-history-rpc...primary"\r<IP>*\x04<Port>
        marker = b"\n\x0eds-history-rpc\x12"
        idx = resp.find(marker)
        if idx < 0:
            logger.warning("\u672a\u627e\u5230 ds-history-rpc gRPC \u670d\u52a1")
            return None
        after = resp[idx + len(marker):]
        ip_match = re.search(rb"(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})", after)
        if not ip_match:
            logger.warning("\u672a\u627e\u5230 ds-history-rpc \u7684 IP \u5730\u5740")
            return None
        ip = ip_match.group(1).decode()
        after_ip = after[ip_match.end():]
        star_idx = after_ip.find(b"*")
        if star_idx >= 0 and len(after_ip) > star_idx + 6:
            port = int(after_ip[star_idx + 2:star_idx + 6].decode())
            addr = f"{ip}:{port}"
            logger.info("\u53d1\u73b0 ds-history-rpc: %s", addr)
            return addr
        logger.warning("\u672a\u627e\u5230 ds-history-rpc \u7684\u7aef\u53e3\u53f7")
        return None

        # ?? ds-history-rpc ??? IP ???
        idx = text.find("ds-history-rpc")
        if idx < 0:
            logger.warning("??? ds-history-rpc ??")
            return None

        # ? ds-history-rpc ??? IP:Port
        after_svc = text[idx + 14:]  # skip past service name
        ip_match = re.search(r'(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})', after_svc)
        if not ip_match:
            logger.warning("??? ds-history-rpc ? IP ??")
            return None

        ip = ip_match.group(1)
        
        # ? IP ?????? (??: *\x04<4????>)
        after_ip = after_svc[ip_match.end():]
        port_match = re.search(r'\*.\x04(\d{3,5})', after_ip)
        if port_match:
            port = int(port_match.group(1))
            addr = f"{ip}:{port}"
            logger.info("?? ds-history-rpc: %s", addr)
            return addr

        logger.warning("??? ds-history-rpc ????")
        return None

    except Exception as e:
        logger.warning("????????: %s", e)
        return None


def _terminal_running() -> bool:
    """???? GM ??????"""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(0.5)
        result = s.connect_ex(("127.0.0.1", 7001))
        s.close()
        return result == 0
    except Exception:
        return False


class GmDirectConnector:
    """
    ?????????

    ???????????????? gRPC ????? K ????
    """

    FREQ_MAP = {
        "1d": "1d", "d": "1d", "daily": "1d",
        "1h": "1h", "60m": "1h",
        "30m": "30m", "15m": "15m", "5m": "5m",
        "1m": "1m",
        "1w": "1w", "weekly": "1w",
        "1M": "1M", "monthly": "1M",
    }
    ADJUST_MAP = {
        "qfq": ADJUST_PREV, "hfq": ADJUST_POST,
        "": ADJUST_NONE, None: ADJUST_NONE,
    }

    def __init__(self, token: str = "",
                 grpc_addr: str = "",
                 connect_timeout: int = 5):
        """
        Args:
            token: ???? API Token
            grpc_addr: gRPC ???? (host:port)????????
            connect_timeout: ???????
        """
        self.token = token
        self.grpc_addr = grpc_addr
        self.connect_timeout = connect_timeout

        self._channel = None
        self._stub = None
        self._available = False
        self._error = ""

        if not _ensure_pb():
            self._error = "gm.pb ???????: pip install gm grpcio protobuf"
            return

        self._init()

    def _init(self):
        # ????
        if self.grpc_addr:
            self._connect_grpc(self.grpc_addr)
            if self._available:
                return

        # ??????
        addr = _discover_history_addr(self.token, self.connect_timeout)
        if addr:
            self._connect_grpc(addr)
            if self._available:
                logger.info("GM ?????: %s", addr)
                return

        if not self._error:
            self._error = (
                "?????????????\n"
                "???:\n"
                "  1. ????????????: https://www.myquant.cn/\n"
                "  2. ? .env ??????? GM_TOKEN\n"
                "  3. ?? config.py ??? GM_GRPC_ADDR ????"
            )

    def _connect_grpc(self, addr: str):
        try:
            ch = grpc.insecure_channel(addr, options=[
                ("grpc.max_send_message_length", 128 * 1024 * 1024),
                ("grpc.max_receive_message_length", 128 * 1024 * 1024),
                ("grpc.connect_timeout_ms", self.connect_timeout * 1000),
            ])
            grpc.channel_ready_future(ch).result(timeout=self.connect_timeout)
            self._channel = ch
            self._stub = _hgrpc.HistoryServiceStub(ch) if _hgrpc else None
            self._available = True
            self._error = ""
        except Exception as e:
            self._error = f"gRPC ???? ({addr}): {e}"

    @property
    def available(self) -> bool:
        return self._available

    @property
    def error(self) -> str:
        return self._error

    def get_history_bars(self, symbol, frequency="1d",
                         start_time=None, end_time=None,
                         fields=None, adjust="qfq",
                         df=True):
        """????K???"""
        if not self._available:
            logger.error("GM ??????: %s", self._error)
            return None
        if not self._stub:
            return None

        gm_sym = symbol if "." in str(symbol) else to_gm_code(symbol)
        freq = self.FREQ_MAP.get(frequency.lower(), frequency)
        adj = self.ADJUST_MAP.get(adjust, ADJUST_NONE)

        now = datetime.now()
        if not end_time:
            end_time = now.strftime("%Y-%m-%d 16:00:00")
        if not start_time:
            start = now - timedelta(days=30)
            start_time = start.strftime("%Y-%m-%d 09:30:00")
        if not fields:
            fields = "open,close,high,low,volume,amount,bob"

        req = _hpb.GetHistoryBarsReq()
        for k, v in [("symbols", gm_sym), ("frequency", freq),
                     ("start_time", start_time), ("end_time", end_time),
                     ("fields", fields), ("adjust", adj)]:
            if hasattr(req, k) and v is not None:
                setattr(req, k, v)

        try:
            resp = self._stub.GetHistoryBars(
                req,
                metadata=[
                    ("authorization", f"bearer {self.token}"),
                    ("sdk-lang", "python"),
                    ("sdk-version", "3.0.114"),
                ],
                timeout=30,
            )
            return self._parse_bars(resp, df)
        except grpc.RpcError as e:
            logger.error("gRPC ???? [%s]: %s", e.code(), e.details())
            return None
        except Exception as e:
            logger.error("GM ????: %s", e)
            return None

    def _parse_bars(self, resp, df=True):
        if not resp or not resp.data:
            return None
        rows = []
        for bar in resp.data:
            ts = bar.bob.ToDatetime() if bar.bob and bar.bob.seconds > 0 else None
            rows.append({
                "symbol": bar.symbol,
                "date": ts,
                "open": bar.open,
                "high": bar.high,
                "low": bar.low,
                "close": bar.close,
                "volume": bar.volume,
                "amount": bar.amount,
                "pre_close": bar.pre_close,
            })
        if not rows:
            return None
        result = pd.DataFrame(rows)
        if "date" in result.columns:
            result["date"] = pd.to_datetime(result["date"])
            result = result.sort_values("date").reset_index(drop=True)
        return result if df else result.to_dict("records")

    def close(self):
        if self._channel:
            self._channel.close()
        self._channel = None
        self._stub = None
        self._available = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


GmConnector = GmDirectConnector
__all__ = ["GmDirectConnector", "GmConnector", "to_gm_code"]
