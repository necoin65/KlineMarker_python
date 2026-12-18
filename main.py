#!/usr/bin/env python3
"""
Binance K-line proxy — Python 3.11 版
与 Go 版本逻辑、配置文件、接口完全一致。
依赖: pip install fastapi uvicorn httpx
"""

import asyncio
import ipaddress
import json
import logging
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Optional
import os
import sys

import httpx
import uvicorn
from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, RedirectResponse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("binance_kline")

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

BASE_DIR = os.path.dirname(os.path.abspath(sys.argv[0]))
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")

with open(CONFIG_PATH, "r", encoding="utf-8") as f:
    cfg = json.load(f)

LISTEN_PORT = cfg.get("listen_port", 8080)
BINANCE_API = cfg.get("binance_api", "https://api.binance.com").rstrip("/")
MAX_REQUESTS_PER_MINUTE = cfg.get("max_requests_per_minute", 30)
ENABLE_WHITELIST = cfg.get("enable_whitelist", False)
WHITELIST_IPS = set(cfg.get("whitelist_ips", []))
DEFAULT_INTERVAL = cfg.get("default_interval") or "1m"
DEFAULT_LIMIT = cfg.get("default_limit") or 50
CLEANUP_INTERVAL = cfg.get("cleanup_interval_seconds") or 60

# ---------------------------------------------------------------------------
# 限流器
# ---------------------------------------------------------------------------

class RateLimiter:
    def __init__(self):
        self._requests: dict[str, deque] = defaultdict(deque)

    def allow(self, ip: str, max_per_minute: int) -> bool:
        now = time.monotonic()
        window = 60.0
        q = self._requests[ip]
        while q and now - q[0] > window:
            q.popleft()
        if len(q) >= max_per_minute:
            return False
        q.append(now)
        return True

    def cleanup(self):
        now = time.monotonic()
        window = 60.0
        to_delete = []
        for ip, q in self._requests.items():
            while q and now - q[0] > window:
                q.popleft()
            if not q:
                to_delete.append(ip)
        for ip in to_delete:
            del self._requests[ip]

limiter = RateLimiter()

# ---------------------------------------------------------------------------
# 工具函数
# ---------------------------------------------------------------------------

def get_real_ip(request: Request) -> str:
    client_host = request.client.host if request.client else "0.0.0.0"
    try:
        ip = ipaddress.ip_address(client_host)
        if not ip.is_loopback:
            return client_host
    except ValueError:
        pass

    xff = request.headers.get("x-forwarded-for")
    if xff:
        first = xff.split(",")[0].strip()
        try:
            ipaddress.ip_address(first)
            return first
        except ValueError:
            pass

    real = request.headers.get("x-real-ip")
    if real:
        real = real.strip()
        try:
            ipaddress.ip_address(real)
            return real
        except ValueError:
            pass

    return client_host

def to_clean_string(v) -> str:
    if isinstance(v, bool):
        return str(v).lower()
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        if v.is_integer():
            return str(int(v))
        return f"{v:.0f}"
    if isinstance(v, str):
        return v
    return str(v)

def convert_to_marker(open_s: str, close_s: str) -> str:
    try:
        o = float(open_s)
        c = float(close_s)
    except ValueError:
        return "F"
    diff = c - o
    if abs(diff) < 1e-8:
        return "F"
    return "U" if diff > 0 else "D"

# ---------------------------------------------------------------------------
# 后台清理任务
# ---------------------------------------------------------------------------

async def cleanup_task():
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL)
        limiter.cleanup()

# ---------------------------------------------------------------------------
# FastAPI
# ---------------------------------------------------------------------------

app = FastAPI(title="Binance Kline Proxy")

@app.on_event("startup")
async def on_startup():
    asyncio.create_task(cleanup_task())
    example = f"http://127.0.0.1:{LISTEN_PORT}/kline?symbol=BTCUSDT&interval=15m&limit=100"
    logger.info("Listening on http://0.0.0.0:%s", LISTEN_PORT)
    logger.info("Default interval=%s, limit=%s", DEFAULT_INTERVAL, DEFAULT_LIMIT)
    logger.info("Whitelist enabled: %s, max/min: %s", ENABLE_WHITELIST, MAX_REQUESTS_PER_MINUTE)
    logger.info("Cleanup interval: %ss", CLEANUP_INTERVAL)
    logger.info("示例访问: %s", example)

@app.get("/")
async def root():
    return RedirectResponse(url="/kline")

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/kline")
async def kline(
        request: Request,
        symbol: Optional[str] = Query(None),
        interval: Optional[str] = Query(None),
        limit: Optional[int] = Query(None),
        startTime: Optional[str] = Query(None),
        endTime: Optional[str] = Query(None),
):
    ip = get_real_ip(request)

    if ENABLE_WHITELIST and ip not in WHITELIST_IPS:
        logger.warning("IP %s not in whitelist", ip)
        return JSONResponse(status_code=403, content={"error": "forbidden"})

    if not limiter.allow(ip, MAX_REQUESTS_PER_MINUTE):
        logger.warning("Rate limit exceeded for IP %s", ip)
        return JSONResponse(status_code=429, content={"error": "too many requests"})

    if not symbol:
        return JSONResponse(status_code=400, content={"error": "symbol required"})

    symbol = symbol.upper()
    interval = interval or DEFAULT_INTERVAL
    limit = limit if limit is not None else DEFAULT_LIMIT
    if limit > 1000:
        limit = 1000

    url = f"{BINANCE_API}/api/v3/uiKlines?symbol={symbol}&interval={interval}&limit={limit}"
    if startTime:
        url += f"&startTime={startTime}"
    if endTime:
        url += f"&endTime={endTime}"

    logger.info("Fetching: %s", url)

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(url)
    except Exception as e:
        logger.error("binance request failed: %s", e)
        return JSONResponse(status_code=502, content={"error": "bad gateway"})

    if resp.status_code != 200:
        body = resp.text[:200] if resp.text else ""
        logger.error("binance non-200 status=%s body=%s", resp.status_code, body)
        return JSONResponse(status_code=502, content={"error": "bad gateway"})

    content = resp.content
    if len(content) > 4 << 20:
        logger.error("binance response exceeded 4MiB limit")
        return JSONResponse(status_code=502, content={"error": "bad gateway"})

    try:
        raw = resp.json()
    except Exception as e:
        logger.error("invalid json from binance: %s", e)
        return JSONResponse(status_code=502, content={"error": "bad gateway"})

    if not isinstance(raw, list):
        return JSONResponse(status_code=502, content={"error": "bad gateway"})

    data_list = []
    markers = []

    for item in raw:
        if not isinstance(item, list) or len(item) < 12:
            continue

        open_time = to_clean_string(item[0])
        open_ = to_clean_string(item[1])
        high = to_clean_string(item[2])
        low = to_clean_string(item[3])
        close = to_clean_string(item[4])
        amo = to_clean_string(item[5])
        close_time = to_clean_string(item[6])
        amo_price = to_clean_string(item[7])
        amo_num = to_clean_string(item[8])
        amo_buy = to_clean_string(item[9])
        amo_buy_price = to_clean_string(item[10])
        unknown = to_clean_string(item[11])

        date_str = open_time
        data_time = ""
        try:
            ts = int(open_time)
            dt = datetime.fromtimestamp(ts / 1000.0, tz=timezone.utc)
            data_time = dt.strftime("%Y-%m-%d %H:%M:%S")
            date_str = dt.strftime("%Y%m%d%H%M%S")
        except (ValueError, OSError):
            pass

        marker = convert_to_marker(open_, close)
        markers.append(marker)

        data_list.append({
            "date_str": date_str,
            "open": open_,
            "close": close,
            "high": high,
            "low": low,
            "amo": amo,
            "data_time": data_time,
            "open_time": open_time,
            "close_time": close_time,
            "amo_price": amo_price,
            "amo_num": amo_num,
            "amo_buy": amo_buy,
            "amo_buy_price": amo_buy_price,
            "unknown": unknown,
            "marker": marker,
        })

    return {
        "symbol": symbol,
        "interval": interval,
        "limit": limit,
        "count": len(data_list),
        "markers": "".join(markers),
        "legend": "U=Up (Bullish), D=Down (Bearish), F=Flat",
        "data": data_list,
    }

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=LISTEN_PORT,
        log_level="info",
        access_log=True,
    )