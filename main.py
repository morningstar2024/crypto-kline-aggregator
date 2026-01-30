"""行情聚合服务 (Kline Aggregator)
支持多个交易所的USDT永续合约K线数据
架构: FastAPI + CCXT
"""

from fastapi import FastAPI, HTTPException, Query, BackgroundTasks, Security, Depends
from fastapi.security.api_key import APIKeyHeader, APIKeyQuery
from fastapi.middleware.cors import CORSMiddleware
import ccxt.async_support as ccxt
import csv
import asyncio
import logging
import os
import time
import secrets
import configparser
import psutil
from typing import Dict, Any, Optional, List
from datetime import datetime, timedelta
from functools import partial
from dotenv import load_dotenv
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

# 加载环境变量
load_dotenv()

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("crypto-kline-aggregator")

# 全局配置
CONFIG_FILE = os.getenv("CONFIG_FILE", "config.conf")
DATA_DIR = os.path.expanduser("~/crypto-kline-aggregator-data")
REQUEST_TIMEOUT_MS = 30000
MAX_RETRIES = 3
RETRY_DELAY = 1.0
CONCURRENCY = 10

_token_cache = set()
_config_mtime = 0
_last_check_time = 0
CHECK_INTERVAL = 5.0
START_TIME = time.time()

def load_config():
    """加载配置文件 (INI格式)"""
    global _token_cache, _config_mtime, _last_check_time, DATA_DIR
    global REQUEST_TIMEOUT_MS, MAX_RETRIES, RETRY_DELAY, CONCURRENCY
    
    now = time.time()
    if now - _last_check_time < CHECK_INTERVAL and _token_cache:
        return

    _last_check_time = now
    
    # 1. 自动生成默认配置 (如果文件不存在)
    if not os.path.exists(CONFIG_FILE):
        try:
            # 这些是生成默认配置文件的模板值
            token = secrets.token_urlsafe(32)
            config = configparser.ConfigParser()
            config['System'] = {
                'data_dir': os.path.expanduser('~/crypto-kline-aggregator-data'),
                'log_level': 'INFO'
            }
            config['Exchange'] = {
                'request_timeout_ms': '30000',
                'max_retries': '3',
                'retry_delay': '1.0',
                'concurrency': '10'
            }
            config['Tokens'] = {
                'default_user': token
            }
            with open(CONFIG_FILE, 'w') as f:
                config.write(f)
            try:
                os.chmod(CONFIG_FILE, 0o600)
            except Exception:
                pass
            logger.warning(f"⚠️ Generated default config: {CONFIG_FILE}")
            logger.info(f"👉 Default Token has been generated in {CONFIG_FILE}. Please check the file.")
        except Exception as e:
            logger.error(f"❌ Failed to create config: {e}")
            if not _token_cache:
                _token_cache.add(secrets.token_urlsafe(32))
            return

    # 2. 检查更新
    try:
        mtime = os.path.getmtime(CONFIG_FILE)
        if mtime > _config_mtime:
            config = configparser.ConfigParser()
            config.read(CONFIG_FILE)
            
            # 更新 System 配置
            if 'System' in config:
                DATA_DIR = os.path.expanduser(config['System'].get('data_dir', os.path.expanduser('~/crypto-kline-aggregator-data')))
                
                # 尝试设置日志级别 (简单处理)
                level_name = config['System'].get('log_level', 'INFO').upper()
                logging.getLogger().setLevel(getattr(logging, level_name, logging.INFO))
            
            # 更新 Exchange 配置
            if 'Exchange' in config:
                REQUEST_TIMEOUT_MS = int(config['Exchange'].get('request_timeout_ms', 30000))
                MAX_RETRIES = int(config['Exchange'].get('max_retries', 3))
                RETRY_DELAY = float(config['Exchange'].get('retry_delay', 1.0))
                CONCURRENCY = int(config['Exchange'].get('concurrency', 10))

            # 更新 Tokens
            new_tokens = set()
            if 'Tokens' in config:
                for key in config['Tokens']:
                    token = config['Tokens'][key]
                    if token:
                        new_tokens.add(token)
            
            # 环境变量补充
            env_tokens = os.getenv("ACCESS_TOKENS")
            if env_tokens:
                for t in env_tokens.split(','):
                    if t.strip():
                        new_tokens.add(t.strip())

            _token_cache = new_tokens
            _config_mtime = mtime
            logger.info(f"♻️ Reloaded config. Tokens: {len(_token_cache)}, DataDir: {DATA_DIR}")
            
    except Exception as e:
        logger.error(f"❌ Failed to load config: {e}")

# 初始化
load_config()

api_key_header = APIKeyHeader(name="X-API-KEY", auto_error=False)
api_key_query = APIKeyQuery(name="token", auto_error=False)

async def verify_api_key(
    header_key: str = Security(api_key_header),
    query_key: str = Security(api_key_query)
):
    """验证 API Key"""
    load_config() # 触发热更新检查
    
    if header_key in _token_cache:
        return header_key
    if query_key in _token_cache:
        return query_key
        
    raise HTTPException(status_code=403, detail="Invalid credentials")

# 常量定义 (DATA_DIR 现已动态化)
MAX_HISTORY_LIMIT = 1000
DEFAULT_AGG_LIMIT = 10   # 聚合接口默认返回条数
MAX_AGG_LIMIT_ALL = 100  # 全量查询最大返回条数
MAX_AGG_LIMIT_SPECIFIC = 1000 # 指定币种查询最大返回条数
MAX_SYMBOLS_PER_REQUEST = 50 # 指定查询最大币种数量

# 数据结构定义
@dataclass
class ExchangeSyncStatus:
    last_sync_time: int = 0  # 毫秒时间戳
    target_candle_time: int = 0 # 目标K线OpenTime
    total_symbols: int = 0
    synced_count: int = 0
    failed_count: int = 0
    failed_symbols: List[str] = field(default_factory=list)
    is_syncing: bool = False
    is_first_run: bool = True

# 全局内存缓存
# Exchange -> Symbol -> List[OHLCV]
market_data_cache: Dict[str, Dict[str, List[list]]] = {}
# Exchange -> Status
sync_status_cache: Dict[str, ExchangeSyncStatus] = {}

# 交易所配置
# 纯行情数据API，使用公共接口，无需API Key
EXCHANGES_CONFIG = {
    'binance': {
        'ccxt_id': 'binanceusdm',
    },
    'okx': {
        'ccxt_id': 'okx',
    },
    'bitget': {
        'ccxt_id': 'bitget',
    },
    'gate': {
        'ccxt_id': 'gateio',
    }
}

# 全局交易所实例
exchange_instances: Dict[str, ccxt.Exchange] = {}

def ensure_data_dir(exchange_name: str):
    """确保数据目录存在"""
    path = os.path.join(DATA_DIR, exchange_name)
    # 如果存在同名文件，先删除
    if os.path.isfile(path):
        os.remove(path)
    if not os.path.exists(path):
        os.makedirs(path)
    return path

def save_to_disk_sync(exchange_name: str, symbol: str, data: List[list]):
    """同步写入文件 (运行在 Executor 中)"""
    if not data:
        return
    
    # 文件名处理: BTC/USDT -> BTC-USDT_15m.csv
    safe_symbol = symbol.replace('/', '-')
    if ':' in safe_symbol: 
        safe_symbol = safe_symbol.split(':')[0]
        
    dir_path = ensure_data_dir(exchange_name)
    file_path = os.path.join(dir_path, f"{safe_symbol}_15m.csv")
    
    try:
        # 原子写入: 先写临时文件，再重命名
        tmp_path = f"{file_path}.tmp"
        with open(tmp_path, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(['timestamp', 'open', 'high', 'low', 'close', 'volume'])
            writer.writerows(data)
            f.flush()
            os.fsync(f.fileno()) # 确保写入磁盘
        
        os.replace(tmp_path, file_path) # 原子操作
    except Exception as e:
        logger.error(f"Failed to save {symbol} to disk: {e}")
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except:
                pass

async def save_to_disk_async(exchange_name: str, symbol: str, data: List[list]):
    """异步文件写入 - Fire and forget，不阻塞主流程"""
    asyncio.create_task(_save_to_disk_task(exchange_name, symbol, data))

async def _save_to_disk_task(exchange_name: str, symbol: str, data: List[list]):
    """实际执行文件写入的任务"""
    loop = asyncio.get_running_loop()
    try:
        await loop.run_in_executor(None, partial(save_to_disk_sync, exchange_name, symbol, data))
    except Exception as e:
        logger.error(f"Failed to save {symbol} to disk: {e}")

# 保留旧函数名用于兼容
async def save_to_disk(exchange_name: str, symbol: str, data: List[list]):
    """同步写入文件 - 已弃用，使用 save_to_disk_async"""
    return await save_to_disk_async(exchange_name, symbol, data)

def load_from_disk_sync(exchange_name: str, symbol: str) -> List[list]:
    """同步读取文件 (运行在 Executor 中)"""
    safe_symbol = symbol.replace('/', '-')
    if ':' in safe_symbol:
        safe_symbol = safe_symbol.split(':')[0]
        
    file_path = os.path.join(DATA_DIR, exchange_name, f"{safe_symbol}_15m.csv")
    if not os.path.exists(file_path):
        return []
        
    data = []
    try:
        with open(file_path, 'r') as f:
            reader = csv.reader(f)
            next(reader) # Skip header
            for row in reader:
                if row:
                    data.append([
                        int(row[0]), 
                        float(row[1]), float(row[2]), float(row[3]), float(row[4]), 
                        float(row[5])
                    ])
        return data
    except Exception as e:
        logger.error(f"Failed to load {symbol}: {e}")
        return []

async def load_from_disk(exchange_name: str, symbol: str) -> List[list]:
    """异步包装器：将文件读取操作移交到线程池"""
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, partial(load_from_disk_sync, exchange_name, symbol))

# 注意: 已移除 merge_ohlcv 函数，改用全量更新策略


async def load_cache_from_disk(exchange_name: str) -> int:
    """启动时从磁盘加载缓存到内存（快速恢复，API立可用）"""
    dir_path = os.path.join(DATA_DIR, exchange_name)
    if not os.path.exists(dir_path):
        return 0

    loaded_count = 0
    start = time.time()
    cache = {}  # 临时缓存，加载完成后一次性赋值

    try:
        # 遍历所有 CSV 文件
        for filename in os.listdir(dir_path):
            if not filename.endswith('_15m.csv'):
                continue

            # 从文件名解析 symbol: BTC-USDT_15m.csv -> BTC/USDT:USDT
            symbol_part = filename.replace('_15m.csv', '')
            # 恢复原始 symbol 格式
            symbol = symbol_part.replace('-', '/') + ':USDT'

            data = await load_from_disk(exchange_name, symbol)
            if data:
                cache[symbol] = data
                loaded_count += 1

        # 将加载的数据写入全局缓存
        market_data_cache[exchange_name] = cache

        elapsed = time.time() - start
        logger.info(f"📂 [{exchange_name}] Loaded {loaded_count} symbols from disk in {elapsed:.3f}s")

    except Exception as e:
        logger.error(f"❌ [{exchange_name}] Failed to load from disk: {e}")
        market_data_cache[exchange_name] = {}

    return loaded_count


async def init_exchange(name: str) -> ccxt.Exchange:
    """初始化单个交易所"""
    config = EXCHANGES_CONFIG[name]
    options = {
        'enableRateLimit': True,
        'timeout': REQUEST_TIMEOUT_MS,
        'options': {'defaultType': 'swap'},
    }

    exchange_class = getattr(ccxt, config['ccxt_id'])
    exchange = exchange_class(options)

    exchange_instances[name] = exchange
    sync_status_cache[name] = ExchangeSyncStatus()
    market_data_cache[name] = {}

    # 启动时从文件加载缓存（快速恢复，API立即可用）
    # 后台 Worker 会立即刷新获取最新数据
    logger.info(f"🔌 [{name}] Exchange initialized, loading cache from disk...")
    loaded = await load_cache_from_disk(name)
    if loaded > 0:
        logger.info(f"✅ [{name}] Cache loaded: {loaded} symbols ready for API")
    else:
        logger.info(f"ℹ️ [{name}] No cached data found, will fetch from exchange")

    return exchange

async def fetch_symbol_ohlcv(exchange: ccxt.Exchange, symbol: str, timeframe: str, limit: int, semaphore: asyncio.Semaphore) -> tuple:
    """拉取单个币种K线 (带重试)"""
    async with semaphore:
        for attempt in range(MAX_RETRIES):
            try:
                # 显式指定 limit
                ohlcv = await exchange.fetch_ohlcv(symbol, timeframe, limit=limit)
                return symbol, ohlcv, None
            except Exception as e:
                if attempt == MAX_RETRIES - 1:
                    return symbol, None, str(e)
                await asyncio.sleep(RETRY_DELAY * (attempt + 1)) 
    return symbol, None, "Unknown error"

async def background_sync_worker(exchange_name: str):
    """后台同步任务 (15分钟周期)"""
    logger.info(f"🚀 [{exchange_name}] Background worker started")
    exchange = exchange_instances[exchange_name]
    status = sync_status_cache[exchange_name]
    
    while True:
        try:
            # 0. 计算下一个15分钟节点
            now = datetime.now()
            # 下一个整点15分: 0, 15, 30, 45
            next_minute = (now.minute // 15 + 1) * 15
            if next_minute == 60:
                target_time = (now + timedelta(hours=1)).replace(minute=0, second=10, microsecond=0)
            else:
                target_time = now.replace(minute=next_minute, second=10, microsecond=0)
            
            # 如果目标时间太近(比如刚启动)，直接开始，否则等待
            wait_seconds = (target_time - now).total_seconds()
            
            # 首次启动不等待，直接运行
            if status.is_first_run:
                logger.info(f"⚡️ [{exchange_name}] First run, starting immediately...")
            elif wait_seconds > 0:
                logger.info(f"💤 [{exchange_name}] Sleeping {wait_seconds:.1f}s until next 15m mark ({target_time.strftime('%H:%M:%S')})...")
                await asyncio.sleep(wait_seconds)
            
            start_time = time.time()
            status.is_syncing = True
            
            # Ensure markets are loaded
            if not exchange.markets:
                try:
                    logger.info(f"🔄 [{exchange_name}] Markets empty, attempting to load...")
                    await exchange.load_markets()
                except Exception as e:
                    logger.error(f"❌ [{exchange_name}] Failed to reload markets: {e}")
                    status.is_syncing = False
                    await asyncio.sleep(60)
                    continue

            # 1. 筛选 USDT 永续合约（跳过已下架的币种）
            symbols = [
                code for code, market in exchange.markets.items()
                if market.get('quote') == 'USDT' and market.get('swap') and market.get('active', True)
            ]

            # 清理已下架或不符合条件的 Symbol 缓存
            current_cache_keys = list(market_data_cache[exchange_name].keys())
            active_symbols_set = set(symbols)
            for cached_symbol in current_cache_keys:
                if cached_symbol not in active_symbols_set:
                    del market_data_cache[exchange_name][cached_symbol]
                    logger.info(f"🧹 [{exchange_name}] Removed inactive symbol from cache: {cached_symbol}")

            status.total_symbols = len(symbols)

            # 2. 重新加载配置（支持热更新并发数等参数）
            load_config()

            # 3. 固定获取 1000 条（全量更新，不做增量）
            limit = MAX_HISTORY_LIMIT  # 1000 条

            # 使用当前配置的并发数
            semaphore = asyncio.Semaphore(CONCURRENCY)
            logger.info(f"🔄 [{exchange_name}] Starting sync for {len(symbols)} symbols. Limit={limit}, Concurrency={CONCURRENCY}")

            # 4. 并发拉取
            tasks = [fetch_symbol_ohlcv(exchange, s, '15m', limit, semaphore) for s in symbols]
            results = await asyncio.gather(*tasks)

            # 5. 处理结果 - 全量更新内存，异步写入文件
            synced_count = 0
            failed_symbols = []

            for symbol, ohlcv, error in results:
                if ohlcv:
                    # 全量更新内存（不做增量合并，直接覆盖）
                    if len(ohlcv) > MAX_HISTORY_LIMIT:
                        ohlcv = ohlcv[-MAX_HISTORY_LIMIT:]
                    market_data_cache[exchange_name][symbol] = ohlcv

                    # 异步写入文件（不阻塞主流程）
                    await save_to_disk_async(exchange_name, symbol, ohlcv)

                    synced_count += 1
                else:
                    failed_symbols.append(symbol)

            # 6. 原子更新状态（确保 API 读取到一致的状态）
            status.synced_count = synced_count
            status.failed_count = len(failed_symbols)
            status.failed_symbols = failed_symbols
            status.last_sync_time = int(time.time() * 1000)
            status.target_candle_time = status.last_sync_time - (status.last_sync_time % (15 * 60 * 1000))
            status.is_syncing = False
            status.is_first_run = False

            duration = time.time() - start_time
            logger.info(f"✅ [{exchange_name}] Sync done in {duration:.2f}s. Success: {synced_count}/{len(symbols)}")
            
        except Exception as e:
            logger.error(f"❌ [{exchange_name}] Worker crashed: {e}")
            status.is_syncing = False # 确保状态复位
            await asyncio.sleep(30) # 出错后短暂停顿

@asynccontextmanager
async def lifespan(app: FastAPI):
    """服务生命周期管理"""
    logger.info("crypto-kline-aggregator starting up...")
    
    # 1. 初始化交易所
    for name in EXCHANGES_CONFIG:
        await init_exchange(name)
        
    # 2. 启动后台任务
    tasks = []
    for name in EXCHANGES_CONFIG:
        tasks.append(asyncio.create_task(background_sync_worker(name)))
        
    yield
    
    """服务关闭钩子"""
    logger.info("crypto-kline-aggregator shutting down...")
    for task in tasks:
        task.cancel()
    
    for name, exchange in exchange_instances.items():
        await exchange.close()
        logger.info(f"Closed {name} exchange connection")

app = FastAPI(
    title="Crypto Kline Aggregator",
    description="高性能加密货币行情聚合服务",
    version="2.1.0",
    lifespan=lifespan
)

# CORS配置
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/health")
async def health_check():
    """轻量级健康检查 (无需认证)"""
    return {"status": "ok", "uptime_seconds": int(time.time() - START_TIME)}

@app.get("/api/v1/status", dependencies=[Depends(verify_api_key)])
async def get_status(exchange: str = Query(..., description="交易所名称")):
    """获取详细同步状态和系统元数据"""
    if exchange not in sync_status_cache:
        raise HTTPException(status_code=404, detail="Exchange not found or initializing")
    
    status = sync_status_cache[exchange]
    
    # 系统资源监控
    process = psutil.Process(os.getpid())
    mem_info = process.memory_info()
    
    return {
        "exchange": exchange,
        "server_time": int(time.time() * 1000),
        "uptime": str(timedelta(seconds=int(time.time() - START_TIME))),
        "system": {
            "cpu_percent": process.cpu_percent(interval=None),
            "memory_mb": round(mem_info.rss / 1024 / 1024, 2),
            "threads": process.num_threads()
        },
        "cache": {
            "cached_symbols": len(market_data_cache.get(exchange, {})),
            "total_records": sum(len(v) for v in market_data_cache.get(exchange, {}).values())
        },
        "sync_status": status
    }

@app.get("/api/v1/agg/kline", dependencies=[Depends(verify_api_key)])
async def get_agg_kline(
    exchange: str = Query(..., description="交易所名称"),
    symbols: Optional[str] = Query(None, description="逗号分隔的币种列表，为空则返回全部"),
    limit: int = Query(DEFAULT_AGG_LIMIT, description="返回K线数量")
):
    """
    获取聚合K线数据
    - 如果 symbols 为空 (全量): limit 最大 100
    - 如果 symbols 指定 (少量): limit 最大 1000 (限制 symbols 数量 <= 50)
    """
    if exchange not in market_data_cache:
        raise HTTPException(status_code=404, detail="Exchange cache not found")
        
    cache = market_data_cache[exchange]

    def lookup_symbol_key(raw_symbol: str) -> Optional[str]:
        s = (raw_symbol or "").strip()
        if not s:
            return None

        candidates = []
        candidates.append(s)
        candidates.append(s.replace('-', '/'))

        if ':' in s:
            base = s.split(':')[0]
            candidates.append(base)
            candidates.append(base.replace('-', '/'))
            candidates.append(base + ':USDT')
            candidates.append(base.replace('-', '/') + ':USDT')
        else:
            candidates.append(s + ':USDT')
            candidates.append(s.replace('-', '/') + ':USDT')

        for c in candidates:
            if c in cache:
                return c
        return None
    
    # 筛选币种
    target_symbols = []
    is_specific = False
    
    if symbols:
        # 处理 URL 解码可能遗漏的问题，以及分隔符
        raw_symbols = symbols.split(',')
        target_symbols = []
        for s in raw_symbols:
            s = s.strip()
            # 兼容处理: 有些客户端传参可能把 / 编码了，也可能没编码
            # 在 cache 里 key 是 "BTC/USDT" 格式
            if s:
                target_symbols.append(s)
        is_specific = True
    else:
        target_symbols = list(cache.keys())
    
    # 限制校验
    if is_specific:
        if len(target_symbols) > MAX_SYMBOLS_PER_REQUEST:
            raise HTTPException(status_code=400, detail=f"Too many symbols requested. Max: {MAX_SYMBOLS_PER_REQUEST}")
        if limit <= 0 or limit > MAX_AGG_LIMIT_SPECIFIC:
            limit = MAX_AGG_LIMIT_SPECIFIC
    else:
        # 全量模式，严格限制 limit
        if limit <= 0 or limit > MAX_AGG_LIMIT_ALL:
            limit = MAX_AGG_LIMIT_ALL
            
    result = {}
    for symbol in target_symbols:
        matched_key = lookup_symbol_key(symbol)
        if matched_key:
            data = cache[matched_key]
            final_data = data[-limit:] if limit > 0 else data
            result[symbol] = final_data
            
    return {
        "exchange": exchange,
        "timestamp": int(time.time() * 1000),
        "count": len(result),
        "limit_applied": limit,
        "data": result
    }

@app.get("/")
async def root():
    return {
        "service": "Crypto Kline Aggregator",
        "version": "1.0.0",
        "supported_exchanges": list(EXCHANGES_CONFIG.keys()),
        "auth_required": True
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
