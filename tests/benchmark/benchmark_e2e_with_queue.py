"""
End-to-End Benchmark Tool with Write Queue
测试完整流程: API 获取 → 内存更新 → 写入队列 → 后台写入

使用 asyncio.Queue 实现写入队列，控制并发写入数量
"""
import asyncio
import ccxt.async_support as ccxt
import time
import argparse
import logging
import aiofiles
import os
from datetime import datetime
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("e2e_benchmark_queue")

EXCHANGES_CONFIG = {
    'binance': {'ccxt_id': 'binanceusdm'},
    'okx': {'ccxt_id': 'okx'},
    'bitget': {'ccxt_id': 'bitget'},
    'gate': {'ccxt_id': 'gateio'}
}

# 全局内存缓存
memory_cache = {}
cache_lock = asyncio.Lock()

# 写入队列
write_queue = asyncio.Queue()

# 统计数据
stats = {
    'fetch_times': [],
    'memory_update_times': [],
    'file_write_times': [],
    'queue_wait_times': [],
    'total_symbols': 0,
    'total_success': 0,
    'total_failed': 0,
    'total_429': 0,
    'writes_queued': 0,
    'writes_completed': 0,
}


async def update_memory_cache(exchange_name: str, symbol: str, ohlcv: list):
    """更新内存缓存 - 第一步，必须快速"""
    start = time.time()

    async with cache_lock:
        if exchange_name not in memory_cache:
            memory_cache[exchange_name] = {}

        current_data = memory_cache[exchange_name].get(symbol, [])

        if not current_data:
            memory_cache[exchange_name][symbol] = ohlcv
        else:
            data_map = {candle[0]: candle for candle in current_data}
            for candle in ohlcv:
                data_map[candle[0]] = candle
            merged = sorted(data_map.values(), key=lambda x: x[0])
            if len(merged) > 1000:
                merged = merged[-1000:]
            memory_cache[exchange_name][symbol] = merged

    elapsed = time.time() - start
    stats['memory_update_times'].append(elapsed)
    return elapsed


async def write_to_disk(exchange_name: str, symbol: str, ohlcv: list, data_dir: str):
    """写入文件"""
    start = time.time()

    exchange_dir = Path(data_dir) / exchange_name
    exchange_dir.mkdir(parents=True, exist_ok=True)

    filename = symbol.replace('/', '_') + '.csv'
    filepath = exchange_dir / filename

    try:
        async with aiofiles.open(filepath, 'w') as f:
            await f.write('timestamp,open,high,low,close,volume\n')
            for candle in ohlcv:
                await f.write(f'{candle[0]},{candle[1]},{candle[2]},{candle[3]},{candle[4]},{candle[5]}\n')

        elapsed = time.time() - start
        stats['file_write_times'].append(elapsed)
        stats['writes_completed'] += 1
        return True, elapsed
    except Exception as e:
        elapsed = time.time() - start
        logger.error(f"Failed to write {filepath}: {e}")
        return False, elapsed


async def write_queue_worker(worker_id: int, data_dir: str, stop_event: asyncio.Event):
    """写入队列的工作线程"""
    logger.info(f"📝 Write worker {worker_id} started")

    while not stop_event.is_set():
        try:
            # 设置超时，避免永久阻塞
            item = await asyncio.wait_for(write_queue.get(), timeout=1.0)

            if item is None:  # 毒药消息，退出
                break

            exchange_name, symbol, ohlcv, queued_time = item

            # 记录队列等待时间
            queue_wait = time.time() - queued_time
            stats['queue_wait_times'].append(queue_wait)

            # 写入文件
            success, write_time = await write_to_disk(exchange_name, symbol, ohlcv, data_dir)

            write_queue.task_done()

        except asyncio.TimeoutError:
            continue
        except Exception as e:
            logger.error(f"Worker {worker_id} error: {e}")

    logger.info(f"📝 Write worker {worker_id} stopped")


async def enqueue_write(exchange_name: str, symbol: str, ohlcv: list, data_dir: str):
    """将写入任务加入队列"""
    queued_time = time.time()
    await write_queue.put((exchange_name, symbol, ohlcv, queued_time))
    stats['writes_queued'] += 1


async def process_symbol(exchange, exchange_name: str, symbol: str,
                         semaphore: asyncio.Semaphore, limit: int,
                         data_dir: str):
    """处理单个币种的完整流程"""
    async with semaphore:
        try:
            # 步骤 1: 获取数据
            fetch_start = time.time()
            ohlcv = await exchange.fetch_ohlcv(symbol, '15m', limit=limit)
            fetch_time = time.time() - fetch_start
            stats['fetch_times'].append(fetch_time)

            # 步骤 2: 更新内存缓存 (同步，必须完成)
            await update_memory_cache(exchange_name, symbol, ohlcv)

            # 步骤 3: 加入写入队列 (非阻塞)
            await enqueue_write(exchange_name, symbol, ohlcv, data_dir)

            return 'success', {
                'symbol': symbol,
                'fetch_time': fetch_time,
                'data_size': len(ohlcv)
            }

        except (ccxt.RateLimitExceeded, ccxt.DDoSProtection) as e:
            stats['total_429'] += 1
            return '429', {'symbol': symbol, 'error': str(e)}
        except Exception as e:
            stats['total_failed'] += 1
            return 'error', {'symbol': symbol, 'error': str(e)}


async def test_exchange(exchange_name: str, exchange_id: str,
                       concurrency: int, limit: int, data_dir: str):
    """测试单个交易所"""
    logger.info(f"\n{'='*70}")
    logger.info(f"Testing {exchange_name} ({exchange_id})")
    logger.info(f"  Concurrency: {concurrency}, K-line limit: {limit}")
    logger.info(f"{'='*70}")

    exchange_class = getattr(ccxt, exchange_id)
    exchange = exchange_class({
        'enableRateLimit': True,
        'options': {'defaultType': 'swap'},
    })

    try:
        await exchange.load_markets()

        symbols = [
            code for code, market in exchange.markets.items()
            if market.get('quote') == 'USDT' and market.get('swap')
        ]

        if not symbols:
            logger.error(f"No USDT perpetual swaps found!")
            return None

        logger.info(f"Found {len(symbols)} USDT perpetual swaps")

        semaphore = asyncio.Semaphore(concurrency)
        exchange_stats = {
            'name': exchange_name,
            'symbols_count': len(symbols),
            'start_time': time.time(),
            'first_memory_update_time': None,
            'all_memory_updated_time': None,
            'success': 0,
            'failed': 0,
            '429': 0,
        }

        completed_count = 0

        async def worker(symbol):
            nonlocal completed_count
            result = await process_symbol(exchange, exchange_name, symbol,
                                         semaphore, limit, data_dir)

            if result[0] == 'success':
                completed_count += 1
                exchange_stats['success'] += 1

                if exchange_stats['first_memory_update_time'] is None:
                    exchange_stats['first_memory_update_time'] = time.time()

                if completed_count >= len(symbols):
                    exchange_stats['all_memory_updated_time'] = time.time()

            elif result[0] == '429':
                exchange_stats['429'] += 1
            else:
                exchange_stats['failed'] += 1

            return result

        logger.info(f"\n--- Starting {len(symbols)} symbol fetch ---")
        fetch_start = time.time()

        tasks = [worker(symbol) for symbol in symbols]
        results = await asyncio.gather(*tasks)

        fetch_duration = time.time() - fetch_start

        time_to_first = (exchange_stats['first_memory_update_time'] - exchange_stats['start_time']
                        if exchange_stats['first_memory_update_time'] else 0)
        time_to_all = (exchange_stats['all_memory_updated_time'] - exchange_stats['start_time']
                      if exchange_stats['all_memory_updated_time'] else 0)

        logger.info(f"\n--- {exchange_name} Results ---")
        logger.info(f"Total symbols:      {len(symbols)}")
        logger.info(f"Success:            {exchange_stats['success']}")
        logger.info(f"Failed:             {exchange_stats['failed']}")
        logger.info(f"429 errors:         {exchange_stats['429']}")
        logger.info(f"Time to first:      {time_to_first:.2f}s")
        logger.info(f"All memory updated: {time_to_all:.2f}s")
        logger.info(f"Total fetch time:   {fetch_duration:.2f}s")

        if stats['fetch_times']:
            avg_fetch = sum(stats['fetch_times']) / len(stats['fetch_times'])
            logger.info(f"Avg fetch time:    {avg_fetch:.3f}s")

        if stats['memory_update_times']:
            avg_memory = sum(stats['memory_update_times']) / len(stats['memory_update_times'])
            logger.info(f"Avg memory update: {avg_memory:.6f}s")

        return {
            'exchange': exchange_name,
            'symbols_count': len(symbols),
            'success': exchange_stats['success'],
            'failed': exchange_stats['failed'],
            '429': exchange_stats['429'],
            'time_to_first': time_to_first,
            'time_to_all': time_to_all,
            'fetch_duration': fetch_duration,
        }

    except Exception as e:
        logger.error(f"Error testing {exchange_name}: {e}")
        return None
    finally:
        await exchange.close()


async def benchmark_all(concurrency_per_exchange: int, limit: int,
                       data_dir: str, write_workers: int = 5):
    """测试所有交易所 - 并发运行，带写入队列"""
    logger.info(f"\n{'='*70}")
    logger.info("E2E BENCHMARK - With Write Queue")
    logger.info(f"{'='*70}")
    logger.info(f"Concurrency per exchange: {concurrency_per_exchange}")
    logger.info(f"Total expected concurrency: {concurrency_per_exchange * len(EXCHANGES_CONFIG)}")
    logger.info(f"K-line limit: {limit}")
    logger.info(f"Data directory: {data_dir}")
    logger.info(f"Write queue workers: {write_workers}")
    logger.info(f"{'='*70}\n")

    overall_start = time.time()

    # 启动写入队列工作线程
    stop_event = asyncio.Event()
    worker_tasks = []
    for i in range(write_workers):
        task = asyncio.create_task(write_queue_worker(i, data_dir, stop_event))
        worker_tasks.append(task)

    # 所有交易所同时运行
    tasks = []
    for exchange_name, config in EXCHANGES_CONFIG.items():
        task = test_exchange(exchange_name, config['ccxt_id'],
                           concurrency_per_exchange, limit, data_dir)
        tasks.append(task)

    # 等待所有交易所完成
    results = await asyncio.gather(*tasks)

    # 等待写入队列清空
    logger.info(f"\n⏳ Waiting for write queue to drain... ({write_queue.qsize()} items remaining)")
    await write_queue.join()

    # 停止工作线程
    stop_event.set()
    for _ in range(write_workers):
        await write_queue.put(None)
    await asyncio.gather(*worker_tasks)

    overall_duration = time.time() - overall_start

    # 汇总报告
    logger.info(f"\n{'='*70}")
    logger.info("SUMMARY - All Exchanges")
    logger.info(f"{'='*70}")
    logger.info(f"{'Exchange':<12} {'Symbols':<10} {'Time All':<12} {'429s':<8} {'Success':<10}")
    logger.info("-" * 70)

    for r in results:
        if r:
            logger.info(f"{r['exchange']:<12} {r['symbols_count']:<10} "
                       f"{r['time_to_all']:<12.2f} {r['429']:<8} "
                       f"{r['success']:<10}")

    logger.info("-" * 70)
    logger.info(f"Overall duration: {overall_duration:.2f}s")

    # 统计信息
    total_symbols = sum(r['symbols_count'] for r in results if r)
    total_success = sum(r['success'] for r in results if r)
    total_429 = sum(r['429'] for r in results if r)

    logger.info(f"\nTotal symbols processed: {total_symbols}")
    logger.info(f"Total success: {total_success}")
    logger.info(f"Total 429 errors: {total_429}")

    logger.info(f"\n📊 Write Queue Stats:")
    logger.info(f"  Writes queued:    {stats['writes_queued']}")
    logger.info(f"  Writes completed: {stats['writes_completed']}")

    if stats['fetch_times']:
        avg_fetch = sum(stats['fetch_times']) / len(stats['fetch_times'])
        max_fetch = max(stats['fetch_times'])
        min_fetch = min(stats['fetch_times'])
        logger.info(f"\n📥 Fetch time stats:")
        logger.info(f"  Avg: {avg_fetch:.3f}s")
        logger.info(f"  Min: {min_fetch:.3f}s")
        logger.info(f"  Max: {max_fetch:.3f}s")

    if stats['memory_update_times']:
        avg_memory = sum(stats['memory_update_times']) / len(stats['memory_update_times'])
        max_memory = max(stats['memory_update_times'])
        logger.info(f"\n🧠 Memory update stats:")
        logger.info(f"  Avg: {avg_memory:.6f}s")
        logger.info(f"  Max: {max_memory:.6f}s")

    if stats['file_write_times']:
        avg_file = sum(stats['file_write_times']) / len(stats['file_write_times'])
        max_file = max(stats['file_write_times'])
        logger.info(f"\n💾 File write stats:")
        logger.info(f"  Avg: {avg_file:.6f}s")
        logger.info(f"  Max: {max_file:.6f}s")

    if stats['queue_wait_times']:
        avg_wait = sum(stats['queue_wait_times']) / len(stats['queue_wait_times'])
        max_wait = max(stats['queue_wait_times'])
        logger.info(f"\n⏳ Queue wait time stats:")
        logger.info(f"  Avg: {avg_wait:.3f}s")
        logger.info(f"  Max: {max_wait:.3f}s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="End-to-End Benchmark with Write Queue")
    parser.add_argument("--concurrency", type=int, default=15,
                       help="Concurrency per exchange (total = 4x this)")
    parser.add_argument("--limit", type=int, default=100,
                       help="K-line data limit per request")
    parser.add_argument("--data-dir", type=str, default="/tmp/crypto_e2e_queue_test",
                       help="Data directory for file writes")
    parser.add_argument("--write-workers", type=int, default=5,
                       help="Number of write queue workers")

    args = parser.parse_args()

    try:
        asyncio.run(benchmark_all(args.concurrency, args.limit,
                                  args.data_dir, args.write_workers))
    except KeyboardInterrupt:
        logger.info("Test interrupted by user")
