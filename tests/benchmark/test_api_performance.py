"""
API Performance Test
测试从内存批量获取所有币种数据的性能
"""
import asyncio
import httpx
import time
import argparse

# 服务器配置
BASE_URL = "http://localhost:8000"
API_KEY = "your-api-key-here"  # 从 config.conf 获取


async def run_batch_api(exchange: str, api_key: str):
    """测试批量获取所有币种的性能"""
    url = f"{BASE_URL}/api/v1/agg/kline"

    params = {
        "exchange": exchange,
        "limit": 10  # 获取最近 10 条
    }

    headers = {
        "X-API-Key": api_key
    }

    async with httpx.AsyncClient() as client:
        # 预热
        await client.get(url, params=params, headers=headers)

        # 测试 10 次
        times = []
        symbol_counts = []

        for i in range(10):
            start = time.time()
            response = await client.get(url, params=params, headers=headers)
            elapsed = time.time() - start

            times.append(elapsed)

            if response.status_code == 200:
                data = response.json()
                symbol_count = len(data.get('data', {}))
                symbol_counts.append(symbol_count)
                print(f"  Run {i+1}: {elapsed*1000:.2f}ms, {symbol_count} symbols")
            else:
                print(f"  Run {i+1}: ERROR {response.status_code}")

        # 统计
        avg_time = sum(times) / len(times)
        min_time = min(times)
        max_time = max(times)

        print(f"\n📊 Statistics for {exchange}:")
        print(f"  Avg: {avg_time*1000:.2f}ms")
        print(f"  Min: {min_time*1000:.2f}ms")
        print(f"  Max: {max_time*1000:.2f}ms")
        print(f"  Symbols: {symbol_counts[0] if symbol_counts else 'N/A'}")


async def run_all_exchanges(api_key: str):
    """测试所有交易所"""
    exchanges = ['binance', 'okx', 'bitget', 'gate']

    for exchange in exchanges:
        print(f"\n{'='*60}")
        print(f"Testing {exchange}")
        print(f"{'='*60}")
        await run_batch_api(exchange, api_key)


async def main():
    global BASE_URL
    parser = argparse.ArgumentParser(description="API Performance Test")
    parser.add_argument("--exchange", type=str, help="Test specific exchange")
    parser.add_argument("--api-key", type=str, required=True, help="API Key")
    parser.add_argument("--url", type=str, default=BASE_URL, help="Base URL")

    args = parser.parse_args()

    BASE_URL = args.url

    if args.exchange:
        await run_batch_api(args.exchange, args.api_key)
    else:
        await run_all_exchanges(args.api_key)


if __name__ == "__main__":
    asyncio.run(main())
