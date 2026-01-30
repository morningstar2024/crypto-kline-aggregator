"""
API Integration Tests
简易 API 测试 - 覆盖所有主要接口和交易所

使用方法:
    python tests/test_api_integration.py --url http://localhost:8000 --api-key YOUR_KEY

或使用默认:
    python tests/test_api_integration.py
"""
import sys

if "pytest" in sys.modules:
    import pytest

    pytest.skip("integration script", allow_module_level=True)

import asyncio
import httpx
import argparse
import os
import time
from typing import Dict, Any, List
from datetime import datetime

# 默认配置
DEFAULT_URL = "http://localhost:8000"
DEFAULT_API_KEY = os.getenv("API_KEY", "")
EXCHANGES = ["binance", "okx", "bitget", "gate"]
TEST_SYMBOLS = ["BTC/USDT:USDT", "ETH/USDT:USDT"]

# 测试结果存储
test_results: List[Dict[str, Any]] = []
test_times: Dict[str, float] = {}  # 存储各测试阶段的耗时


class Colors:
    """终端颜色"""
    GREEN = "\033[92m"
    RED = "\033[91m"
    YELLOW = "\033[93m"
    BLUE = "\033[94m"
    CYAN = "\033[96m"
    MAGENTA = "\033[95m"
    RESET = "\033[0m"
    BOLD = "\033[1m"


def log(test_name: str, status: str, message: str = ""):
    """打印测试结果"""
    status_icon = {
        "PASS": f"{Colors.GREEN}✓{Colors.RESET}",
        "FAIL": f"{Colors.RED}✗{Colors.RESET}",
        "SKIP": f"{Colors.YELLOW}○{Colors.RESET}",
        "INFO": f"{Colors.BLUE}ℹ{Colors.RESET}"
    }
    icon = status_icon.get(status, "?")
    print(f"  {icon} {test_name}: {status}{f' - {message}' if message else ''}")

    test_results.append({
        "name": test_name,
        "status": status,
        "message": message,
        "timestamp": datetime.now().isoformat()
    })


def time_it(test_name: str):
    """计时装饰器上下文"""
    return _TimerContext(test_name)


class _TimerContext:
    """计时上下文管理器"""
    def __init__(self, name: str):
        self.name = name
        self.start_time = None

    def __enter__(self):
        self.start_time = time.time()
        return self

    def __exit__(self, *args):
        elapsed = time.time() - self.start_time
        test_times[self.name] = elapsed
        print(f"  {Colors.CYAN}⏱️ {self.name}: {elapsed:.3f}s{Colors.RESET}")


async def test_health(base_url: str) -> bool:
    """测试健康检查接口"""
    print(f"\n{Colors.BOLD}=== 1. Health Check ==={Colors.RESET}")

    with time_it("Health Check"):
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(f"{base_url}/health", timeout=10)

                if response.status_code == 200:
                    data = response.json()
                    log("Health Check", "PASS", f"status={data.get('status')}, uptime={data.get('uptime_seconds')}s")
                    return True
                else:
                    log("Health Check", "FAIL", f"HTTP {response.status_code}")
                    return False
        except Exception as e:
            log("Health Check", "FAIL", str(e))
            return False


async def test_status(base_url: str, api_key: str) -> bool:
    """测试同步状态接口 - 所有交易所"""
    print(f"\n{Colors.BOLD}=== 2. Status API (All Exchanges) ==={Colors.RESET}")

    with time_it("Status API"):
        headers = {"X-API-KEY": api_key}
        all_passed = True

        for exchange in EXCHANGES:
            try:
                async with httpx.AsyncClient() as client:
                    response = await client.get(
                        f"{base_url}/api/v1/status?exchange={exchange}",
                        headers=headers,
                        timeout=10
                    )

                    if response.status_code == 200:
                        data = response.json()
                        sync_status = data.get("sync_status", {})
                        cache = data.get("cache", {})

                        msg = f"symbols={cache.get('cached_symbols', 0)}, "
                        msg += f"synced={sync_status.get('synced_count', 0)}/{sync_status.get('total_symbols', 0)}"

                        log(f"Status - {exchange}", "PASS", msg)
                    else:
                        log(f"Status - {exchange}", "FAIL", f"HTTP {response.status_code}")
                        all_passed = False
            except Exception as e:
                log(f"Status - {exchange}", "FAIL", str(e))
                all_passed = False

        return all_passed


async def test_kline_all_symbols(base_url: str, api_key: str) -> bool:
    """测试 K线接口 - 全量获取所有币种"""
    print(f"\n{Colors.BOLD}=== 3. Kline API - All Symbols (limit=10) ==={Colors.RESET}")

    with time_it("Kline - All Symbols"):
        headers = {"X-API-KEY": api_key}
        all_passed = True

        for exchange in EXCHANGES:
            try:
                async with httpx.AsyncClient() as client:
                    start = time.time()
                    response = await client.get(
                        f"{base_url}/api/v1/agg/kline?exchange={exchange}&limit=10",
                        headers=headers,
                        timeout=30
                    )
                    elapsed = time.time() - start

                    if response.status_code == 200:
                        data = response.json()
                        count = data.get("count", 0)
                        symbol_count = len(data.get("data", {}))

                        msg = f"{symbol_count} symbols, {count} records, {elapsed*1000:.0f}ms"
                        log(f"Kline All - {exchange}", "PASS", msg)
                    else:
                        log(f"Kline All - {exchange}", "FAIL", f"HTTP {response.status_code}")
                        all_passed = False
            except Exception as e:
                log(f"Kline All - {exchange}", "FAIL", str(e))
                all_passed = False

        return all_passed


async def test_kline_specific_symbols(base_url: str, api_key: str) -> bool:
    """测试 K线接口 - 指定币种"""
    print(f"\n{Colors.BOLD}=== 4. Kline API - Specific Symbols ==={Colors.RESET}")

    with time_it("Kline - Specific Symbols"):
        headers = {"X-API-KEY": api_key}
        all_passed = True

        # 测试每个交易所取 2 个币种
        for exchange in EXCHANGES:
            try:
                async with httpx.AsyncClient() as client:
                    # 使用通用币种
                    symbols = ",".join(TEST_SYMBOLS)

                    response = await client.get(
                        f"{base_url}/api/v1/agg/kline?exchange={exchange}&symbols={symbols}&limit=100",
                        headers=headers,
                        timeout=10
                    )

                    if response.status_code == 200:
                        data = response.json()
                        data_dict = data.get("data", {})
                        record_count = sum(len(v) for v in data_dict.values())

                        msg = f"got {len(data_dict)} symbols, {record_count} records"
                        log(f"Kline Specific - {exchange}", "PASS", msg)
                    else:
                        log(f"Kline Specific - {exchange}", "FAIL", f"HTTP {response.status_code}")
                        all_passed = False
            except Exception as e:
                log(f"Kline Specific - {exchange}", "FAIL", str(e))
                all_passed = False

        return all_passed


async def test_kline_limit_1000(base_url: str, api_key: str) -> bool:
    """测试 K线接口 - limit=1000 (单个币种最大值)"""
    print(f"\n{Colors.BOLD}=== 5. Kline API - Max Limit (1000) ==={Colors.RESET}")

    with time_it("Kline - Max Limit"):
        headers = {"X-API-KEY": api_key}
        all_passed = True

        for exchange in EXCHANGES:
            try:
                async with httpx.AsyncClient() as client:
                    response = await client.get(
                        f"{base_url}/api/v1/agg/kline?exchange={exchange}&symbols=BTC/USDT:USDT&limit=1000",
                        headers=headers,
                        timeout=10
                    )

                    if response.status_code == 200:
                        data = response.json()
                        data_dict = data.get("data", {})
                        if "BTC/USDT:USDT" in data_dict:
                            record_count = len(data_dict["BTC/USDT:USDT"])
                            msg = f"got {record_count} records"
                            log(f"Kline Max Limit - {exchange}", "PASS", msg)
                        else:
                            log(f"Kline Max Limit - {exchange}", "SKIP", "BTC/USDT:USDT not found")
                    else:
                        log(f"Kline Max Limit - {exchange}", "FAIL", f"HTTP {response.status_code}")
                        all_passed = False
            except Exception as e:
                log(f"Kline Max Limit - {exchange}", "FAIL", str(e))
                all_passed = False

        return all_passed


async def test_auth_failure(base_url: str) -> bool:
    """测试认证失败"""
    print(f"\n{Colors.BOLD}=== 6. Authentication Tests ==={Colors.RESET}")

    with time_it("Auth Tests"):
        # 无 API Key
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(f"{base_url}/api/v1/status?exchange=binance", timeout=10)

                if response.status_code == 403 or response.status_code == 401:
                    log("Auth - No API Key", "PASS", "correctly rejected")
                else:
                    log("Auth - No API Key", "FAIL", f"expected 403/401, got {response.status_code}")
                    return False
        except Exception as e:
            log("Auth - No API Key", "FAIL", str(e))
            return False

        # 错误 API Key
        try:
            async with httpx.AsyncClient() as client:
                headers = {"X-API-KEY": "wrong-key-12345"}
                response = await client.get(f"{base_url}/api/v1/status?exchange=binance", headers=headers, timeout=10)

                if response.status_code == 403 or response.status_code == 401:
                    log("Auth - Wrong API Key", "PASS", "correctly rejected")
                else:
                    log("Auth - Wrong API Key", "FAIL", f"expected 403/401, got {response.status_code}")
                    return False
        except Exception as e:
            log("Auth - Wrong API Key", "FAIL", str(e))
            return False

        return True


async def test_data_format(base_url: str, api_key: str) -> bool:
    """测试数据格式"""
    print(f"\n{Colors.BOLD}=== 7. Data Format Validation ==={Colors.RESET}")

    with time_it("Data Format"):
        headers = {"X-API-KEY": api_key}

        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    f"{base_url}/api/v1/agg/kline?exchange=binance&symbols=BTC/USDT:USDT&limit=1",
                    headers=headers,
                    timeout=10
                )

                if response.status_code != 200:
                    log("Data Format", "FAIL", f"HTTP {response.status_code}")
                    return False

                data = response.json()
                data_dict = data.get("data", {})

                if "BTC/USDT:USDT" not in data_dict or not data_dict["BTC/USDT:USDT"]:
                    log("Data Format", "FAIL", "no data returned")
                    return False

                records = data_dict["BTC/USDT:USDT"]
                record = records[0]

                # 检查格式: [timestamp, open, high, low, close, volume]
                if not isinstance(record, list) or len(record) != 6:
                    log("Data Format", "FAIL", f"invalid format: {record}")
                    return False

                # 检查各字段类型
                timestamp, open_p, high, low, close, volume = record

                if not isinstance(timestamp, int) or timestamp < 1000000000000:
                    log("Data Format", "FAIL", f"invalid timestamp: {timestamp}")
                    return False

                if not all(isinstance(x, (int, float)) for x in [open_p, high, low, close, volume]):
                    log("Data Format", "FAIL", f"invalid price data: {record}")
                    return False

                msg = f"format ok, ts={timestamp}, close={close}"
                log("Data Format", "PASS", msg)
                return True

        except Exception as e:
            log("Data Format", "FAIL", str(e))
            return False


async def run_all_tests(base_url: str, api_key: str) -> Dict[str, Any]:
    """运行所有测试"""
    print(f"{Colors.BOLD}{'='*60}")
    print(f"API Integration Tests")
    print(f"URL: {base_url}")
    print(f"Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'='*60}{Colors.RESET}\n")

    # 记录总开始时间
    total_start = time.time()

    # 等待服务启动
    print("Waiting for service to be ready...")
    for i in range(5):
        try:
            async with httpx.AsyncClient() as client:
                resp = await client.get(f"{base_url}/health", timeout=5)
                if resp.status_code == 200:
                    print("Service is ready!\n")
                    break
        except:
            if i < 4:
                await asyncio.sleep(2)
            else:
                print("Service not ready, continuing anyway...\n")

    # 运行测试
    tests = [
        ("Health Check", test_health(base_url)),
        ("Status API", test_status(base_url, api_key)),
        ("Auth Tests", test_auth_failure(base_url)),
        ("Data Format", test_data_format(base_url, api_key)),
        ("Kline - All Symbols", test_kline_all_symbols(base_url, api_key)),
        ("Kline - Specific Symbols", test_kline_specific_symbols(base_url, api_key)),
        ("Kline - Max Limit", test_kline_limit_1000(base_url, api_key)),
    ]

    for name, coro in tests:
        try:
            await coro
        except Exception as e:
            log(name, "FAIL", f"exception: {e}")

    # 计算总耗时
    total_elapsed = time.time() - total_start

    # 打印汇总
    print_summary(total_elapsed)

    return {
        "total": len(test_results),
        "passed": sum(1 for r in test_results if r["status"] == "PASS"),
        "failed": sum(1 for r in test_results if r["status"] == "FAIL"),
        "skipped": sum(1 for r in test_results if r["status"] == "SKIP"),
    }


def print_summary(total_elapsed: float):
    """打印测试汇总"""
    passed = sum(1 for r in test_results if r["status"] == "PASS")
    failed = sum(1 for r in test_results if r["status"] == "FAIL")
    skipped = sum(1 for r in test_results if r["status"] == "SKIP")
    total = len(test_results)

    # 醒目的分隔线
    print(f"\n{Colors.MAGENTA}{Colors.BOLD}{'╔' + '═'*58 + '╗'}{Colors.RESET}")
    print(f"{Colors.MAGENTA}{Colors.BOLD}║{' '*20}TEST SUMMARY{' '*20}║{Colors.RESET}")
    print(f"{Colors.MAGENTA}{Colors.BOLD}{'╚' + '═'*58 + '╝'}{Colors.RESET}")

    # 测试结果统计
    print(f"\n{Colors.BOLD}📊 Test Results:{Colors.RESET}")
    print(f"  Total Tests:   {Colors.BOLD}{total}{Colors.RESET}")
    print(f"  {Colors.GREEN}✓ Passed:{Colors.RESET}       {passed}")
    print(f"  {Colors.RED}✗ Failed:{Colors.RESET}       {failed}")
    print(f"  {Colors.YELLOW}○ Skipped:{Colors.RESET}      {skipped}")

    # 性能统计
    print(f"\n{Colors.BOLD}⏱️  Performance:{Colors.RESET}")
    for test_name, elapsed in test_times.items():
        print(f"  {test_name:20s}: {Colors.CYAN}{elapsed:.3f}s{Colors.RESET}")
    print(f"  {'-'*20}:  {Colors.MAGENTA}{Colors.BOLD}{total_elapsed:.3f}s{Colors.RESET}")

    # 失败测试列表
    if failed > 0:
        print(f"\n{Colors.RED}{Colors.BOLD}❌ Failed Tests:{Colors.RESET}")
        for r in test_results:
            if r["status"] == "FAIL":
                print(f"  • {r['name']}: {r.get('message', 'error')}")

    # 最终结果
    print(f"\n{Colors.MAGENTA}{Colors.BOLD}{'─'*60}{Colors.RESET}")
    if failed == 0:
        print(f"{Colors.GREEN}{Colors.BOLD}    ✓ ALL TESTS PASSED!{Colors.RESET}")
    else:
        print(f"{Colors.RED}{Colors.BOLD}    ✗ SOME TESTS FAILED!{Colors.RESET}")
    print(f"{Colors.MAGENTA}{Colors.BOLD}{'─'*60}{Colors.RESET}\n")


def main():
    parser = argparse.ArgumentParser(description="API Integration Tests")
    parser.add_argument("--url", type=str, default=DEFAULT_URL, help="Base URL of the API")
    parser.add_argument("--api-key", type=str, default=DEFAULT_API_KEY, help="API Key for authentication")

    args = parser.parse_args()

    asyncio.run(run_all_tests(args.url, args.api_key))

    # 退出码
    failed = sum(1 for r in test_results if r["status"] == "FAIL")
    sys.exit(0 if failed == 0 else 1)


if __name__ == "__main__":
    main()
