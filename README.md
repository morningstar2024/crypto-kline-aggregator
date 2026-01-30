# Crypto Kline Aggregator Service

多交易所行情K线数据聚合服务，支持 Binance, OKX, Bitget, Gate.io 的 USDT 永续合约数据采集与查询。

该数据中转聚合服务的目的：将各交易所的 K 线统一缓存并聚合输出，使客户端能通过一次 API 调用获取“全部永续合约币种”的最新/最近 N 条 K 线数据，避免客户端逐币种多次请求与限流开销。

## 功能特性

- **多交易所支持**: 统一接口访问 4 个主流交易所
- **自动采集**: 后台定时 (每 15 分钟) 采集 K 线数据
- **内存缓存**: 实时数据缓存在内存，API 响应快速
- **数据持久化**: 异步写入本地csv文件
- **安全认证**: API Key 认证，支持热重载
- **状态监控**: 详细的同步状态和系统资源监控

## 项目结构

```
crypto-kline-aggregator/
├── main.py              # 主程序
├── config.conf          # 配置文件
├── requirements.txt     # 依赖列表
├── Dockerfile
├── README.md            # 本文档
├── tests/
│   ├── benchmark/
│   │   ├── benchmark_e2e.py
│   │   ├── benchmark_e2e_with_queue.py
│   │   ├── benchmark_limits.py
│   │   └── test_api_performance.py
│   ├── test_api_integration.py
│   ├── test_api_local.py
│   └── test_config_loading.py
└── ~/crypto-kline-aggregator-data/  # 数据目录 (独立)
    ├── binance/
    ├── okx/
    ├── bitget/
    └── gate/
```

## 数据格式

### K线数据结构

所有交易所的数据格式由 CCXT 统一，格式一致：

```json
[
    [
        1769752800000,  // timestamp (毫秒)
        82873.5,        // open (开盘价)
        82882.3,        // high (最高价)
        82714.4,        // low (最低价)
        82753.6,        // close (收盘价)
        2230.848        // volume (成交量)
    ]
]
```

### 字段说明

| 索引 | 字段 | 类型 | 说明 |
|------|------|------|------|
| 0 | timestamp | int | 时间戳 (毫秒，Unix epoch) |
| 1 | open | float | 开盘价 |
| 2 | high | float | 最高价 |
| 3 | low | float | 最低价 |
| 4 | close | float | 收盘价 |
| 5 | volume | float | 成交量 |

**时间戳**: 所有交易所统一使用毫秒级 Unix 时间戳 (13位数字)。

### 数据估算

- 单条记录: ~60 bytes (JSON)
- 单个币种 1000 条: ~58.6 KB
- 全部 2071 个币种 (limit=10): ~1.18 MB

## API 接口

### 认证

所有 API (除 `/health`) 需要通过 Header 认证：

```bash
curl -H "X-API-KEY: your-api-key" "http://localhost:8000/api/v1/status"
```

### 1. 健康检查

```bash
GET /health
```

**无需认证**。返回服务状态：

```json
{
    "status": "ok",
    "uptime_seconds": 1234
}
```

### 2. 获取同步状态

```bash
GET /api/v1/status?exchange=binance
```

返回交易所同步状态和系统资源：

```json
{
    "exchange": "binance",
    "server_time": 1769754243897,
    "uptime": "0:02:54",
    "system": {
        "cpu_percent": 0.0,
        "memory_mb": 764.13,
        "threads": 11
    },
    "cache": {
        "cached_symbols": 624,
        "total_records": 619789
    },
    "sync_status": {
        "total_symbols": 626,
        "synced_count": 624,
        "failed_count": 2,
        "failed_symbols": ["BTCST/USDT:USDT", "GAIB/USDT:USDT"],
        "last_sync_time": 1769753944441,
        "is_syncing": false
    }
}
```

### 3. 获取 K线数据 (聚合)

```bash
GET /api/v1/agg/kline?exchange=binance&limit=10
```

#### 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|--------|------|
| exchange | string | 是 | - | 交易所名称: `binance`, `okx`, `bitget`, `gate` |
| symbols | string | 否 | null | 币种列表，逗号分隔。为空则返回所有币种 |
| limit | int | 否 | 10 | 返回 K 线数量 |

#### API 限制

| 模式 | limit 上限 | symbols 上限 | 说明 |
|------|-----------|-------------|------|
| **全量查询** (不指定 symbols) | 100 | 无限制 | 返回所有币种 |
| **指定查询** (指定 symbols) | 1000 | 50 | 指定币种时 |

#### 返回格式

```json
{
    "exchange": "binance",
    "timestamp": 1769754243897,
    "count": 1,
    "limit_applied": 2,
    "data": {
        "BTC/USDT:USDT": [
            [1769752800000, 82873.5, 82882.3, 82714.4, 82753.6, 2230.848],
            [1769753700000, 82753.5, 82764.2, 82652.8, 82665.3, 109.664]
        ]
    }
}
```

#### 使用示例

**获取 Binance 所有币种最近 10 条**:
```bash
curl -H "X-API-KEY: your-key" \
  "http://localhost:8000/api/v1/agg/kline?exchange=binance&limit=10"
```

**获取指定币种最近 100 条**:
```bash
curl -H "X-API-KEY: your-key" \
  "http://localhost:8000/api/v1/agg/kline?exchange=binance&symbols=BTC/USDT:USDT,ETH/USDT:USDT&limit=100"
```

**获取单个币种 1000 条 (最大)**:
```bash
curl -H "X-API-KEY: your-key" \
  "http://localhost:8000/api/v1/agg/kline?exchange=binance&symbols=BTC/USDT:USDT&limit=1000"
```

## 支持的交易所

| 交易所 | exchange 参数 | 永续合约数量 | CCXT ID |
|--------|--------------|-------------|---------|
| Binance Futures | `binance` | ~626 | `binanceusdm` |
| OKX | `okx` | ~254 | `okx` |
| Bitget | `bitget` | ~539 | `bitget` |
| Gate.io | `gate` | ~654 | `gateio` |

## 性能基准

| 指标 | 数值 |
|------|------|
| 全量同步时间 (Binance 626币种) | ~70 秒 |
| 全量同步时间 (OKX 254币种) | ~20 秒 |
| API 批量查询 (624币种) | ~300ms 平均 |
| 内存更新 (单条) | ~8 微秒 |

测试数据（10 并发）：

| 交易所 | 永续合约数量 | 全量获取时间 | RPM |
|--------|-------------|-------------|-----|
| Binance | 626 | ~62s | 557 |
| OKX | 254 | 14s | 956 |
| Bitget | 539 | 27s | 1034 |
| Gate.io | 644 | ~39s | 1035 |

## 配置文件

### config.conf

如果 `config.conf` 不存在则会自动创建，支持热更新（修改后无需重启）。

```ini
[System]
data_dir = ~/crypto-kline-aggregator-data    # 数据存储目录
log_level = INFO                    # 日志级别: DEBUG, INFO, WARNING, ERROR

[Exchange]
request_timeout_ms = 30000         # API 请求超时 (毫秒)
max_retries = 3                     # 失败重试次数
retry_delay = 1.0                   # 重试延迟 (秒)
concurrency = 10                    # 并发数 (建议 10-20)

[Tokens]
default_user = your-generated-api-key
alice_token = abc123...
bob_token = xyz789...
```

### 可配置参数

| 参数 | 默认值 | 说明 | 热更新 |
|------|--------|------|--------|
| `concurrency` | 10 | API 并发数 | ✅ 下次同步生效 |
| `request_timeout_ms` | 30000 | 请求超时 (毫秒) | ✅ 实时 |
| `max_retries` | 3 | 失败重试次数 | ✅ 实时 |
| `retry_delay` | 1.0 | 重试延迟 (秒) | ✅ 实时 |
| `data_dir` | `~/crypto-kline-aggregator-data` | 数据目录 | ✅ 实时 |
| `log_level` | INFO | 日志级别 | ✅ 实时 |
| `Tokens` | 自动生成 | API 访问密钥 | ✅ 实时 |

### 热更新机制

配置文件每 **5 秒** 自动检查一次变化：
- ✅ 修改 `concurrency` → 下次同步使用新并发数
- ✅ 修改 `Tokens` → 立即生效
- ✅ 修改其他参数 → 立即生效

**无需重启服务！**

## 快速开始

### 1. 安装依赖

```bash
pip install -r requirements.txt
```

### 2. 启动服务

```bash
python main.py
```

服务将在 `http://0.0.0.0:8000` 启动。

### 3. 数据目录

默认数据存储在 `~/crypto-kline-aggregator-data/` (home 目录下)，独立于代码库。

## 部署与进程管理（systemd）

生产环境建议通过 systemd 管理进程（自启动、崩溃自动拉起、统一日志）。

- 启动：`systemctl enable --now <your-service-name>`
- 状态：`systemctl status <your-service-name>`
- 日志：`journalctl -u <your-service-name> -f`


## 待改进

当前以 HTTP 聚合 API 形态交付（FastAPI），后续可按需要演进为“HTTP 聚合 + WebSocket 推送”的双形态。

| 模式 | 部署方式 | 适用场景 | 数据来源 |
|------|---------|---------|---------|
| **HTTP 聚合 API（当前）** | 独立服务 | 聚合查询、数据中转 | 定时轮询同步 + 内存缓存 |
| **WebSocket 推送（规划）** | 独立服务 | 实时信号 | 实时推送 |

规划：
- [ ] 增量更新机制
- [ ] WebSocket 推送服务（可拆分为独立服务）
- [ ] WebSocket 自动重连与心跳
- [ ] 统一错误处理与日志

## License

MIT License

Copyright (c) 2026 crypto-kline-aggregator contributors

