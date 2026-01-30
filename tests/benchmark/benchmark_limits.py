import asyncio
import ccxt.async_support as ccxt
import time
import argparse
import logging
from datetime import datetime

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("benchmark")

async def test_concurrency(exchange_id: str, concurrency: int, duration: int = 60):
    """
    Test exchange API rate limits with specified concurrency.
    
    Args:
        exchange_id: ccxt exchange id (e.g., binanceusdm, okx)
        concurrency: Number of concurrent requests
        duration: Test duration in seconds
    """
    logger.info(f"🚀 Starting benchmark for {exchange_id}")
    logger.info(f"   Concurrency: {concurrency}")
    logger.info(f"   Duration: {duration}s")
    
    # Initialize exchange
    exchange_class = getattr(ccxt, exchange_id)
    exchange = exchange_class({
        'enableRateLimit': True, # We want to test WITH rate limiting enabled by default to see if it bottlenecks
        'options': {'defaultType': 'swap'},
    })
    
    try:
        await exchange.load_markets()
        
        # Filter symbols
        symbols = [
            s for s in exchange.symbols 
            if '/USDT' in s and (':USDT' in s or exchange_id != 'binanceusdm')
        ]
        
        if not symbols:
             symbols = [
                code for code, market in exchange.markets.items()
                if market.get('quote') == 'USDT' and market.get('swap')
            ]
            
        logger.info(f"📋 Found {len(symbols)} symbols. Using random sampling for test.")
        
        # Create a semaphore to control concurrency
        semaphore = asyncio.Semaphore(concurrency)
        
        # Shared state for backoff
        backoff_event = asyncio.Event()
        backoff_event.set() # Initially green light
        
        stats = {
            "success": 0,
            "failed": 0,
            "429": 0,
            "errors": [],
            "start_time": time.time()
        }
        
        async def worker(symbol):
            # Wait if we are in backoff mode
            await backoff_event.wait()
            
            async with semaphore:
                try:
                    start = time.time()
                    await exchange.fetch_ohlcv(symbol, '15m', limit=10)
                    duration = time.time() - start
                    return "success", duration
                except (ccxt.RateLimitExceeded, ccxt.DDoSProtection) as e:
                    return "429", str(e)
                except Exception as e:
                    return "error", str(e)

        # Run for the specified duration
        end_time = time.time() + duration
        
        cycle_count = 0
        while time.time() < end_time:
            # Check if we need to backoff
            if not backoff_event.is_set():
                 logger.warning("💤 Global backoff active... waiting 5s")
                 await asyncio.sleep(5)
                 backoff_event.set()
                 logger.info("▶️ Resuming requests")
                 continue

            # Launch a batch of tasks equal to concurrency * 2
            batch_size = concurrency * 2
            current_batch = []
            
            for i in range(batch_size):
                # Round-robin symbols
                symbol = symbols[(cycle_count * batch_size + i) % len(symbols)]
                current_batch.append(worker(symbol))
            
            # Wait for this batch to complete
            results = await asyncio.gather(*current_batch)
            
            batch_429_count = 0
            for status, info in results:
                if status == "success":
                    stats["success"] += 1
                elif status == "429":
                    stats["429"] += 1
                    batch_429_count += 1
                    logger.warning(f"⚠️ Hit Rate Limit: {info}")
                else:
                    stats["failed"] += 1
                    # Log unique errors
                    if len(stats["errors"]) < 5:
                        stats["errors"].append(info)
            
            # Smart Backoff Trigger
            if batch_429_count > 0:
                logger.warning(f"🚨 Encountered {batch_429_count} rate limit errors in this batch. Triggering backoff.")
                backoff_event.clear() # Stop new requests
                        
            cycle_count += 1
            
            # Calculate current RPM
            elapsed = time.time() - stats["start_time"]
            rpm = (stats["success"] + stats["failed"] + stats["429"]) / (elapsed / 60)
            logger.info(f"⏱️  Elapsed: {elapsed:.1f}s | RPM: {rpm:.1f} | Success: {stats['success']} | 429s: {stats['429']}")
            
            # If too many 429s overall, maybe we should just stop, but backoff allows us to find the limit
            if stats["429"] > 50: # Increased limit since we have backoff now
                logger.error("❌ Too many rate limit errors (over 50)! Aborting test early.")
                break

    finally:
        await exchange.close()
        
    total_time = time.time() - stats["start_time"]
    total_requests = stats["success"] + stats["failed"] + stats["429"]
    final_rpm = total_requests / (total_time / 60)
    
    logger.info("="*50)
    logger.info("📊 Benchmark Results")
    logger.info("="*50)
    logger.info(f"Exchange:    {exchange_id}")
    logger.info(f"Concurrency: {concurrency}")
    logger.info(f"Total Time:  {total_time:.2f}s")
    logger.info(f"Requests:    {total_requests}")
    logger.info(f"  ✅ Success: {stats['success']}")
    logger.info(f"  ⚠️ 429s:    {stats['429']}")
    logger.info(f"  ❌ Failed:  {stats['failed']}")
    logger.info(f"Performance: {final_rpm:.2f} RPM (Requests Per Minute)")
    logger.info("="*50)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Benchmark Exchange API Rate Limits")
    parser.add_argument("--exchange", type=str, default="binanceusdm", help="CCXT exchange ID (binanceusdm, okx, etc.)")
    parser.add_argument("--concurrency", type=int, default=10, help="Number of concurrent requests")
    parser.add_argument("--duration", type=int, default=30, help="Test duration in seconds")
    
    args = parser.parse_args()
    
    try:
        asyncio.run(test_concurrency(args.exchange, args.concurrency, args.duration))
    except KeyboardInterrupt:
        logger.info("Test interrupted by user")
