# import os
# import redis
# import asyncio
# import logging
# import time
# import json
# from datetime import datetime
# from django.db import close_old_connections

# logger = logging.getLogger("HFT_Utils")

# # --- LUA Script 1: Basic Atomic Limit ---
# LUA_INC_LIMIT = """
# local current = tonumber(redis.call('get', KEYS[1]) or "0")
# if current < tonumber(ARGV[1]) then
#     redis.call('incr', KEYS[1])
#     return current + 1
# else
#     return -1
# end
# """

# # --- LUA Script 2: Dual Limit (Global + Per-Symbol) ---
# # Isse ensure hota hai ki HFT speed par bhi "Max Trades" aur "Per Symbol" limit cross na ho.
# # KEYS[1] = Global key, KEYS[2] = Symbol key
# # ARGV[1] = Global Limit, ARGV[2] = Symbol Limit
# LUA_INC_DUAL_LIMIT = """
# local global_curr = tonumber(redis.call('get', KEYS[1]) or "0")
# local symbol_curr = tonumber(redis.call('get', KEYS[2]) or "0")

# if global_curr < tonumber(ARGV[1]) and symbol_curr < tonumber(ARGV[2]) then
#     redis.call('incr', KEYS[1])
#     redis.call('incr', KEYS[2])
#     redis.call('expire', KEYS[2], 86400) -- Auto-delete symbol counter at end of day
#     return 1
# else
#     return -1
# end
# """

# class MockRedis:
#     """Redis offline hone par ya migrations ke waqt crash hone se bachata hai."""
#     def __init__(self): self.is_mock = True
#     def get(self, *args, **kwargs): return None
#     def set(self, *args, **kwargs): return True
#     def delete(self, *args, **kwargs): return True
#     def smembers(self, *args, **kwargs): return set()
#     def sadd(self, *args, **kwargs): return True
#     def srem(self, *args, **kwargs): return True
#     def hgetall(self, *args, **kwargs): return {}
#     def hset(self, *args, **kwargs): return True
#     def eval(self, *args, **kwargs): return 1
#     def ping(self): return True

# def get_redis_client():
#     """
#     Heroku SSL Compatible Redis Client.
#     Production mein 'rediss://' URL aur SSL checks bypass handle karta hai.
#     """
#     redis_url = os.environ.get('REDIS_URL', 'redis://localhost:6379')
    
#     try:
#         if redis_url.startswith('rediss://'):
#             # Heroku Redis requires SSL but uses self-signed certs
#             r = redis.from_url(
#                 redis_url, 
#                 decode_responses=True, 
#                 ssl_cert_reqs=None 
#             )
#         else:
#             r = redis.from_url(redis_url, decode_responses=True)
            
#         r.ping()
#         return r
#     except Exception as e:
#         logger.warning(f"Redis Connection Failed ({e}). Using MockRedis.")
#         return MockRedis()

# # Global Instance
# r_client = get_redis_client()

# def log_performance(strategy, symbol, trigger_time):
#     """Execution latency measure karne ke liye."""
#     latency = (time.perf_counter() - trigger_time) * 1000 
#     r_client.hset(f"perf:latency:{strategy}", symbol, f"{latency:.2f}ms")
#     logger.info(f"LATENCY | {strategy} | {symbol} | {latency:.2f}ms")

# # async def hft_db_sync_worker(queue):
# #     """
# #     Nexus Engines se trades lekar Postgres Database mein save karne wala worker.
# #     Compatible with models.py (CashBreakout, CashBreakdown, MomentumBull, MomentumBear).
# #     """
# #     from trading.models import (
# #         CashBreakoutTrade, CashBreakdownTrade, 
# #         MomentumBullTrade, MomentumBearTrade
# #     )
# #     from django.contrib.auth.models import User

# #     logger.info("DB Sync Worker Started...")
    
# #     # Pre-fetch master user (default user_id 1)
# #     try:
# #         master_user = User.objects.get(id=1)
# #     except Exception:
# #         logger.error("DB Worker Error: User with ID 1 not found. Create a user first.")
# #         return

# #     while True:
# #         data = await queue.get()
# #         try:
# #             # Heroku DB stability ke liye connections refresh
# #             close_old_connections()
            
# #             reason = data.get('reason', '')
# #             side = data.get('side')
# #             symbol = data.get('symbol')
            
# #             # 1. Strategy Model Selection
# #             model = None
# #             if 'BULL_BREAKOUT' in reason: model = CashBreakoutTrade
# #             elif 'BEAR_BREAKDOWN' in reason: model = CashBreakdownTrade
# #             elif 'MOM_BULL' in reason: model = MomentumBullTrade
# #             elif 'MOM_BEAR' in reason: model = MomentumBearTrade

# #             if not model:
# #                 logger.warning(f"DB Worker: Unknown strategy reason '{reason}'")
# #                 continue

# #             # 2. Entry Logic (Create new trade)
# #             if "EXIT" not in reason:
# #                 model.objects.create(
# #                     user=master_user,
# #                     symbol=symbol,
# #                     entry_price=data['price'],
# #                     qty=data['qty'],
# #                     order_id=data['oid'],
# #                     sl_price=data.get('sl', 0.0),
# #                     target_price=data.get('target', 0.0),
# #                     initial_risk=data.get('risk', 0.0),
# #                     step_size=data.get('step', 0.0),
# #                     status='OPEN'
# #                 )
# #                 logger.info(f"DB SYNC: Saved Entry for {symbol} ({reason})")

# #             # 3. Exit Logic (Update existing trade)
# #             else:
# #                 trade = model.objects.filter(user=master_user, symbol=symbol, status='OPEN').last()
# #                 if trade:
# #                     trade.status = 'EXITED'
# #                     trade.exit_price = data['price']
                    
# #                     # PnL Calculation
# #                     if trade.entry_price and trade.qty:
# #                         # Agar Entry BUY thi toh Exit SELL hoga (Profit = Exit - Entry)
# #                         # Agar Entry SELL thi toh Exit BUY hoga (Profit = Entry - Exit)
# #                         if side == 'SELL': 
# #                             trade.pnl = round((data['price'] - trade.entry_price) * trade.qty, 2)
# #                         else:
# #                             trade.pnl = round((trade.entry_price - data['price']) * trade.qty, 2)
                    
# #                     trade.save()
# #                     logger.info(f"DB SYNC: Saved Exit for {symbol} | PnL: {trade.pnl}")
# #                 else:
# #                     logger.warning(f"DB SYNC: Exit triggered but no OPEN trade found for {symbol}")

# #         except Exception as e:
# #             logger.error(f"DB Worker Persistence Error: {e}", exc_info=True)
# #         finally:
# #             queue.task_done()

# # ... (Keep LUA scripts and MockRedis as is)

# async def hft_db_sync_worker(queue, user_id):
#     """
#     Nexus Engines se trades lekar Postgres Database mein save karne wala worker.
#     user_id dynamic pass kiya gaya hai connectivity error se bachne ke liye.
#     """
#     from trading.models import (
#         CashBreakoutTrade, CashBreakdownTrade, 
#         MomentumBullTrade, MomentumBearTrade
#     )
#     from django.contrib.auth.models import User

#     logger.info(f"DB Sync Worker Started for User ID: {user_id}...")
    
#     # User fetch with retry logic
#     target_user = None
#     for i in range(5):
#         try:
#             close_old_connections()
#             target_user = User.objects.get(id=user_id)
#             break
#         except Exception as e:
#             logger.warning(f"Retry {i+1}: User fetch failed, waiting 2s... ({e})")
#             await asyncio.sleep(2)

#     if not target_user:
#         logger.error(f"FATAL: User {user_id} not found in DB after retries.")
#         return

#     while True:
#         data = await queue.get()
#         try:
#             close_old_connections()
#             reason = data.get('reason', '')
#             side = data.get('side')
#             symbol = data.get('symbol')
            
#             model = None
#             if 'BULL_BREAKOUT' in reason: model = CashBreakoutTrade
#             elif 'BEAR_BREAKDOWN' in reason: model = CashBreakdownTrade
#             elif 'MOM_BULL' in reason: model = MomentumBullTrade
#             elif 'MOM_BEAR' in reason: model = MomentumBearTrade

#             if not model: continue

#             if "EXIT" not in reason:
#                 model.objects.create(
#                     user=target_user, # Correct user instance
#                     symbol=symbol,
#                     entry_price=data['price'],
#                     qty=data['qty'],
#                     order_id=data['oid'],
#                     sl_price=data.get('sl', 0.0),
#                     target_price=data.get('target', 0.0),
#                     initial_risk=data.get('risk', 0.0),
#                     step_size=data.get('step', 0.0),
#                     status='OPEN'
#                 )
#             else:
#                 trade = model.objects.filter(user=target_user, symbol=symbol, status='OPEN').last()
#                 if trade:
#                     trade.status = 'EXITED'
#                     trade.exit_price = data['price']
#                     if trade.entry_price and trade.qty:
#                         trade.pnl = round((data['price'] - trade.entry_price) * trade.qty if side == 'SELL' else (trade.entry_price - data['price']) * trade.qty, 2)
#                     trade.save()

#         except Exception as e:
#             logger.error(f"DB Worker Persistence Error: {e}")
#         finally:
#             queue.task_done()

import os
import redis
import asyncio
import logging
import time
import json
from datetime import datetime
from django.db import close_old_connections
from asgiref.sync import sync_to_async

logger = logging.getLogger("HFT_Utils")

# --- LUA Script 1: Basic Atomic Limit ---
LUA_INC_LIMIT = """
local current = tonumber(redis.call('get', KEYS[1]) or "0")
if current < tonumber(ARGV[1]) then
    redis.call('incr', KEYS[1])
    return current + 1
else
    return -1
end
"""

# --- LUA Script 2: Dual Limit (Global + Per-Symbol) ---
LUA_INC_DUAL_LIMIT = """
local global_curr = tonumber(redis.call('get', KEYS[1]) or "0")
local symbol_curr = tonumber(redis.call('get', KEYS[2]) or "0")

if global_curr < tonumber(ARGV[1]) and symbol_curr < tonumber(ARGV[2]) then
    redis.call('incr', KEYS[1])
    redis.call('incr', KEYS[2])
    redis.call('expire', KEYS[2], 86400) 
    return 1
else
    return -1
end
"""

class MockRedis:
    """Fallback if Redis connection fails."""
    def __init__(self): self.is_mock = True
    def get(self, *args, **kwargs): return None
    def set(self, *args, **kwargs): return True
    def delete(self, *args, **kwargs): return True
    def smembers(self, *args, **kwargs): return set()
    def sadd(self, *args, **kwargs): return True
    def srem(self, *args, **kwargs): return True
    def hgetall(self, *args, **kwargs): return {}
    def hset(self, *args, **kwargs): return True
    def eval(self, *args, **kwargs): return 1
    def ping(self): return True

def get_redis_client():
    """Heroku SSL Compatible Redis Client."""
    redis_url = os.environ.get('REDIS_URL', 'redis://localhost:6379')
    try:
        if redis_url.startswith('rediss://'):
            r = redis.from_url(redis_url, decode_responses=True, ssl_cert_reqs=None)
        else:
            r = redis.from_url(redis_url, decode_responses=True)
        r.ping()
        return r
    except Exception as e:
        logger.warning(f"Redis Connection Failed ({e}). Using MockRedis.")
        return MockRedis()

# Global Instance
r_client = get_redis_client()

# --- DATABASE OPERATIONS (Synchronous) ---

def _db_save_trade(data, user_id):
    """
    Pure synchronous Django ORM logic. 
    Called via sync_to_async to prevent blocking.
    """
    from trading.models import (
        CashBreakoutTrade, CashBreakdownTrade, 
        MomentumBullTrade, MomentumBearTrade
    )
    from django.contrib.auth.models import User

    try:
        close_old_connections()
        target_user = User.objects.get(id=user_id)
        
        reason = data.get('reason', '')
        side = data.get('side')
        symbol = data.get('symbol')
        
        # 1. Strategy Mapping
        model = None
        if 'BULL_BREAKOUT' in reason: model = CashBreakoutTrade
        elif 'BEAR_BREAKDOWN' in reason: model = CashBreakdownTrade
        elif 'MOM_BULL' in reason: model = MomentumBullTrade
        elif 'MOM_BEAR' in reason: model = MomentumBearTrade

        if not model:
            return

        # 2. Process Entry
        if "EXIT" not in reason:
            model.objects.create(
                user=target_user,
                symbol=symbol,
                entry_price=data['price'],
                qty=data['qty'],
                order_id=data['oid'],
                sl_price=data.get('sl', 0.0),
                target_price=data.get('target', 0.0),
                initial_risk=data.get('risk', 0.0),
                step_size=data.get('step', 0.0),
                status='OPEN'
            )
            logger.info(f"DB Saved Entry: {symbol}")
        
        # 3. Process Exit
        else:
            trade = model.objects.filter(user=target_user, symbol=symbol, status='OPEN').last()
            if trade:
                trade.status = 'EXITED'
                trade.exit_price = data['price']
                if trade.entry_price and trade.qty:
                    # BUY entry -> SELL exit (Profit = Exit - Entry)
                    # SELL entry -> BUY exit (Profit = Entry - Exit)
                    pnl = (data['price'] - trade.entry_price) if side == 'SELL' else (trade.entry_price - data['price'])
                    trade.pnl = round(pnl * trade.qty, 2)
                trade.save()
                logger.info(f"DB Saved Exit: {symbol} | PnL: {trade.pnl}")

    except Exception as e:
        logger.error(f"Worker ORM Error: {e}")

# Bridge between Async loop and Synchronous ORM
# thread_sensitive=False allows running in a separate thread pool (Faster for HFT)
async_db_save_trade = sync_to_async(_db_save_trade, thread_sensitive=False)

# --- ASYNC WORKER ---

async def hft_db_sync_worker(queue, user_id):
    """
    Main Background Worker.
    Fetches trade payloads from queue and saves them to DB using async-safe wrapper.
    """
    logger.info(f"DB Sync Worker Started for User ID: {user_id}")
    
    while True:
        # Wait for data from Nexus Engine
        data = await queue.get()
        try:
            # Send to thread-pool for DB processing
            await async_db_save_trade(data, user_id)
        except Exception as e:
            logger.error(f"Worker Processing Error: {e}")
        finally:
            # Mark task as done so queue can progress
            queue.task_done()

def log_performance(strategy, symbol, trigger_time):
    """Measures execution latency."""
    latency = (time.perf_counter() - trigger_time) * 1000 
    r_client.hset(f"perf:latency:{strategy}", symbol, f"{latency:.2f}ms")
    logger.info(f"LATENCY | {strategy} | {symbol} | {latency:.2f}ms")