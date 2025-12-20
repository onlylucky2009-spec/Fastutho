import json
import redis
import asyncio
import threading
import logging
import sys
import time
from datetime import datetime as dt
from math import floor
import pytz

from django.core.management.base import BaseCommand
from django.db import close_old_connections
from django.conf import settings
from kiteconnect import KiteTicker, KiteConnect

# Models and Utils
from trading.models import Account
from trading.hft_utils import get_redis_client, LUA_INC_DUAL_LIMIT, hft_db_sync_worker

# --- Logging Setup ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("Nexus_Breakout")
IST = pytz.timezone("Asia/Kolkata")

class Command(BaseCommand):
    help = 'Nexus 1: Fully Redis Optimized Breakout Engine'

    def add_arguments(self, parser):
        parser.add_argument('--user_id', type=int, default=1)

    def handle(self, *args, **options):
        user_id = options['user_id']
        try:
            engine = BreakoutNexus(user_id=user_id)
            engine.run()
        except Exception as e:
            logger.error(f"BREAKOUT ENGINE CRITICAL CRASH: {e}", exc_info=True)

class BreakoutNexus:
    def __init__(self, user_id):
        self.user_id = user_id
        self.r = get_redis_client()
        
        # 1. Django Auth Setup
        self.acc = Account.objects.get(user__id=user_id)
        if not self.acc.access_token:
            raise Exception("Access Token missing! Pehle Dashboard se login kijiye.")
            
        self.kite = KiteConnect(api_key=self.acc.api_key)
        self.kite.set_access_token(self.acc.access_token)
        self.kws = KiteTicker(self.acc.api_key, self.acc.access_token)
        
        # 2. Async Communication Queue
        self.db_queue = asyncio.Queue()
        
        # 3. ZERO-LATENCY RAM STATE
        self.stocks = {}        
        self.open_trades = {}   
        self.config = {}        
        self.banned_set = set()
        self.manual_exit_set = set() 
        self.engine_live = {'bull': False, 'bear': False}
        
        self.last_summary_time = time.time()
        
        # Initial Seeds aur Config Sync
        self._load_morning_cache()
        self._sync_dashboard_params()

    def _load_morning_cache(self):
        """Builds RAM state for 1700+ stocks and syncs persistence counters"""
        logger.info("Initializing RAM Cache: Building seeds for 1700+ stocks...")
        
        instr_map = json.loads(self.r.get('instrument_map') or '{}')
        pdl_map = self.r.hgetall('prev_day_ohlc')
        sma_map = self.r.hgetall('algo:fixed_vol_sma')
        universe = set(settings.STOCK_INDEX_MAPPING.keys())
        
        for symbol in universe:
            token_str = next((t for t, d in instr_map.items() if d['symbol'] == symbol), None)
            if not token_str: continue
            
            token = int(token_str)
            pdl_raw = pdl_map.get(symbol)
            if not pdl_raw: continue
            pdl = json.loads(pdl_raw)

            # PERSISTENCE: Recover trade count from Redis if engine restarted
            curr_trades = int(self.r.get(f"hft:symbol_brk:{self.user_id}:{symbol}") or 0)

            self.stocks[token] = {
                'symbol': symbol,
                'prev_high': float(pdl['high']),
                'prev_low': float(pdl['low']),
                'sma': float(sma_map.get(symbol, 0)),
                'status': 'PENDING',
                'trigger_px': 0.0,
                'trigger_at': None,
                'side_latch': None,
                'stop_base': 0.0,
                'stock_trades': curr_trades,
                'candle': None,
                'last_vol': 0,
                'last_ltp': 0
            }
        logger.info(f"CACHE READY: {len(self.stocks)} stocks cached and counters synced.")

    def _sync_dashboard_params(self):
        """Batch-sync from Redis to populate RAM state (Zero Network calls in loop)"""
        for side in ['bull', 'bear']:
            raw_data = self.r.get(f"algo:settings:{side}")
            data = json.loads(raw_data) if raw_data else {}
            
            rr = float(data.get('risk_reward', '1:2').split(':')[1]) if ':' in str(data.get('risk_reward', '')) else 2.0
            tsl = float(data.get('trailing_sl', '1:1.5').split(':')[1]) if ':' in str(data.get('trailing_sl', '')) else 1.5

            self.config[side] = {
                'max_total': int(data.get('total_trades', 5)),
                'max_per_stock': int(data.get('trades_per_stock', 2)),
                'rr': rr, 'tsl': tsl,
                'vol_matrix': data.get('volume_criteria', []),
                'risk_tiers': [
                    float(data.get('risk_trade_1', 2000)),
                    float(data.get('risk_trade_2', 1500)),
                    float(data.get('risk_trade_3', 1000))
                ]
            }
        
        self.banned_set = self.r.smembers("algo:banned_symbols")
        self.engine_live['bull'] = self.r.get("algo:engine:bull:enabled") == "1"
        self.engine_live['bear'] = self.r.get("algo:engine:bear:enabled") == "1"
        
        # O(1) Optimization: Fetch all manual exit symbols at once
        exits = self.r.smembers("algo:active_manual_exits")
        self.manual_exit_set = {s.decode('utf-8') if isinstance(s, bytes) else s for s in exits}

    def on_ticks(self, ws, ticks):
        """ULTRA HOT PATH: Scanning 1700 stocks in pure RAM speed"""
        now = dt.now(IST)
        bucket = now.replace(second=0, microsecond=0)
        
        # Summary heartbeat in background (10s)
        if time.time() - self.last_summary_time > 10:
            self.r.set("algo:data:heartbeat", int(now.timestamp()), ex=20)
            self.last_summary_time = time.time()

        for tick in ticks:
            token = tick.get('instrument_token')
            stock = self.stocks.get(token)
            if not stock or stock['symbol'] in self.banned_set: continue

            ltp = tick['last_price']
            vol = tick.get('volume_traded', 0)
            stock['last_ltp'] = ltp

            # 1. EXIT MONITORING (Priority)
            if stock['status'] == 'OPEN':
                if stock['symbol'] in self.manual_exit_set:
                    self._fire_hft_order(token, 'EXIT', ltp, 0, "MANUAL_EXIT")
                    self.manual_exit_set.discard(stock['symbol']) # Local set update
                    continue
                self._manage_exit_and_tsl(token, ltp)
                continue

            # 2. TRIGGER WATCHING
            if stock['status'] == 'TRIGGER_WATCH':
                # Note: We skip the 360s timer check here to save CPU. 
                # Background cleaner handles this every 1 second.
                if stock['side_latch'] == 'BULL' and ltp > stock['trigger_px']:
                    self._fire_hft_order(token, 'BUY', ltp, stock['stop_base'], "BULL_BREAKOUT")
                elif stock['side_latch'] == 'BEAR' and ltp < stock['trigger_px']:
                    self._fire_hft_order(token, 'SELL', ltp, stock['stop_base'], "BEAR_BREAKDOWN")
                continue

            # 3. CANDLE AGGREGATION
            if stock['candle'] and stock['candle']['bucket'] != bucket:
                self._analyze_candle_logic(token, stock['candle'])
                stock['candle'] = {'bucket': bucket, 'open': ltp, 'high': ltp, 'low': ltp, 'close': ltp, 'volume': 0}
            elif not stock['candle']:
                stock['candle'] = {'bucket': bucket, 'open': ltp, 'high': ltp, 'low': ltp, 'close': ltp, 'volume': 0}
            else:
                c = stock['candle']
                c['high'] = max(c['high'], ltp); c['low'] = min(c['low'], ltp); c['close'] = ltp
                if stock['last_vol'] > 0: c['volume'] += max(0, vol - stock['last_vol'])
            
            stock['last_vol'] = vol

    def _analyze_candle_logic(self, token, candle):
        stock = self.stocks[token]
        if stock['status'] != 'PENDING': return

        if self.engine_live['bull'] and candle['open'] < stock['prev_high'] < candle['close']:
            if self._is_vol_qualified(token, candle, 'bull'):
                stock['status'] = 'TRIGGER_WATCH'; stock['side_latch'] = 'BULL'
                stock['trigger_px'] = candle['high'] * 1.0001
                stock['trigger_at'] = dt.now(IST)
                stock['stop_base'] = stock['prev_high'] if (candle['high'] - candle['low'])/candle['close'] > 0.007 else candle['low']

        elif self.engine_live['bear'] and candle['open'] > stock['prev_low'] > candle['close']:
            if self._is_vol_qualified(token, candle, 'bear'):
                stock['status'] = 'TRIGGER_WATCH'; stock['side_latch'] = 'BEAR'
                stock['trigger_px'] = candle['low'] * 0.9999
                stock['trigger_at'] = dt.now(IST)
                stock['stop_base'] = stock['prev_low'] if (candle['high'] - candle['low'])/candle['close'] > 0.007 else candle['high']

    def _is_vol_qualified(self, token, candle, side):
        stock = self.stocks[token]
        matrix = self.config[side]['vol_matrix']
        if not matrix: return False
        c_vol, c_close, s_sma = candle['volume'], candle['close'], stock['sma']
        for level in matrix:
            try:
                if s_sma >= float(level.get('min_sma_avg', 0)) and \
                   c_vol >= (s_sma * float(level.get('sma_multiplier', 1))) and \
                   (c_vol * c_close) / 10000000.0 >= float(level.get('min_vol_price_cr', 0)):
                    return True
            except: continue
        return False

    def _manage_exit_and_tsl(self, token, ltp):
        trade = self.open_trades.get(token)
        if not trade: return
        if trade['side'] == 'BUY':
            if ltp >= (trade['target'] * 1.0002) or ltp <= (trade['sl'] * 0.9998):
                self._fire_hft_order(token, 'SELL', ltp, 0, "BULL_EXIT")
                return
            profit = ltp - trade['entry_px']
            if profit >= trade['step']:
                new_sl = trade['entry_px'] + ((floor(profit / trade['step']) - 1) * trade['step'])
                if new_sl > trade['sl']: trade['sl'] = round(new_sl * 20) / 20
        elif trade['side'] == 'SELL':
            if ltp <= (trade['target'] * 0.9998) or ltp >= (trade['sl'] * 1.0002):
                self._fire_hft_order(token, 'BUY', ltp, 0, "BEAR_EXIT")
                return
            profit = trade['entry_px'] - ltp
            if profit >= trade['step']:
                new_sl = trade['entry_px'] - ((floor(profit / trade['step']) - 1) * trade['step'])
                if new_sl < trade['sl']: trade['sl'] = round(new_sl * 20) / 20

    def _fire_hft_order(self, token, side, price, stop_base, reason):
        """Atomic handoff to async queue"""
        stock = self.stocks[token]
        stock['status'] = 'EXECUTING'
        asyncio.run_coroutine_threadsafe(self._async_kite_execute(token, side, price, stop_base, reason), self.loop)

    async def _async_kite_execute(self, token, side, price, stop_base, reason):
        """Background Worker: Kite API logic and persistence"""
        stock = self.stocks[token]
        config_label = 'bull' if ('BULL' in reason or side == 'BUY') else 'bear'
        cfg = self.config[config_label]
        
        try:
            if "EXIT" in reason:
                if token not in self.open_trades:
                    stock['status'] = 'PENDING'; return
                qty = self.open_trades[token]['qty']
                side = 'SELL' if self.open_trades[token]['side'] == 'BUY' else 'BUY'
            else:
                # --- ATOMIC DUAL REDIS CHECK ---
                g_key = f"hft:count:{self.user_id}:{config_label}"
                s_key = f"hft:symbol_brk:{self.user_id}:{stock['symbol']}"
                
                # Single Redis RTT to check and increment both limits
                if self.r.eval(LUA_INC_DUAL_LIMIT, 2, g_key, s_key, cfg['max_total'], cfg['max_per_stock']) == -1:
                    logger.warning(f"LIMIT BLOCKED: {stock['symbol']}")
                    stock['status'] = 'PENDING'; return

                # Calculate Quantity and setup provisional Target/SL
                risk_tier = cfg['risk_tiers'][min(stock['stock_trades'], 2)]
                risk_val = abs(price - stop_base)
                qty = max(1, int(floor(risk_tier / risk_val))) if risk_val > 0 else 1

                # PRE-EMPTIVE STATE UPDATE (Zero-latency monitoring for next tick)
                stock['status'] = 'OPEN'; stock['stock_trades'] += 1
                self.open_trades[token] = self._setup_provisional_trade(side, price, stop_base, cfg)

            # Place Kite Order
            oid = self.kite.place_order(tradingsymbol=stock['symbol'], exchange='NSE', transaction_type=side, quantity=qty, order_type='MARKET', product='MIS', variety='regular')
            
            # Slippage management
            actual_px = price
            await asyncio.sleep(0.3)
            try:
                hist = self.kite.order_history(oid)
                if hist[-1]['status'] == 'COMPLETE': actual_px = float(hist[-1]['average_price'])
            except: pass
            
            if "EXIT" not in reason:
                self._finalize_trade_data(token, actual_px, qty, oid, stop_base, cfg)
            else:
                stock['status'] = 'CLOSED'; self.open_trades.pop(token, None)

            # NON-BLOCKING DB PUSH
            await self.db_queue.put({'symbol': stock['symbol'], 'side': side, 'price': actual_px, 'qty': qty, 'oid': oid, 'reason': reason})

        except Exception as e:
            logger.error(f"API ERROR: {e}"); stock['status'] = 'PENDING'

    def _setup_provisional_trade(self, side, price, stop_base, cfg):
        risk = abs(price - stop_base)
        return {
            'side': side, 'entry_px': price, 'sl': stop_base, 'qty': 0,
            'target': price + (risk * cfg['rr']) if side == 'BUY' else price - (risk * cfg['rr']),
            'step': risk * cfg['tsl']
        }

    def _finalize_trade_data(self, token, actual_px, qty, oid, stop_base, cfg):
        t = self.open_trades[token]
        risk = abs(actual_px - stop_base)
        t.update({
            'entry_px': actual_px, 'qty': qty, 'oid': oid,
            'target': actual_px + (risk * cfg['rr']) if t['side'] == 'BUY' else actual_px - (risk * cfg['rr']),
            'step': risk * cfg['tsl']
        })

    async def background_workers(self):
        """Management layer: Refresh settings and clean triggers"""
        asyncio.create_task(hft_db_sync_worker(self.db_queue))
        while True:
            try:
                self._sync_dashboard_params()
                
                # Cleanup expired triggers (O(N) background only)
                now = dt.now(IST)
                for s in self.stocks.values():
                    if s['status'] == 'TRIGGER_WATCH' and s['trigger_at'] and (now - s['trigger_at']).total_seconds() > 360:
                        s['status'] = 'PENDING'
                
                close_old_connections()
                await asyncio.sleep(1)
            except: pass

    def run(self):
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True).start()
        asyncio.run_coroutine_threadsafe(self.background_workers(), self.loop)
        self.kws.on_connect = self.on_connect
        self.kws.on_ticks = self.on_ticks
        self.kws.connect(threaded=True)
        while True: time.sleep(1)