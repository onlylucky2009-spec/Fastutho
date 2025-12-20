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
    help = 'Nexus 1: Fully Redis Optimized Breakout Engine with Immediate Monitoring'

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
        
        # 1. Auth & API Initialization
        self.acc = Account.objects.get(user__id=user_id)
        if not self.acc.access_token:
            raise Exception("Access Token missing! Login via Dashboard first.")
            
        self.kite = KiteConnect(api_key=self.acc.api_key)
        self.kite.set_access_token(self.acc.access_token)
        self.kws = KiteTicker(self.acc.api_key, self.acc.access_token)
        
        # 2. Communication Queues
        self.db_queue = asyncio.Queue()
        
        # 3. ZERO-LATENCY RAM STATE
        self.stocks = {}        
        self.open_trades = {}   
        self.config = {}        
        self.banned_set = set()
        self.manual_exit_set = set() 
        self.engine_live = {'bull': False, 'bear': False}
        
        self.last_summary_time = time.time()
        
        # Build initial cache and sync persistence counters
        self._load_morning_cache()
        self._sync_dashboard_params()

    def _load_morning_cache(self):
        """Pre-loads 1700+ stocks into RAM and syncs trade counters from Redis"""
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

            # Recover existing trade count so we respect 'per-stock' limit after restarts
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
        logger.info(f"RAM READY: {len(self.stocks)} stocks cached.")

    def _sync_dashboard_params(self):
        """Batch-syncs Redis settings into RAM (Decoupled from scanning loop)"""
        for side in ['bull', 'bear']:
            raw = self.r.get(f"algo:settings:{side}")
            data = json.loads(raw) if raw else {}
            
            self.config[side] = {
                'max_total': int(data.get('total_trades', 5)),
                'max_per_stock': int(data.get('trades_per_stock', 2)),
                'rr': float(data.get('risk_reward', '1:2').split(':')[1]) if ':' in str(data.get('risk_reward', '')) else 2.0,
                'tsl': float(data.get('trailing_sl', '1:1.5').split(':')[1]) if ':' in str(data.get('trailing_sl', '')) else 1.5,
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
        
        # Batch Fetch Manual Exits (O(1) lookup in loop)
        exits = self.r.smembers("algo:active_manual_exits")
        self.manual_exit_set = {s.decode('utf-8') if isinstance(s, bytes) else s for s in exits}

    def on_connect(self, ws, response):
        """RESTORED: WebSocket connection handler for subscription"""
        logger.info("Ticker Connected: Subscribing to instruments...")
        tokens = list(self.stocks.keys())
        ws.subscribe(tokens)
        ws.set_mode(ws.MODE_FULL, tokens)

    def on_ticks(self, ws, ticks):
        """ULTRA HOT PATH: Zero-blocking price monitoring"""
        now = dt.now(IST)
        bucket = now.replace(second=0, microsecond=0)
        
        # Heartbeat monitoring
        if time.time() - self.last_summary_time > 10:
            self.r.set("algo:data:heartbeat", int(now.timestamp()), ex=20)
            self.last_summary_time = time.time()

        for tick in ticks:
            token = tick['instrument_token']; stock = self.stocks.get(token)
            if not stock or stock['symbol'] in self.banned_set: continue

            ltp = tick['last_price']
            vol = tick.get('volume_traded', 0)
            stock['last_ltp'] = ltp

            # 1. EXIT/TRAILING MONITORING
            if stock['status'] == 'OPEN':
                if stock['symbol'] in self.manual_exit_set:
                    self._fire_hft_order(token, 'EXIT', ltp, 0, "MANUAL_EXIT")
                    self.manual_exit_set.discard(stock['symbol']) 
                    continue
                self._manage_exit_and_tsl(token, ltp)
                continue

            # 2. TRIGGER WATCHING
            if stock['status'] == 'TRIGGER_WATCH':
                if stock['side_latch'] == 'BULL' and ltp > stock['trigger_px']:
                    self._fire_hft_order(token, 'BUY', ltp, stock['stop_base'], "BULL_BREAKOUT")
                elif stock['side_latch'] == 'BEAR' and ltp < stock['trigger_px']:
                    self._fire_hft_order(token, 'SELL', ltp, stock['stop_base'], "BEAR_BREAKDOWN")
                continue

            # 3. CANDLE BUILDING (Pure Math)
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

        # Bull Breakout Candidate
        if self.engine_live['bull'] and candle['open'] < stock['prev_high'] < candle['close']:
            if self._is_vol_qualified(token, candle, 'bull'):
                stock['status'] = 'TRIGGER_WATCH'; stock['side_latch'] = 'BULL'
                stock['trigger_px'] = candle['high'] * 1.0001
                stock['trigger_at'] = dt.now(IST)
                stock['stop_base'] = stock['prev_high'] if (candle['high'] - candle['low'])/candle['close'] > 0.007 else candle['low']

        # Bear Breakdown Candidate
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
        """Non-blocking handoff to async worker"""
        stock = self.stocks[token]
        stock['status'] = 'EXECUTING'
        asyncio.run_coroutine_threadsafe(self._async_kite_execute(token, side, price, stop_base, reason), self.loop)

    async def _async_kite_execute(self, token, side, price, stop_base, reason):
        """Background Worker: Handles API delays and SL persistence"""
        stock = self.stocks[token]
        label = 'bull' if ('BULL' in reason or side == 'BUY') else 'bear'
        cfg = self.config[label]
        
        try:
            if "EXIT" in reason:
                if token not in self.open_trades: return
                qty = self.open_trades[token]['qty']
                side = 'SELL' if self.open_trades[token]['side'] == 'BUY' else 'BUY'
            else:
                # --- ATOMIC REDIS LIMIT CHECK ---
                g_key = f"hft:count:{self.user_id}:{label}"
                s_key = f"hft:symbol_brk:{self.user_id}:{stock['symbol']}"
                
                if self.r.eval(LUA_INC_DUAL_LIMIT, 2, g_key, s_key, cfg['max_total'], cfg['max_per_stock']) == -1:
                    stock['status'] = 'PENDING'; return

                # Tiered Risk Logic
                risk_tier = cfg['risk_tiers'][min(stock['stock_trades'], 2)]
                risk_val = abs(price - stop_base)
                qty = max(1, int(floor(risk_tier / risk_val))) if risk_val > 0 else 1

                # PROVISIONAL MONITORING: Start looking for SL/Target immediately on next tick
                stock['status'] = 'OPEN'; stock['stock_trades'] += 1
                self.open_trades[token] = self._setup_provisional_trade(side, price, stop_base, cfg)

            # API EXECUTION
            oid = self.kite.place_order(tradingsymbol=stock['symbol'], exchange='NSE', transaction_type=side, quantity=qty, order_type='MARKET', product='MIS', variety='regular')
            
            # Slippage & Persistence Logic
            actual_px = price
            await asyncio.sleep(0.3)
            try:
                hist = self.kite.order_history(oid)
                if hist[-1]['status'] == 'COMPLETE': actual_px = float(hist[-1]['average_price'])
            except: pass
            
            if "EXIT" not in reason:
                self._finalize_trade_data(token, actual_px, qty, oid, stop_base, cfg)
                # Persist to Redis (Heroku crash protection)
                self.r.set(f"hft:brk_active:{self.user_id}:{token}", json.dumps(self.open_trades[token]), ex=36000)
            else:
                stock['status'] = 'CLOSED'; self.open_trades.pop(token, None)
                self.r.delete(f"hft:brk_active:{self.user_id}:{token}")

            # Async DB Write
            await self.db_queue.put({'symbol': stock['symbol'], 'side': side, 'price': actual_px, 'qty': qty, 'oid': oid, 'reason': reason, 'sl': stop_base})

        except Exception as e:
            logger.error(f"KITE API ERR: {e}"); stock['status'] = 'PENDING'

    def _setup_provisional_trade(self, side, price, stop_base, cfg):
        risk = abs(price - stop_base)
        return {
            'side': side, 'entry_px': price, 'sl': stop_base, 'qty': 0,
            'target': price + (risk * cfg['rr']) if side == 'BUY' else price - (risk * cfg['rr']),
            'step': risk * cfg['tsl']
        }

    def _finalize_trade_data(self, token, actual_px, qty, oid, stop_base, cfg):
        if token not in self.open_trades: return
        t = self.open_trades[token]
        risk = abs(actual_px - stop_base)
        t.update({
            'entry_px': actual_px, 'qty': qty, 'oid': oid,
            'target': actual_px + (risk * cfg['rr']) if t['side'] == 'BUY' else actual_px - (risk * cfg['rr']),
            'step': risk * cfg['tsl']
        })

    async def background_workers(self):
        """Management thread: Refreshes settings and cleans expired triggers"""
        # asyncio.create_task(hft_db_sync_worker(self.db_queue))
        asyncio.create_task(hft_db_sync_worker(self.db_queue, self.user_id))
        while True:
            try:
                self._sync_dashboard_params()
                
                # Cleanup TRIGGER_WATCH expiry (Background only)
                now = dt.now(IST)
                for s in self.stocks.values():
                    if s['status'] == 'TRIGGER_WATCH' and s['trigger_at'] and (now - s['trigger_at']).total_seconds() > 360:
                        s['status'] = 'PENDING'
                
                close_old_connections()
                await asyncio.sleep(1)
            except: pass

    def run(self):
        """Engine startup execution with connection handler assignment"""
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True).start()
        asyncio.run_coroutine_threadsafe(self.background_workers(), self.loop)
        
        # Method assignment fix
        self.kws.on_connect = self.on_connect
        self.kws.on_ticks = self.on_ticks
        self.kws.connect(threaded=True)
        
        while True: time.sleep(1)