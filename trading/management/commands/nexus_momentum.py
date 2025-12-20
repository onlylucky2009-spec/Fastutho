import json
import redis
import asyncio
import threading
import logging
import sys
import time
from datetime import datetime as dt, time as dt_time
from math import floor
import pytz

from django.core.management.base import BaseCommand
from django.db import close_old_connections
from django.conf import settings
from kiteconnect import KiteTicker, KiteConnect

from trading.models import Account
from trading.hft_utils import get_redis_client, LUA_INC_DUAL_LIMIT, hft_db_sync_worker

# --- Logging Setup ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("Nexus_Momentum")
IST = pytz.timezone("Asia/Kolkata")

class Command(BaseCommand):
    help = 'Nexus 2: Momentum Engine + Volume Matrix + Redis Persistence'

    def add_arguments(self, parser):
        parser.add_argument('--user_id', type=int, default=1)

    def handle(self, *args, **options):
        user_id = options['user_id']
        try:
            engine = MomentumNexus(user_id=user_id)
            engine.run()
        except Exception as e:
            logger.error(f"MOMENTUM CRITICAL ERROR: {e}", exc_info=True)

class MomentumNexus:
    def __init__(self, user_id):
        self.user_id = user_id
        self.r = get_redis_client()
        
        self.acc = Account.objects.get(user__id=user_id)
        self.kite = KiteConnect(api_key=self.acc.api_key)
        self.kite.set_access_token(self.acc.access_token)
        self.kws = KiteTicker(self.acc.api_key, self.acc.access_token)
        
        # --- STATE CONTAINERS ---
        self.stocks = {}        
        self.open_trades = {}   
        self.config = {}        
        self.manual_exit_set = set()
        self.db_queue = asyncio.Queue()
        
        self.last_summary_time = time.time()
        self.range_persisted_today = False
        
        # Initialization Sequence
        self._load_morning_seeds()
        self._recover_state_from_redis() 
        self._sync_dashboard_params()

    def _load_morning_seeds(self):
        """Build RAM state for 1700+ stocks"""
        instr_map = json.loads(self.r.get('instrument_map') or '{}')
        sma_map = self.r.hgetall('algo:fixed_vol_sma')
        universe = set(settings.STOCK_INDEX_MAPPING.keys())
        
        for symbol in universe:
            token_str = next((t for t, d in instr_map.items() if d['symbol'] == symbol), None)
            if not token_str: continue
            token = int(token_str)
            self.stocks[token] = {
                'symbol': symbol,
                'hi': 0.0, 'lo': 0.0, 
                'sma': float(sma_map.get(symbol, 0)),
                'status': 'WAITING', 
                'last_ltp': 0.0,
                'last_vol': 0,
                'stock_trades': 0,
                'candle_915': None # {volume, close}
            }
        logger.info(f"MOM SEEDS: {len(self.stocks)} stocks loaded.")

    def _recover_state_from_redis(self):
        """Failsafe: Recover Ranges and Active Trades if Engine restarts"""
        logger.info("RECOVERY: Syncing with Redis state...")
        
        # 1. Recover Ranges (If restart happens after 9:16)
        for token, stock in self.stocks.items():
            range_data = self.r.get(f"hft:mom_range:{token}")
            if range_data:
                data = json.loads(range_data)
                stock['hi'] = data['hi']
                stock['lo'] = data['lo']
                stock['candle_915'] = data.get('candle_915')
                self.range_persisted_today = True

        # 2. Recover Active Trades
        trade_pattern = f"hft:mom_active:{self.user_id}:*"
        for key in self.r.keys(trade_pattern):
            try:
                token = int(key.split(':')[-1])
                trade_data = json.loads(self.r.get(key))
                if token in self.stocks:
                    self.open_trades[token] = trade_data
                    self.stocks[token]['status'] = 'OPEN'
            except: pass
            
        # 3. Recover Counter Persistence
        for token, stock in self.stocks.items():
            count = self.r.get(f"hft:symbol_mom:{self.user_id}:{stock['symbol']}")
            stock['stock_trades'] = int(count) if count else 0

    def _sync_dashboard_params(self):
        """Management layer: Runs in background every few seconds"""
        for side in ['mom_bull', 'mom_bear']:
            raw = self.r.get(f"algo:settings:{side}")
            data = json.loads(raw) if raw else {}
            
            rr = float(data.get('risk_reward', '1:2').split(':')[1]) if ':' in str(data.get('risk_reward', '')) else 2.0
            tsl = float(data.get('trailing_sl', '1:1.5').split(':')[1]) if ':' in str(data.get('trailing_sl', '')) else 1.5
            
            self.config[side] = {
                'max_total': int(data.get('max_trades', 3)),
                'max_per_stock': int(data.get('trades_per_stock', 1)),
                'sl_pct': float(data.get('stop_loss_pct', 0.5)) / 100.0,
                'rr': rr, 'tsl': tsl,
                'risk_flat': float(data.get('risk_per_trade', 2000)),
                'vol_matrix': data.get('volume_criteria', []) 
            }
        
        self.engine_live = {
            'mom_bull': self.r.get("algo:engine:mom_bull:enabled") == "1",
            'mom_bear': self.r.get("algo:engine:mom_bear:enabled") == "1"
        }
        
        # Batch Manual Exits
        exits = self.r.smembers("algo:active_manual_exits")
        self.manual_exit_set = {s.decode('utf-8') if isinstance(s, bytes) else s for s in exits}

    def on_connect(self, ws, response):
        """WebSocket connect hone par confirmation aur subscription"""
        logger.info("WebSocket Info: Successfully connected to Kite Ticker.")
        tokens = list(self.stocks.keys())
        ws.subscribe(tokens)
        ws.set_mode(ws.MODE_FULL, tokens)
        logger.info(f"SUBSCRIPTION: {len(tokens)} tokens subscribed for Momentum Engine.")

    def on_ticks(self, ws, ticks):
        """ULTRA HOT PATH: No Redis calls, No blocking logic."""
        now = dt.now(IST); now_time = now.time()
        
        # Pre-calc windows for the batch
        is_building = dt_time(9, 15) <= now_time < dt_time(9, 16)
        is_entry_window = dt_time(9, 16) <= now_time < dt_time(9, 17)
        is_after_range = now_time >= dt_time(9, 16)

        for tick in ticks:
            token = tick['instrument_token']; stock = self.stocks.get(token)
            if not stock: continue
            
            ltp = tick['last_price']
            vol = tick.get('volume_traded', 0)
            stock['last_ltp'] = ltp

            # 1. EXIT MONITORING (RAM Check)
            if stock['status'] == 'OPEN':
                if stock['symbol'] in self.manual_exit_set:
                    self._fire_hft_order(token, 'EXIT', ltp, "MANUAL_EXIT")
                    self.manual_exit_set.discard(stock['symbol'])
                    continue
                self._monitor_momentum_exit(token, ltp)
                continue

            # 2. RANGE BUILDING (9:15 - 9:16)
            if is_building:
                if stock['hi'] == 0 or ltp > stock['hi']: stock['hi'] = ltp
                if stock['lo'] == 0 or ltp < stock['lo']: stock['lo'] = ltp
                
                if not stock['candle_915']: stock['candle_915'] = {'volume': 0, 'close': ltp}
                stock['candle_915']['close'] = ltp
                if stock['last_vol'] > 0: stock['candle_915']['volume'] += max(0, vol - stock['last_vol'])
                stock['last_vol'] = vol
                continue

            # 3. ENTRY TRIGGER (9:16 - 9:17)
            if is_entry_window and stock['status'] == 'WAITING':
                # Bull Check
                if self.engine_live['mom_bull'] and ltp > (stock['hi'] * 1.0001):
                    if self._is_vol_qualified(token, 'mom_bull'):
                        self._fire_hft_order(token, 'BUY', ltp, "MOM_BULL")
                
                # Bear Check
                elif self.engine_live['mom_bear'] and ltp < (stock['lo'] * 0.9999):
                    if self._is_vol_qualified(token, 'mom_bear'):
                        self._fire_hft_order(token, 'SELL', ltp, "MOM_BEAR")

    def _is_vol_qualified(self, token, side):
        """RAM only: Iterates volume matrix levels"""
        stock = self.stocks[token]
        candle = stock.get('candle_915')
        if not candle: return False
        
        matrix = self.config[side].get('vol_matrix', [])
        c_vol, c_close, s_sma = candle['volume'], candle['close'], stock['sma']

        for level in matrix:
            try:
                if s_sma >= float(level.get('min_sma_avg', 0)) and \
                   c_vol >= (s_sma * float(level.get('sma_multiplier', 1))) and \
                   (c_vol * c_close) / 10000000.0 >= float(level.get('min_vol_price_cr', 0)):
                    return True
            except: continue
        return False

    def _monitor_momentum_exit(self, token, ltp):
        trade = self.open_trades.get(token)
        if not trade: return
        
        if trade['side'] == 'BUY':
            if ltp >= (trade['target'] * 1.0002) or ltp <= (trade['sl'] * 0.9998):
                self._fire_hft_order(token, 'SELL', ltp, "MOM_EXIT")
        elif trade['side'] == 'SELL':
            if ltp <= (trade['target'] * 0.9998) or ltp >= (trade['sl'] * 1.0002):
                self._fire_hft_order(token, 'BUY', ltp, "MOM_EXIT")

    def _fire_hft_order(self, token, side, price, reason):
        stock = self.stocks[token]; stock['status'] = 'EXECUTING'
        asyncio.run_coroutine_threadsafe(self._async_execute(token, side, price, reason), self.loop)

    async def _async_execute(self, token, side, price, reason):
        """Background API logic: Blocking allowed here."""
        stock = self.stocks[token]
        config_label = 'mom_bull' if ('BULL' in reason or side == 'BUY') else 'mom_bear'
        cfg = self.config[config_label]
        
        try:
            if "EXIT" in reason:
                if token not in self.open_trades: return
                qty = self.open_trades[token]['qty']
                side = 'SELL' if self.open_trades[token]['side'] == 'BUY' else 'BUY'
            else:
                # --- ATOMIC REDIS DUAL CHECK ---
                g_key = f"hft:count:{self.user_id}:{config_label}"
                s_key = f"hft:symbol_mom:{self.user_id}:{stock['symbol']}"
                
                if self.r.eval(LUA_INC_DUAL_LIMIT, 2, g_key, s_key, cfg['max_total'], cfg['max_per_stock']) == -1:
                    stock['status'] = 'WAITING'; return

                # Calculate Qty & Pre-emptive Status
                risk_px = price * cfg['sl_pct']
                qty = max(1, int(floor(cfg['risk_flat'] / risk_px))) if risk_px > 0 else 1
                
                stock['status'] = 'OPEN'
                self.open_trades[token] = self._setup_provisional_trade(side, price, cfg)

            # Kite Place Order
            oid = self.kite.place_order(tradingsymbol=stock['symbol'], exchange='NSE', transaction_type=side, quantity=qty, order_type='MARKET', product='MIS', variety='regular')
            
            # Slippage & Persistence
            actual_px = price
            await asyncio.sleep(0.3)
            try:
                hist = self.kite.order_history(oid)
                if hist[-1]['status'] == 'COMPLETE': actual_px = float(hist[-1]['average_price'])
            except: pass
            
            if "EXIT" not in reason:
                self._finalize_trade_data(token, actual_px, qty, oid, cfg)
                # Persist trade to Redis so it survives engine crash
                self.r.set(f"hft:mom_active:{self.user_id}:{token}", json.dumps(self.open_trades[token]), ex=36000)
            else:
                stock['status'] = 'CLOSED'; self.open_trades.pop(token, None)
                self.r.delete(f"hft:mom_active:{self.user_id}:{token}")

            # Push to DB
            await self.db_queue.put({'symbol': stock['symbol'], 'side': side, 'price': actual_px, 'qty': qty, 'oid': oid, 'reason': reason})

        except Exception as e:
            logger.error(f"API ERR: {e}"); stock['status'] = 'WAITING'

    def _setup_provisional_trade(self, side, price, cfg):
        risk = price * cfg['sl_pct']
        return {
            'side': side, 'entry_px': price, 'qty': 0, 
            'sl': price - risk if side == 'BUY' else price + risk,
            'target': price + (risk * cfg['rr']) if side == 'BUY' else price - (risk * cfg['rr']),
            'step': risk * cfg['tsl']
        }

    def _finalize_trade_data(self, token, price, qty, oid, cfg):
        t = self.open_trades[token]
        risk = price * cfg['sl_pct']
        t.update({
            'entry_px': price, 'qty': qty, 'oid': oid,
            'sl': round((price - risk if t['side'] == 'BUY' else price + risk) * 20)/20,
            'target': price + (risk * cfg['rr']) if t['side'] == 'BUY' else price - (risk * cfg['rr'])
        })

    async def background_workers(self):
        """Management loop + Persistence trigger"""
        # asyncio.create_task(hft_db_sync_worker(self.db_queue))
        asyncio.create_task(hft_db_sync_worker(self.db_queue, self.user_id))
        while True:
            try:
                now_time = dt.now(IST).time()
                self._sync_dashboard_params()
                
                # Persistence: Save ranges to Redis after 9:16:05 AM
                if now_time > dt_time(9, 16, 5) and not self.range_persisted_today:
                    for t, s in self.stocks.items():
                        if s['hi'] > 0:
                            data = {'hi': s['hi'], 'lo': s['lo'], 'candle_915': s['candle_915']}
                            self.r.set(f"hft:mom_range:{t}", json.dumps(data), ex=36000)
                    self.range_persisted_today = True
                    logger.info("PERSISTENCE: 9:15 Ranges saved to Redis.")
                
                close_old_connections()
                await asyncio.sleep(1)
            except: pass

    def run(self):
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True).start()
        asyncio.run_coroutine_threadsafe(self.background_workers(), self.loop)
        self.kws.on_connect = lambda ws, res: (ws.subscribe(list(self.stocks.keys())), ws.set_mode(ws.MODE_FULL, list(self.stocks.keys())))
        self.kws.on_ticks = self.on_ticks
        self.kws.connect(threaded=True)
        while True: time.sleep(1)