import logging
import time
import pandas as pd
from datetime import datetime as dt, timedelta
import pytz

from django.core.management.base import BaseCommand
from django.conf import settings
from kiteconnect import exceptions as kite_exceptions
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from trading.models import Account
from trading.utils import get_kite

logger = logging.getLogger(__name__)
IST = pytz.timezone('Asia/Kolkata')

# Constants
FIXED_SMA_DIVISOR = 1875  # 5 days * 375 minutes per day
TARGET_SYMBOLS = ["HINDCOPPER", "ABCAPITAL", "RICOAUTO"]

class Command(BaseCommand):
    help = 'Multi-Stock Backtest: Dynamic 5-Day SMA Benchmark for HINDCOPPER, ABCAPITAL, and RICOAUTO.'

    def add_arguments(self, parser):
        parser.add_argument('--target', type=float, default=1.5, help='Target percentage gain from PDH')
        parser.add_argument('--days', type=int, default=60, help='Days of 1m data to analyze')
        parser.add_argument('--output', type=str, default='multi_stock_backtest.csv', help='Output filename')

    @retry(
        retry=retry_if_exception_type((kite_exceptions.NetworkException, kite_exceptions.DataException, Exception)),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        reraise=True
    )
    def fetch_historical(self, kite, token, interval, from_date, to_date):
        return kite.historical_data(token, from_date, to_date, interval)

    def handle(self, *args, **options):
        target_pct = options['target']
        lookback_days = options['days']
        output_file = options['output']

        # 1. Auth Setup
        master_account = Account.objects.filter(is_master=True).first() or \
                         Account.objects.filter(user__is_superuser=True).first()
        
        if not master_account:
            self.stdout.write(self.style.ERROR("No Master Account found."))
            return

        kite = get_kite(master_account)

        # 2. Get Instrument Tokens
        try:
            instruments = kite.instruments("NSE")
            symbol_token_map = {
                i['tradingsymbol']: i['instrument_token'] 
                for i in instruments if i['tradingsymbol'] in TARGET_SYMBOLS
            }
        except Exception as e:
            self.stdout.write(self.style.ERROR(f"Kite error: {e}"))
            return

        if not symbol_token_map:
            self.stdout.write(self.style.ERROR("None of the target symbols found on NSE."))
            return

        # 3. Data Fetching and Analysis Loop
        now = dt.now(IST)
        start_date_1m = now - timedelta(days=lookback_days)
        start_date_daily = start_date_1m - timedelta(days=25)
        
        all_results = []
        
        for symbol, token in symbol_token_map.items():
            self.stdout.write(f"Processing {symbol} for {lookback_days} days...")
            
            try:
                day_records = self.fetch_historical(kite, token, 'day', start_date_daily, now)
                time.sleep(0.5) # Rate limit safety
                min_records = self.fetch_historical(kite, token, 'minute', start_date_1m, now)
                
                daily_df = pd.DataFrame(day_records)
                minute_df = pd.DataFrame(min_records)
                
                # Run Analysis for this specific symbol
                symbol_results = self.perform_backtest(symbol, minute_df, daily_df, target_pct)
                all_results.extend(symbol_results)
                
            except Exception as e:
                self.stdout.write(self.style.ERROR(f"Error processing {symbol}: {e}"))
                continue

        # 5. Output Table
        if all_results:
            self.stdout.write("\n" + "="*160)
            # Table Header with Symbol Column
            header = (f"{'SYMBOL':<12} | {'DATE':<12} | {'TIME':<8} | {'PDH':<8} | {'PEAK':<8} | {'GAIN%':<6} | "
                      f"{'HIT':<4} | {'VOL':<10} | {'TO_CR':<8} | {'DAY_SMA':<8} | {'MULT'}")
            self.stdout.write(header)
            self.stdout.write("-" * 160)
            
            # Sort results by date for better readability
            all_results.sort(key=lambda x: (x['Date'], x['Symbol']))
            
            for r in all_results:
                hit_str = "YES" if r['Target_Met'] else "NO"
                row = (
                    f"{r['Symbol']:<12} | {r['Date']:<12} | {r['Breakout_Time']:<8} | {r['PDH']:<8.2f} | "
                    f"{r['Day_Peak']:<8.2f} | {r['Max_Gain_Pct']:<5.2f}% | {hit_str:<4} | "
                    f"{r['Breakout_Volume']:<10} | {r['Turnover_Cr']:<8.2f} | "
                    f"{r['Dynamic_SMA']:<8} | {r['Vol_Multiple']:<5.2f}x"
                )
                self.stdout.write(row)
            self.stdout.write("="*160 + "\n")

            # Save to CSV
            pd.DataFrame(all_results).to_csv(output_file, index=False)
            self.stdout.write(self.style.SUCCESS(f"Full data saved to {output_file}"))
        else:
            self.stdout.write(self.style.WARNING("No breakout events detected for any symbol."))

    def perform_backtest(self, symbol, minute_df, daily_df, target_pct):
        # Normalize DataFrames
        minute_df.columns = [c.strip().lower() for c in minute_df.columns]
        daily_df.columns = [c.strip().lower() for c in daily_df.columns]
        
        daily_df['date_only'] = pd.to_datetime(daily_df['date']).dt.date
        minute_df['timestamp'] = pd.to_datetime(minute_df['date'])
        minute_df['date_only'] = minute_df['timestamp'].dt.date
        
        unique_backtest_dates = sorted(minute_df['date_only'].unique())
        all_daily_dates = sorted(daily_df['date_only'].unique())
        results = []

        for curr_date in unique_backtest_dates:
            # A. Calculate Dynamic Context for this Day
            try:
                curr_idx = all_daily_dates.index(curr_date)
                if curr_idx < 5: continue 
                
                # Get last 5 TRADING days
                lookback_dates = all_daily_dates[curr_idx-5 : curr_idx]
                pdh_date = all_daily_dates[curr_idx - 1]
                
                # Calculate SMA: (Sum of Volume of last 5 days) / 1875
                vol_sum = daily_df[daily_df['date_only'].isin(lookback_dates)]['volume'].sum()
                dynamic_sma = int(vol_sum / FIXED_SMA_DIVISOR)
                
                # Previous Day High
                pdh = daily_df[daily_df['date_only'] == pdh_date]['high'].values[0]
            except (ValueError, IndexError):
                continue

            # B. Intraday Loop for Breakouts
            day_data = minute_df[minute_df['date_only'] == curr_date].copy().reset_index(drop=True)
            target_price = pdh * (1 + target_pct / 100)
            is_above_pdh = False 

            for idx, candle in day_data.iterrows():
                if not is_above_pdh and candle['high'] > pdh:
                    is_above_pdh = True
                    
                    peak_forward = day_data.iloc[idx:]['high'].max()
                    
                    results.append({
                        'Symbol': symbol,
                        'Date': curr_date.strftime('%Y-%m-%d'),
                        'Breakout_Time': candle['timestamp'].strftime('%H:%M'),
                        'PDH': round(pdh, 2),
                        'Dynamic_SMA': dynamic_sma,
                        'Breakout_Volume': int(candle['volume']),
                        'Vol_Multiple': round(candle['volume'] / dynamic_sma, 2) if dynamic_sma > 0 else 0,
                        'Turnover_Cr': round((candle['volume'] * candle['close']) / 10000000.0, 4),
                        'Day_Peak': round(peak_forward, 2),
                        'Max_Gain_Pct': round(((peak_forward - pdh) / pdh) * 100, 2),
                        'Target_Met': peak_forward >= target_price
                    })

                elif is_above_pdh and candle['close'] <= pdh:
                    is_above_pdh = False
                    
        return results