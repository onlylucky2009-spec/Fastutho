# import json
# import logging
# from django.contrib import admin
# from .models import (
#     Account, BannedSymbol,
#     CashBreakoutTrade, CashBreakdownTrade,
#     MomentumBullTrade, MomentumBearTrade
# )
# from .hft_utils import get_redis_client

# logger = logging.getLogger("AdminSync")

# # Redis Keys for HFT Engines
# KEY_BULL_SETTINGS = "algo:settings:bull"
# KEY_BEAR_SETTINGS = "algo:settings:bear"
# KEY_MOM_BULL_SETTINGS = "algo:settings:mom_bull"
# KEY_MOM_BEAR_SETTINGS = "algo:settings:mom_bear"

# @admin.register(Account)
# class AccountAdmin(admin.ModelAdmin):
#     list_display = ('user', 'is_master', 'breakout_max_trades', 'updated_at')
#     list_editable = ('is_master',) 
#     search_fields = ('user__username', 'api_key')
    
#     fieldsets = (
#         ('User & Auth', {
#             'fields': ('user', 'is_master', 'api_key', 'api_secret', 'access_token')
#         }),
#         ('Nexus 1: Breakout (Bull)', {
#             'fields': (
#                 'breakout_start_time', 'breakout_end_time', 
#                 'breakout_max_trades', 'bull_volume_settings_json'
#             )
#         }),
#         ('Nexus 1: Breakdown (Bear)', {
#             'fields': (
#                 'breakdown_start_time', 'breakdown_end_time', 
#                 'breakdown_max_trades', 'bear_volume_settings_json'
#             )
#         }),
#         ('Nexus 2: Momentum', {
#             'fields': (
#                 'momentum_max_trades', 
#                 'mom_bull_volume_settings', 'mom_bear_volume_settings'
#             )
#         }),
#     )

#     def save_model(self, request, obj, form, change):
#         """
#         SYNCED: Saves to Postgres AND updates Redis RAM for HFT Engines.
#         """
#         super().save_model(request, obj, form, change)
#         r = get_redis_client()
#         if hasattr(r, 'is_mock'): return

#         def fmt(t): return t.strftime('%H:%M') if t else "09:15"

#         try:
#             # 1. Update Breakout Bull
#             r.set(KEY_BULL_SETTINGS, json.dumps({
#                 'total_trades': obj.breakout_max_trades,
#                 'start_time': fmt(obj.breakout_start_time),
#                 'end_time': fmt(obj.breakout_end_time),
#                 'volume_criteria': obj.bull_volume_settings_json
#             }))
            
#             # 2. Update Breakout Bear
#             r.set(KEY_BEAR_SETTINGS, json.dumps({
#                 'total_trades': obj.breakdown_max_trades,
#                 'start_time': fmt(obj.breakdown_start_time),
#                 'end_time': fmt(obj.breakdown_end_time),
#                 'volume_criteria': obj.bear_volume_settings_json
#             }))

#             # 3. Update Momentum Bull (FIXED: Added full structure)
#             r.set(KEY_MOM_BULL_SETTINGS, json.dumps({
#                 'max_total': obj.momentum_max_trades,
#                 'start_time': fmt(obj.breakout_start_time), # Momentum usually follows breakout window
#                 'end_time': fmt(obj.breakout_end_time),
#                 'volume_criteria': obj.mom_bull_volume_settings
#             }))

#             # 4. Update Momentum Bear (FIXED: Added full structure)
#             r.set(KEY_MOM_BEAR_SETTINGS, json.dumps({
#                 'max_total': obj.momentum_max_trades,
#                 'start_time': fmt(obj.breakdown_start_time),
#                 'end_time': fmt(obj.breakdown_end_time),
#                 'volume_criteria': obj.mom_bear_volume_settings
#             }))

#             logger.info(f"Admin Sync: Redis RAM updated for user {obj.user.username}")
#         except Exception as e:
#             logger.error(f"Redis Sync failed: {e}")

# @admin.register(BannedSymbol)
# class BannedSymbolAdmin(admin.ModelAdmin):
#     list_display = ('symbol', 'reason', 'created_at')
#     search_fields = ('symbol',)

# class TradeAdmin(admin.ModelAdmin):
#     # Added SL/Target to list_display for monitoring
#     list_display = ('symbol', 'status', 'entry_price', 'qty', 'sl_price', 'target_price', 'pnl', 'created_at')
#     list_filter = ('status', 'created_at')
#     search_fields = ('symbol', 'order_id')
#     readonly_fields = ('created_at', 'updated_at', 'order_id')

# admin.site.register(CashBreakoutTrade, TradeAdmin)
# admin.site.register(CashBreakdownTrade, TradeAdmin)
# admin.site.register(MomentumBullTrade, TradeAdmin)
# admin.site.register(MomentumBearTrade, TradeAdmin)
import json
import logging
from django.contrib import admin
from .models import (
    Account, BannedSymbol,
    CashBreakoutTrade, CashBreakdownTrade,
    MomentumBullTrade, MomentumBearTrade
)
from .hft_utils import get_redis_client

logger = logging.getLogger("AdminSync")

@admin.register(Account)
class AccountAdmin(admin.ModelAdmin):
    """
    SYNCED ADMIN: Ensure settings changed here reflect on Dashboard 
    and HFT Engines without resetting other parameters.
    """
    list_display = ('user', 'is_master', 'breakout_max_trades', 'updated_at')
    list_editable = ('is_master',) 
    search_fields = ('user__username', 'api_key')
    
    fieldsets = (
        ('User & Auth', {
            'fields': ('user', 'is_master', 'api_key', 'api_secret', 'access_token')
        }),
        ('Nexus 1: Breakout (Bull)', {
            'fields': (
                'breakout_start_time', 'breakout_end_time', 
                'breakout_max_trades', 'bull_volume_settings_json'
            )
        }),
        ('Nexus 1: Breakdown (Bear)', {
            'fields': (
                'breakdown_start_time', 'breakdown_end_time', 
                'breakdown_max_trades', 'bear_volume_settings_json'
            )
        }),
        ('Nexus 2: Momentum', {
            'fields': (
                'momentum_max_trades', 
                'mom_bull_volume_settings', 'mom_bear_volume_settings'
            )
        }),
    )

    def save_model(self, request, obj, form, change):
        """
        Smart Save: Merges Admin fields with existing Dashboard JSON 
        to prevent data loss in Redis.
        """
        # 1. Pehle Database mein save karein
        super().save_model(request, obj, form, change)
        
        r = get_redis_client()
        if hasattr(r, 'is_mock'):
            logger.warning("Redis is MOCKED. Skipping HFT sync.")
            return

        def fmt(t): return t.strftime('%H:%M') if t else "09:15"

        # Smart Merge Helper: Pura JSON update karta hai bina existing keys ko udaye
        def sync_engine_redis(engine_type, current_json, max_trades, s_time, e_time):
            # Agar DB mein already data hai toh use base lo, warna empty dict
            base_config = current_json if isinstance(current_json, dict) else {}
            
            # Admin fields ko JSON ke andar update karein
            # (In keys ke naam wahi hain jo Dashboard and Engine expect karte hain)
            base_config.update({
                'total_trades': max_trades,
                'start_time': fmt(s_time),
                'end_time': fmt(e_time),
            })
            
            # Volume matrix agar Admin JSON box mein hai toh wo use hogi, 
            # warna existing base_config wali rahegi.
            
            # Final push to Redis
            r.set(f"algo:settings:{engine_type}", json.dumps(base_config))

        try:
            # Sync Breakout Engines
            sync_engine_redis('bull', obj.bull_volume_settings_json, 
                             obj.breakout_max_trades, obj.breakout_start_time, obj.breakout_end_time)
            
            sync_engine_redis('bear', obj.bear_volume_settings_json, 
                             obj.breakdown_max_trades, obj.breakdown_start_time, obj.breakdown_end_time)

            # Sync Momentum Engines
            # (Note: Momentum usually uses same window or individual logic)
            sync_engine_redis('mom_bull', obj.mom_bull_volume_settings, 
                             obj.momentum_max_trades, obj.breakout_start_time, obj.breakout_end_time)

            sync_engine_redis('mom_bear', obj.mom_bear_volume_settings, 
                             obj.momentum_max_trades, obj.breakdown_start_time, obj.breakdown_end_time)

            logger.info(f"Admin Sync Success: Broadcasted updates to Redis for {obj.user.username}")
        except Exception as e:
            logger.error(f"Redis Broadcast Failed from Admin: {e}")

@admin.register(BannedSymbol)
class BannedSymbolAdmin(admin.ModelAdmin):
    list_display = ('symbol', 'reason', 'created_at')
    search_fields = ('symbol',)
    
    def save_model(self, request, obj, form, change):
        super().save_model(request, obj, form, change)
        r = get_redis_client()
        r.sadd("algo:banned_symbols", obj.symbol.upper())

class TradeAdmin(admin.ModelAdmin):
    """Monitor live HFT trades from Admin"""
    list_display = ('symbol', 'status', 'entry_price', 'qty', 'sl_price', 'target_price', 'pnl', 'created_at')
    list_filter = ('status', 'created_at')
    search_fields = ('symbol', 'order_id')
    readonly_fields = ('created_at', 'updated_at', 'order_id')

# Registrations
admin.site.register(CashBreakoutTrade, TradeAdmin)
admin.site.register(CashBreakdownTrade, TradeAdmin)
admin.site.register(MomentumBullTrade, TradeAdmin)
admin.site.register(MomentumBearTrade, TradeAdmin)