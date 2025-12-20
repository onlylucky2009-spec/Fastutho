import json
from django import forms
from .models import Account
from .hft_utils import get_redis_client

class AccountForm(forms.ModelForm):
    """
    SYNCED: Kite Account settings form that broadcasts changes to Redis
    so HFT Engines (Nexus) pick up updates without a restart.
    """
    class Meta:
        model = Account
        fields = [
            'api_key', 'api_secret', 'access_token',
            'breakout_max_trades', 'breakdown_max_trades', 'momentum_max_trades',
            'breakout_start_time', 'breakout_end_time', 
            'breakdown_start_time', 'breakdown_end_time',
            'bull_volume_settings_json', 'bear_volume_settings_json',
            'mom_bull_volume_settings', 'mom_bear_volume_settings'
        ]
        
        widgets = {
            'api_key': forms.TextInput(attrs={'class': 'form-control', 'placeholder': 'Enter API Key'}),
            'api_secret': forms.PasswordInput(attrs={'class': 'form-control', 'render_value': True}),
            'access_token': forms.TextInput(attrs={'class': 'form-control', 'readonly': 'readonly'}),

            'breakout_max_trades': forms.NumberInput(attrs={'class': 'form-control'}),
            'breakdown_max_trades': forms.NumberInput(attrs={'class': 'form-control'}),
            'momentum_max_trades': forms.NumberInput(attrs={'class': 'form-control'}),

            'breakout_start_time': forms.TimeInput(attrs={'class': 'form-control', 'type': 'time'}),
            'breakout_end_time': forms.TimeInput(attrs={'class': 'form-control', 'type': 'time'}),
            'breakdown_start_time': forms.TimeInput(attrs={'class': 'form-control', 'type': 'time'}),
            'breakdown_end_time': forms.TimeInput(attrs={'class': 'form-control', 'type': 'time'}),

            'bull_volume_settings_json': forms.Textarea(attrs={'class': 'form-control font-mono', 'rows': 4}),
            'bear_volume_settings_json': forms.Textarea(attrs={'class': 'form-control font-mono', 'rows': 4}),
            'mom_bull_volume_settings': forms.Textarea(attrs={'class': 'form-control font-mono', 'rows': 4}),
            'mom_bear_volume_settings': forms.Textarea(attrs={'class': 'form-control font-mono', 'rows': 4}),
        }

    def save(self, commit=True):
        """
        Broadcasting settings to Redis whenever the model is saved via Form.
        """
        instance = super().save(commit=commit)
        if commit:
            try:
                r = get_redis_client()
                
                # Helper function to map Model fields to Redis JSON payload
                def broadcast_settings(side, total_trades, start_time, end_time, vol_settings):
                    payload = {
                        "total_trades": total_trades,
                        "start_time": start_time.strftime("%H:%M") if start_time else "09:15",
                        "end_time": end_time.strftime("%H:%M") if end_time else "15:15",
                        "volume_criteria": vol_settings
                    }
                    r.set(f"algo:settings:{side}", json.dumps(payload))

                # Update Breakout Bull
                broadcast_settings('bull', instance.breakout_max_trades, 
                                 instance.breakout_start_time, instance.breakout_end_time,
                                 instance.bull_volume_settings_json)
                
                # Update Breakout Bear
                broadcast_settings('bear', instance.breakdown_max_trades, 
                                 instance.breakdown_start_time, instance.breakdown_end_time,
                                 instance.bear_volume_settings_json)

                # Update Momentum Bull
                broadcast_settings('mom_bull', instance.momentum_max_trades, 
                                 instance.breakout_start_time, instance.breakout_end_time,
                                 instance.mom_bull_volume_settings)

                # Update Momentum Bear
                broadcast_settings('mom_bear', instance.momentum_max_trades, 
                                 instance.breakdown_start_time, instance.breakdown_end_time,
                                 instance.mom_bear_volume_settings)

            except Exception as e:
                # Log error but don't prevent DB save
                print(f"Redis Broadcast Error: {e}")
        
        return instance