import os
from twilio.rest import Client

def send_whatsapp_alert(message, message_type='info'):
    """
    Send WhatsApp message via Twilio
    
    Args:
        message: Text message to send
        message_type: 'info', 'warning', 'critical'
    """
    try:
        # Get credentials from environment
        account_sid = os.getenv('TWILIO_ACCOUNT_SID')
        auth_token = os.getenv('TWILIO_AUTH_TOKEN')
        from_whatsapp = os.getenv('TWILIO_WHATSAPP_FROM')
        to_whatsapp = os.getenv('TWILIO_WHATSAPP_TO')
        
        if not all([account_sid, auth_token, from_whatsapp, to_whatsapp]):
            print("⚠️  WhatsApp credentials not configured")
            return False
        
        # Initialize Twilio client
        client = Client(account_sid, auth_token)
        
        # Add emoji based on message type
        emoji_map = {
            'info': 'ℹ️',
            'warning': '⚠️',
            'critical': '🚨'
        }
        
        emoji = emoji_map.get(message_type, 'ℹ️')
        formatted_message = f"{emoji} {message}"
        
        # Send message
        message = client.messages.create(
            from_=from_whatsapp,
            body=formatted_message,
            to=to_whatsapp
        )
        
        print(f"✓ WhatsApp message sent: {message.sid}")
        return True
        
    except Exception as e:
        print(f"❌ Error sending WhatsApp: {e}")
        return False

def send_air_quality_alert(avg_aq, status, hours_hazardous=0):
    """Send formatted air quality alert"""
    
    message = f"""*Air Quality Alert*

🌡️ Status: {status}
📊 Average: {avg_aq:.0f}

{'🔴 *HAZARDOUS CONDITIONS DETECTED*' if hours_hazardous > 0 else ''}
{'⏰ Hazardous hours: ' + str(hours_hazardous) if hours_hazardous > 0 else ''}

Stay safe! 🏠"""
    
    message_type = 'critical' if status == 'HAZARDOUS' else 'warning' if status in ['POOR', 'MODERATE'] else 'info'
    
    return send_whatsapp_alert(message, message_type)

def send_daily_summary_whatsapp(summary_data):
    """Send daily summary via WhatsApp"""
    
    message = f"""*Daily Air Quality Report* 📊

📅 Date: {summary_data['date']}

*Averages:*
🌡️ Temp: {summary_data['avg_temperature']:.1f}°C
💧 Humidity: {summary_data['avg_humidity']:.1f}%
🌫️ Air Quality: {summary_data['avg_air_quality']:.0f}

*24-Hour Breakdown:*
🟢 Good: {summary_data['hours_good']}h
🟡 Moderate: {summary_data['hours_moderate']}h
🟠 Poor: {summary_data['hours_poor']}h
🔴 Hazardous: {summary_data['hours_hazardous']}h

{"⚠️ *Action Required*" if summary_data['hours_hazardous'] > 3 else "✅ Overall: Acceptable"}"""
    
    return send_whatsapp_alert(message, 'info')
