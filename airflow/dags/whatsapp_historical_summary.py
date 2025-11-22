from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import pandas as pd
import pymysql
import os

# Import WhatsApp helper (we'll create this)
from utils.whatsapp_alerts import send_whatsapp_alert

# Configuration
MARIADB_HOST = os.getenv('MARIADB_HOST', 'mariadb')
MARIADB_PORT = int(os.getenv('MARIADB_PORT', 3306))
MARIADB_USER = os.getenv('MARIADB_USER', 'root')
MARIADB_PASSWORD = os.getenv('MARIADB_PASSWORD')
MARIADB_DATABASE = os.getenv('MARIADB_DATABASE', 'air_quality')

default_args = {
    'owner': 'data-engineer',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'whatsapp_historical_summary',
    default_args=default_args,
    description='Send WhatsApp summary of historical air quality data',
    schedule_interval=None,  # Manual trigger only
    start_date=days_ago(1),
    catchup=False,
    tags=['whatsapp', 'test', 'historical'],
)

def get_db_connection():
    """Get MariaDB connection"""
    return pymysql.connect(
        host=MARIADB_HOST,
        port=MARIADB_PORT,
        user=MARIADB_USER,
        password=MARIADB_PASSWORD,
        database=MARIADB_DATABASE,
        cursorclass=pymysql.cursors.DictCursor
    )

def analyze_historical_data(**context):
    """Task 1: Analyze all historical data"""
    print("="*60)
    print("TASK 1: Analyzing Historical Data")
    print("="*60)
    
    conn = get_db_connection()
    
    try:
        with conn.cursor() as cursor:
            # Get all hourly data
            sql = """
            SELECT 
                hour_timestamp,
                avg_temperature,
                avg_humidity,
                avg_air_quality
            FROM hourly_air_quality
            ORDER BY hour_timestamp DESC
            """

            
            cursor.execute(sql)
            results = cursor.fetchall()
        
        if len(results) == 0:
            print("⚠️  No historical data found in warehouse")
            return None
        
        df = pd.DataFrame(results)
        
        # Calculate statistics
        total_hours = len(df)
        first_reading = df['hour_timestamp'].min()
        last_reading = df['hour_timestamp'].max()
        
        avg_temp = df['avg_temperature'].mean()
        avg_hum = df['avg_humidity'].mean()
        avg_aq = df['avg_air_quality'].mean()
        
        max_aq = df['avg_air_quality'].max()
        min_aq = df['avg_air_quality'].min()
        
        # Categorize air quality hours
        hours_good = len(df[df['avg_air_quality'] < 400])
        hours_moderate = len(df[(df['avg_air_quality'] >= 400) & (df['avg_air_quality'] < 800)])
        hours_poor = len(df[(df['avg_air_quality'] >= 800) & (df['avg_air_quality'] < 1500)])
        hours_hazardous = len(df[df['avg_air_quality'] >= 1500])
        
        # Find worst hour
        worst_hour = df.loc[df['avg_air_quality'].idxmax()]
        best_hour = df.loc[df['avg_air_quality'].idxmin()]
        
        analysis = {
            'total_hours': total_hours,
            'first_reading': str(first_reading),
            'last_reading': str(last_reading),
            'avg_temperature': float(avg_temp),
            'avg_humidity': float(avg_hum),
            'avg_air_quality': float(avg_aq),
            'max_air_quality': float(max_aq),
            'min_air_quality': float(min_aq),
            'hours_good': int(hours_good),
            'hours_moderate': int(hours_moderate),
            'hours_poor': int(hours_poor),
            'hours_hazardous': int(hours_hazardous),
            'worst_hour': str(worst_hour['hour_timestamp']),
            'worst_aq': float(worst_hour['avg_air_quality']),
            'best_hour': str(best_hour['hour_timestamp']),
            'best_aq': float(best_hour['avg_air_quality'])
        }
        
        print(f"✓ Analysis complete")
        print(f"  Total hours of data: {total_hours}")
        print(f"  Time span: {first_reading} to {last_reading}")
        print(f"  Average AQ: {avg_aq:.0f}")
        print(f"  Good hours: {hours_good} ({hours_good/total_hours*100:.1f}%)")
        print(f"  Moderate: {hours_moderate} ({hours_moderate/total_hours*100:.1f}%)")
        print(f"  Poor: {hours_poor} ({hours_poor/total_hours*100:.1f}%)")
        print(f"  Hazardous: {hours_hazardous} ({hours_hazardous/total_hours*100:.1f}%)")
        
        context['task_instance'].xcom_push(key='analysis', value=analysis)
        return analysis
        
    finally:
        conn.close()

def send_whatsapp_summary(**context):
    """Task 2: Send WhatsApp message with historical summary"""
    print("="*60)
    print("TASK 2: Sending WhatsApp Summary")
    print("="*60)
    
    analysis = context['task_instance'].xcom_pull(task_ids='analyze_data', key='analysis')
    
    if not analysis:
        print("⚠️  No analysis data available")
        return False
    
    # Calculate time span
    first = pd.to_datetime(analysis['first_reading'])
    last = pd.to_datetime(analysis['last_reading'])
    days_span = (last - first).days
    
    # Determine overall status
    avg_aq = analysis['avg_air_quality']
    if avg_aq < 400:
        overall_status = "GOOD 🟢"
    elif avg_aq < 800:
        overall_status = "MODERATE 🟡"
    elif avg_aq < 1500:
        overall_status = "POOR 🟠"
    else:
        overall_status = "HAZARDOUS 🔴"
    
    # Format WhatsApp message
    message = f"""*📊 AIR QUALITY HISTORICAL SUMMARY*

🗓️ *Data Period:*
• From: {first.strftime('%Y-%m-%d %H:%M')}
• To: {last.strftime('%Y-%m-%d %H:%M')}
• Duration: {days_span} days ({analysis['total_hours']} hours)

📈 *Overall Statistics:*
• Avg Temperature: {analysis['avg_temperature']:.1f}°C
• Avg Humidity: {analysis['avg_humidity']:.1f}%
• Avg Air Quality: {analysis['avg_air_quality']:.0f}
• Status: {overall_status}

⏰ *Time Breakdown:*
• 🟢 Good: {analysis['hours_good']}h ({analysis['hours_good']/analysis['total_hours']*100:.1f}%)
• 🟡 Moderate: {analysis['hours_moderate']}h ({analysis['hours_moderate']/analysis['total_hours']*100:.1f}%)
• 🟠 Poor: {analysis['hours_poor']}h ({analysis['hours_poor']/analysis['total_hours']*100:.1f}%)
• 🔴 Hazardous: {analysis['hours_hazardous']}h ({analysis['hours_hazardous']/analysis['total_hours']*100:.1f}%)

🔺 *Worst Hour:*
• Time: {pd.to_datetime(analysis['worst_hour']).strftime('%Y-%m-%d %H:%M')}
• AQ: {analysis['worst_aq']:.0f}

🔻 *Best Hour:*
• Time: {pd.to_datetime(analysis['best_hour']).strftime('%Y-%m-%d %H:%M')}
• AQ: {analysis['best_aq']:.0f}

---
✅ IoT Air Quality System
Powered by Airflow + ML"""
    
    # Determine message type
    if analysis['hours_hazardous'] > 5:
        message_type = 'critical'
    elif analysis['hours_poor'] + analysis['hours_hazardous'] > analysis['total_hours'] / 2:
        message_type = 'warning'
    else:
        message_type = 'info'
    
    # Send WhatsApp message
    success = send_whatsapp_alert(message, message_type)
    
    if success:
        print("✓ WhatsApp summary sent successfully!")
    else:
        print("❌ Failed to send WhatsApp")
    
    return success

# Define tasks
analyze_task = PythonOperator(
    task_id='analyze_data',
    python_callable=analyze_historical_data,
    dag=dag,
)

whatsapp_task = PythonOperator(
    task_id='send_whatsapp',
    python_callable=send_whatsapp_summary,
    dag=dag,
)

# Define pipeline
analyze_task >> whatsapp_task
