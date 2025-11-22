from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
from influxdb_client import InfluxDBClient
import pymysql
import os

# Configuration from environment
INFLUXDB_URL = os.getenv('INFLUXDB_URL', 'http://influxdb:8086')
INFLUXDB_TOKEN = os.getenv('INFLUXDB_TOKEN')
INFLUXDB_ORG = os.getenv('INFLUXDB_ORG', 'airquality_org')
INFLUXDB_BUCKET = os.getenv('INFLUXDB_BUCKET', 'sensors')

MARIADB_HOST = os.getenv('MARIADB_HOST', 'mariadb')
MARIADB_PORT = int(os.getenv('MARIADB_PORT', 3306))
MARIADB_USER = os.getenv('MARIADB_USER', 'root')
MARIADB_PASSWORD = os.getenv('MARIADB_PASSWORD')
MARIADB_DATABASE = os.getenv('MARIADB_DATABASE', 'air_quality')

default_args = {
    'owner': 'data-engineer',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# DAG for historical data (run once or manually)
dag_historical = DAG(
    'air_quality_historical_backfill',
    default_args=default_args,
    description='One-time backfill: Load ALL historical IoT Air Quality Data',
    schedule_interval=None,  # Manual trigger only
    start_date=days_ago(1),
    catchup=False,
    tags=['iot', 'backfill', 'historical'],
)

# DAG for ongoing hourly updates
dag_hourly = DAG(
    'air_quality_hourly_etl',
    default_args=default_args,
    description='Hourly IoT Air Quality Data Pipeline',
    schedule_interval='@hourly',  # Run every hour
    start_date=days_ago(1),
    catchup=False,
    tags=['iot', 'data-quality', 'etl'],
)

def get_mariadb_connection():
    """Helper: Get MariaDB connection"""
    return pymysql.connect(
        host=MARIADB_HOST,
        port=MARIADB_PORT,
        user=MARIADB_USER,
        password=MARIADB_PASSWORD,
        database=MARIADB_DATABASE,
        cursorclass=pymysql.cursors.DictCursor
    )

def log_data_quality(check_type, status, message, records_checked=0, records_failed=0):
    """Helper: Log data quality results"""
    conn = get_mariadb_connection()
    try:
        with conn.cursor() as cursor:
            sql = """
            INSERT INTO data_quality_log 
            (check_type, status, message, records_checked, records_failed)
            VALUES (%s, %s, %s, %s, %s)
            """
            cursor.execute(sql, (check_type, status, message, records_checked, records_failed))
        conn.commit()
    finally:
        conn.close()

def extract_all_historical_data(**context):
    """Task 1: Extract ALL historical data from InfluxDB"""
    print("="*60)
    print("TASK 1: Extracting ALL HISTORICAL data from InfluxDB")
    print("="*60)
    
    client = InfluxDBClient(
        url=INFLUXDB_URL,
        token=INFLUXDB_TOKEN,
        org=INFLUXDB_ORG
    )
    
    # Query for ALL data (no time limit)
    query = f'''
    from(bucket: "{INFLUXDB_BUCKET}")
      |> range(start: 0)
      |> filter(fn: (r) => r["_measurement"] == "air_quality_readings")
      |> filter(fn: (r) => r["_field"] == "temp" or r["_field"] == "hum" or r["_field"] == "airquality")
      |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")
    '''
    
    print(f"Querying InfluxDB for all historical data...")
    result = client.query_api().query(query)
    client.close()
    
    # Convert to DataFrame
    data = []
    for table in result:
        for record in table.records:
            data.append({
                'timestamp': record.get_time(),
                'temperature': record.values.get('temp'),
                'humidity': record.values.get('hum'),
                'air_quality': record.values.get('airquality')
            })
    
    df = pd.DataFrame(data)
    
    if len(df) == 0:
        print("⚠️  No historical data found!")
        log_data_quality('historical_extraction', 'WARNING', 'No historical data available', 0, 0)
        return None
    
    # Sort by timestamp
    df = df.sort_values('timestamp')
    
    print(f"✓ Extracted {len(df)} historical records")
    print(f"  Earliest: {df['timestamp'].min()}")
    print(f"  Latest: {df['timestamp'].max()}")
    print(f"  Time span: {(df['timestamp'].max() - df['timestamp'].min())}")
    
    # Save to XCom
    context['task_instance'].xcom_push(key='raw_data', value=df.to_json())
    return len(df)

def extract_last_hour_data(**context):
    """Task 1: Extract data from InfluxDB for last hour"""
    print("="*60)
    print("TASK 1: Extracting last hour data from InfluxDB")
    print("="*60)
    
    client = InfluxDBClient(
        url=INFLUXDB_URL,
        token=INFLUXDB_TOKEN,
        org=INFLUXDB_ORG
    )
    
    query = f'''
    from(bucket: "{INFLUXDB_BUCKET}")
      |> range(start: -1h)
      |> filter(fn: (r) => r["_measurement"] == "air_quality_readings")
      |> filter(fn: (r) => r["_field"] == "temp" or r["_field"] == "hum" or r["_field"] == "airquality")
      |> pivot(rowKey:["_time"], columnKey: ["_field"], valueColumn: "_value")
    '''
    
    result = client.query_api().query(query)
    client.close()
    
    # Convert to DataFrame
    data = []
    for table in result:
        for record in table.records:
            data.append({
                'timestamp': record.get_time(),
                'temperature': record.values.get('temp'),
                'humidity': record.values.get('hum'),
                'air_quality': record.values.get('airquality')
            })
    
    df = pd.DataFrame(data)
    
    if len(df) == 0:
        print("⚠️  No data found for last hour!")
        log_data_quality('data_extraction', 'WARNING', 'No data in last hour', 0, 0)
        return None
    
    print(f"✓ Extracted {len(df)} records")
    print(f"  Time range: {df['timestamp'].min()} to {df['timestamp'].max()}")
    
    # Save to XCom
    context['task_instance'].xcom_push(key='raw_data', value=df.to_json())
    return len(df)

def validate_data_quality(**context):
    """Task 2: Validate data quality"""
    print("="*60)
    print("TASK 2: Data Quality Validation")
    print("="*60)
    
    # Get data from previous task
    raw_data_json = context['task_instance'].xcom_pull(task_ids='extract_data', key='raw_data')
    
    if not raw_data_json:
        print("⚠️  No data to validate")
        return False
    
    df = pd.read_json(raw_data_json)
    total_records = len(df)
    failed_records = 0
    issues = []
    
    # Check 1: Missing values
    missing_count = df.isnull().sum().sum()
    if missing_count > 0:
        issues.append(f"Missing values: {missing_count}")
        failed_records += missing_count
    
    # Check 2: Temperature range (realistic: 0-50°C)
    temp_outliers = df[(df['temperature'] < 0) | (df['temperature'] > 50)]
    if len(temp_outliers) > 0:
        issues.append(f"Temperature outliers: {len(temp_outliers)}")
        failed_records += len(temp_outliers)
    
    # Check 3: Humidity range (0-100%)
    hum_outliers = df[(df['humidity'] < 0) | (df['humidity'] > 100)]
    if len(hum_outliers) > 0:
        issues.append(f"Humidity outliers: {len(hum_outliers)}")
        failed_records += len(hum_outliers)
    
    # Check 4: Air quality range (0-4095 for ESP32 ADC)
    aq_outliers = df[(df['air_quality'] < 0) | (df['air_quality'] > 4095)]
    if len(aq_outliers) > 0:
        issues.append(f"Air quality outliers: {len(aq_outliers)}")
        failed_records += len(aq_outliers)
    
    # Calculate quality score
    quality_score = 1.0 - (failed_records / total_records) if total_records > 0 else 0
    
    # Log results
    status = 'PASS' if quality_score >= 0.95 else 'WARNING' if quality_score >= 0.80 else 'FAIL'
    message = f"Quality score: {quality_score:.2%}. Issues: {', '.join(issues) if issues else 'None'}"
    
    log_data_quality('data_validation', status, message, total_records, failed_records)
    
    print(f"✓ Validation complete")
    print(f"  Total records: {total_records}")
    print(f"  Failed records: {failed_records}")
    print(f"  Quality score: {quality_score:.2%}")
    print(f"  Status: {status}")
    
    if issues:
        print(f"  Issues found:")
        for issue in issues:
            print(f"    - {issue}")
    
    # Clean data
    df_clean = df.dropna()
    df_clean = df_clean[
        (df_clean['temperature'] >= 0) & (df_clean['temperature'] <= 50) &
        (df_clean['humidity'] >= 0) & (df_clean['humidity'] <= 100) &
        (df_clean['air_quality'] >= 0) & (df_clean['air_quality'] <= 4095)
    ]
    
    print(f"  Clean records: {len(df_clean)}")
    
    context['task_instance'].xcom_push(key='clean_data', value=df_clean.to_json())
    context['task_instance'].xcom_push(key='quality_score', value=quality_score)
    
    return quality_score >= 0.80

def transform_and_aggregate_hourly(**context):
    import pandas as pd
    import json

    ti = context["task_instance"]

    print("============================================================")
    print("TASK 3: Data Transformation & Hourly Aggregation (HISTORICAL)")
    print("============================================================")

    # 1. Pull raw data
    raw_json = ti.xcom_pull(task_ids="extract_data", key="raw_data")
    if raw_json is None:
        raise ValueError("❌ No raw data received from extract_data")

    df = pd.read_json(raw_json)

    # 2. Ensure timestamp column is datetime
    df["timestamp"] = pd.to_datetime(df["timestamp"])

    # 3. Extract hour
    df["hour"] = df["timestamp"].dt.floor("H")

    # 4. Perform hourly aggregation
    hourly_summaries = df.groupby("hour").agg(
        {
            "temperature": "mean",
            "humidity": "mean",
            "air_quality": "mean"
        }
    ).reset_index()

    # Rename columns for warehouse compatibility
    hourly_summaries.rename(
        columns={
            "hour": "hour_timestamp",
            "temperature": "avg_temperature",
            "humidity": "avg_humidity",
            "air_quality": "avg_air_quality"
        },
        inplace=True
    )

    # Convert timestamp to string for XCom
    hourly_summaries["hour_timestamp"] = hourly_summaries["hour_timestamp"].astype(str)

    # Convert to JSON
    hourly_json = hourly_summaries.to_json(orient="records")

    ti.xcom_push(key="hourly_summaries", value=hourly_json)

    print(f"✓ Aggregated {len(df)} records into {len(hourly_summaries)} hours")
    print("============================================================")


def transform_and_aggregate_single_hour(**context):
    """Task 3: Transform and aggregate data for single hour (hourly DAG)"""
    print("="*60)
    print("TASK 3: Data Transformation & Aggregation")
    print("="*60)
    
    clean_data_json = context['task_instance'].xcom_pull(task_ids='validate_data', key='clean_data')
    
    if not clean_data_json:
        print("⚠️  No clean data to transform")
        return None
    
    df = pd.read_json(clean_data_json)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    
    # Calculate hourly aggregate
    hourly_agg = {
        'hour_timestamp': df['timestamp'].min().replace(minute=0, second=0, microsecond=0),
        'avg_temperature': float(df['temperature'].mean()),
        'avg_humidity': float(df['humidity'].mean()),
        'avg_air_quality': float(df['air_quality'].mean()),
        'max_air_quality': int(df['air_quality'].max()),
        'min_air_quality': int(df['air_quality'].min()),
        'record_count': len(df),
        'data_quality_score': context['task_instance'].xcom_pull(task_ids='validate_data', key='quality_score')
    }
    
    print(f"✓ Aggregated {len(df)} records into hourly summary")
    print(f"  Hour: {hourly_agg['hour_timestamp']}")
    print(f"  Avg Temp: {hourly_agg['avg_temperature']:.1f}°C")
    print(f"  Avg Humidity: {hourly_agg['avg_humidity']:.1f}%")
    print(f"  Avg AQ: {hourly_agg['avg_air_quality']:.0f}")
    
    context['task_instance'].xcom_push(key='hourly_summary', value=hourly_agg)
    return hourly_agg

def load_to_warehouse_bulk(**context):
    import json
    import mysql.connector
    
    print("============================================================")
    print("TASK 4: Bulk Loading to Data Warehouse")
    print("============================================================")

    ti = context["task_instance"]

    # 1. Pull raw JSON from XCom
    hourly_json = ti.xcom_pull(task_ids="transform_data", key="hourly_summaries")
    print("RAW XCOM TYPE =", type(hourly_json))
    print("RAW XCOM VALUE =", str(hourly_json)[:200])

    if hourly_json is None:
        raise ValueError("❌ No hourly summaries found in XCom")

    # 2. Convert JSON string → Python list
    try:
        summaries = json.loads(hourly_json)
    except Exception as e:
        print("❌ JSON LOAD ERROR:", e)
        raise

    print("DECODED TYPE =", type(summaries))

    # Safety check
    if isinstance(summaries, str):
        raise ValueError("❌ summaries is STILL A STRING — check transform task output.")

    print(f"✓ Loaded {len(summaries)} summary rows")

    # 3. Connect to MariaDB
    conn = mysql.connector.connect(
        host="mariadb",
        user="airflow",
        password="airflow",
        database="air_quality",
    )
    cursor = conn.cursor()

    insert_sql = """
        INSERT INTO hourly_air_quality (
            hour_timestamp,
            avg_temperature,
            avg_humidity,
            avg_air_quality
        )
        VALUES (%s, %s, %s, %s)
    """

    try:
        rows = [
            (
                s["hour_timestamp"],
                s["avg_temperature"],
                s["avg_humidity"],
                s["avg_air_quality"],
            )
            for s in summaries
        ]

        cursor.executemany(insert_sql, rows)
        conn.commit()

        print(f"✓ Inserted {cursor.rowcount} rows into warehouse")

    except Exception as e:
        conn.rollback()
        print(f"❌ Error loading to warehouse: {e}")
        raise

    finally:
        cursor.close()
        conn.close()

    print("============================================================")


def load_to_warehouse_single(**context):
    """Task 4: Load single hour data to MariaDB (for hourly DAG)"""
    print("="*60)
    print("TASK 4: Loading to Data Warehouse")
    print("="*60)
    
    hourly_summary = context['task_instance'].xcom_pull(task_ids='transform_data', key='hourly_summary')
    
    if not hourly_summary:
        print("⚠️  No data to load")
        return False
    
    conn = get_mariadb_connection()
    
    try:
        with conn.cursor() as cursor:
            sql = """
            INSERT INTO fact_hourly_air_quality 
            (sensor_id, hour_timestamp, avg_temperature, avg_humidity, 
             avg_air_quality, max_air_quality, min_air_quality, 
             record_count, data_quality_score)
            VALUES (1, %s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                avg_temperature = VALUES(avg_temperature),
                avg_humidity = VALUES(avg_humidity),
                avg_air_quality = VALUES(avg_air_quality),
                max_air_quality = VALUES(max_air_quality),
                min_air_quality = VALUES(min_air_quality),
                record_count = VALUES(record_count),
                data_quality_score = VALUES(data_quality_score)
            """
            
            cursor.execute(sql, (
                hourly_summary['hour_timestamp'],
                hourly_summary['avg_temperature'],
                hourly_summary['avg_humidity'],
                hourly_summary['avg_air_quality'],
                hourly_summary['max_air_quality'],
                hourly_summary['min_air_quality'],
                hourly_summary['record_count'],
                hourly_summary['data_quality_score']
            ))
        
        conn.commit()
        print("✓ Data loaded to warehouse successfully")
        return True
        
    except Exception as e:
        print(f"❌ Error loading to warehouse: {e}")
        conn.rollback()
        raise
    finally:
        conn.close()

# ===== HISTORICAL BACKFILL DAG =====
extract_historical = PythonOperator(
    task_id='extract_data',
    python_callable=extract_all_historical_data,
    dag=dag_historical,
)

validate_historical = PythonOperator(
    task_id='validate_data',
    python_callable=validate_data_quality,
    dag=dag_historical,
)

transform_historical = PythonOperator(
    task_id='transform_data',
    python_callable=transform_and_aggregate_hourly,
    dag=dag_historical,
)

load_historical = PythonOperator(
    task_id='load_to_warehouse',
    python_callable=load_to_warehouse_bulk,
    dag=dag_historical,
)

extract_historical >> validate_historical >> transform_historical >> load_historical

# ===== HOURLY ETL DAG =====
extract_hourly = PythonOperator(
    task_id='extract_data',
    python_callable=extract_last_hour_data,
    dag=dag_hourly,
)

validate_hourly = PythonOperator(
    task_id='validate_data',
    python_callable=validate_data_quality,
    dag=dag_hourly,
)

transform_hourly = PythonOperator(
    task_id='transform_data',
    python_callable=transform_and_aggregate_single_hour,
    dag=dag_hourly,
)

load_hourly = PythonOperator(
    task_id='load_to_warehouse',
    python_callable=load_to_warehouse_single,
    dag=dag_hourly,
)

extract_hourly >> validate_hourly >> transform_hourly >> load_hourly