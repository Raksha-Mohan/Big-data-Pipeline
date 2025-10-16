#!/usr/bin/env python3
"""
Airflow DAG for IoT Data Pipeline - Batch Processing Tasks
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.email import EmailOperator
from datetime import datetime, timedelta
import pandas as pd
import logging

# Default arguments
default_args = {
    'owner': 'iot-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

# Create DAG
dag = DAG(
    'iot_data_pipeline',
    default_args=default_args,
    description='IoT Data Processing Pipeline',
    schedule_interval=timedelta(hours=1),  # Run every hour
    catchup=False,
    tags=['iot', 'sensors', 'analytics']
)

def calculate_hourly_aggregates(**context):
    """Calculate hourly aggregates for sensor data"""
    execution_date = context['execution_date']
    start_time = execution_date - timedelta(hours=1)
    end_time = execution_date
    
    logging.info(f"Processing data from {start_time} to {end_time}")
    
    # Connect to PostgreSQL
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # SQL for hourly aggregates
    aggregate_sql = """
    INSERT INTO hourly_sensor_aggregates 
    (sensor_id, location, hour_timestamp, 
     avg_temperature, max_temperature, min_temperature,
     avg_humidity, max_humidity, min_humidity,
     avg_pressure, max_pressure, min_pressure,
     avg_light, max_light, min_light,
     avg_co2, max_co2, min_co2,
     total_readings, avg_battery_level)
    SELECT 
        sensor_id,
        location,
        DATE_TRUNC('hour', timestamp) as hour_timestamp,
        AVG(temperature) as avg_temperature,
        MAX(temperature) as max_temperature,
        MIN(temperature) as min_temperature,
        AVG(humidity) as avg_humidity,
        MAX(humidity) as max_humidity,
        MIN(humidity) as min_humidity,
        AVG(pressure) as avg_pressure,
        MAX(pressure) as max_pressure,
        MIN(pressure) as min_pressure,
        AVG(light) as avg_light,
        MAX(light) as max_light,
        MIN(light) as min_light,
        AVG(co2) as avg_co2,
        MAX(co2) as max_co2,
        MIN(co2) as min_co2,
        COUNT(*) as total_readings,
        AVG(battery_level) as avg_battery_level
    FROM sensor_data 
    WHERE timestamp >= %s AND timestamp < %s
    GROUP BY sensor_id, location, DATE_TRUNC('hour', timestamp)
    ON CONFLICT (sensor_id, hour_timestamp) DO UPDATE SET
        avg_temperature = EXCLUDED.avg_temperature,
        max_temperature = EXCLUDED.max_temperature,
        min_temperature = EXCLUDED.min_temperature,
        avg_humidity = EXCLUDED.avg_humidity,
        max_humidity = EXCLUDED.max_humidity,
        min_humidity = EXCLUDED.min_humidity,
        avg_pressure = EXCLUDED.avg_pressure,
        max_pressure = EXCLUDED.max_pressure,
        min_pressure = EXCLUDED.min_pressure,
        avg_light = EXCLUDED.avg_light,
        max_light = EXCLUDED.max_light,
        min_light = EXCLUDED.min_light,
        avg_co2 = EXCLUDED.avg_co2,
        max_co2 = EXCLUDED.max_co2,
        min_co2 = EXCLUDED.min_co2,
        total_readings = EXCLUDED.total_readings,
        avg_battery_level = EXCLUDED.avg_battery_level,
        updated_at = CURRENT_TIMESTAMP;
    """
    
    postgres_hook.run(aggregate_sql, parameters=[start_time, end_time])
    logging.info("Hourly aggregates calculated successfully")

def detect_anomalies(**context):
    """Detect anomalies in sensor data"""
    execution_date = context['execution_date']
    start_time = execution_date - timedelta(hours=1)
    end_time = execution_date
    
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Get recent data
    data_query = """
    SELECT sensor_id, location, temperature, humidity, pressure, light, co2, timestamp
    FROM sensor_data 
    WHERE timestamp >= %s AND timestamp < %s
    ORDER BY sensor_id, timestamp;
    """
    
    connection = postgres_hook.get_conn()
    df = pd.read_sql(data_query, connection, params=[start_time, end_time])
    
    if df.empty:
        logging.info("No data to process for anomaly detection")
        return
    
    anomalies = []
    
    # Simple anomaly detection using z-score
    for sensor_id in df['sensor_id'].unique():
        sensor_data = df[df['sensor_id'] == sensor_id]
        
        for column in ['temperature', 'humidity', 'pressure', 'light', 'co2']:
            if sensor_data[column].notna().any():
                mean_val = sensor_data[column].mean()
                std_val = sensor_data[column].std()
                
                if std_val > 0:
                    z_scores = abs((sensor_data[column] - mean_val) / std_val)
                    outliers = sensor_data[z_scores > 3]  # 3 sigma rule
                    
                    for _, row in outliers.iterrows():
                        anomalies.append({
                            'sensor_id': sensor_id,
                            'location': row['location'],
                            'metric': column,
                            'value': row[column],
                            'timestamp': row['timestamp'],
                            'z_score': z_scores.loc[row.name]
                        })
    
    # Insert anomalies
    if anomalies:
        insert_sql = """
        INSERT INTO sensor_anomalies 
        (sensor_id, location, metric, value, timestamp, z_score, detection_time)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """
        
        for anomaly in anomalies:
            postgres_hook.run(insert_sql, parameters=[
                anomaly['sensor_id'],
                anomaly['location'],
                anomaly['metric'],
                anomaly['value'],
                anomaly['timestamp'],
                float(anomaly['z_score']),
                datetime.utcnow()
            ])
        
        logging.info(f"Detected and recorded {len(anomalies)} anomalies")
    else:
        logging.info("No anomalies detected")
    
    connection.close()

def generate_daily_report(**context):
    """Generate daily summary report"""
    execution_date = context['execution_date']
    report_date = execution_date.date()
    
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Get daily statistics
    stats_query = """
    SELECT 
        location,
        COUNT(DISTINCT sensor_id) as active_sensors,
        COUNT(*) as total_readings,
        AVG(temperature) as avg_temp,
        MAX(temperature) as max_temp,
        MIN(temperature) as min_temp,
        AVG(humidity) as avg_humidity,
        COUNT(CASE WHEN device_status = 'offline' THEN 1 END) as offline_readings
    FROM sensor_data 
    WHERE DATE(timestamp) = %s
    GROUP BY location;
    """
    
    connection = postgres_hook.get_conn()
    stats_df = pd.read_sql(stats_query, connection, params=[report_date])
    
    # Get alert summary
    alerts_query = """
    SELECT alert_type, COUNT(*) as count
    FROM sensor_alerts 
    WHERE DATE(timestamp) = %s
    GROUP BY alert_type;
    """
    
    alerts_df = pd.read_sql(alerts_query, connection, params=[report_date])
    
    # Create report
    report = f"""
    Daily IoT Sensor Report - {report_date}
    =====================================
    
    Location Summary:
    {stats_df.to_string(index=False)}
    
    Alert Summary:
    {alerts_df.to_string(index=False)}
    
    Total Sensors Active: {stats_df['active_sensors'].sum()}
    Total Readings: {stats_df['total_readings'].sum()}
    """
    
    logging.info(f"Daily report generated:\n{report}")
    connection.close()
    
    return report

# Create the aggregates table
create_aggregates_table = PostgresOperator(
    task_id='create_aggregates_table',
    postgres_conn_id='postgres_default',
    sql="""
    CREATE TABLE IF NOT EXISTS hourly_sensor_aggregates (
        id SERIAL PRIMARY KEY,
        sensor_id VARCHAR(100) NOT NULL,
        location VARCHAR(100) NOT NULL,
        hour_timestamp TIMESTAMP NOT NULL,
        avg_temperature FLOAT,
        max_temperature FLOAT,
        min_temperature FLOAT,
        avg_humidity FLOAT,
        max_humidity FLOAT,
        min_humidity FLOAT,
        avg_pressure FLOAT,
        max_pressure FLOAT,
        min_pressure FLOAT,
        avg_light FLOAT,
        max_light FLOAT,
        min_light FLOAT,
        avg_co2 FLOAT,
        max_co2 FLOAT,
        min_co2 FLOAT,
        total_readings INTEGER,
        avg_battery_level FLOAT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(sensor_id, hour_timestamp)
    );
    
    CREATE TABLE IF NOT EXISTS sensor_anomalies (
        id SERIAL PRIMARY KEY,
        sensor_id VARCHAR(100) NOT NULL,
        location VARCHAR(100) NOT NULL,
        metric VARCHAR(50) NOT NULL,
        value FLOAT NOT NULL,
        timestamp TIMESTAMP NOT NULL,
        z_score FLOAT,
        detection_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """,
    dag=dag
)

# Task to calculate hourly aggregates
hourly_aggregates_task = PythonOperator(
    task_id='calculate_hourly_aggregates',
    python_callable=calculate_hourly_aggregates,
    dag=dag
)

# Task to detect anomalies
anomaly_detection_task = PythonOperator(
    task_id='detect_anomalies',
    python_callable=detect_anomalies,
    dag=dag
)

# Task to generate daily report (runs once per day)
daily_report_task = PythonOperator(
    task_id='generate_daily_report',
    python_callable=generate_daily_report,
    dag=dag,
    trigger_rule='all_done'  # Run even if upstream tasks fail
)

# Data cleanup task (remove old raw data)
cleanup_old_data = PostgresOperator(
    task_id='cleanup_old_data',
    postgres_conn_id='postgres_default',
    sql="""
    DELETE FROM sensor_data 
    WHERE timestamp < NOW() - INTERVAL '7 days';
    
    DELETE FROM sensor_alerts 
    WHERE timestamp < NOW() - INTERVAL '30 days' AND resolved = true;
    """,
    dag=dag
)

# Define task dependencies
create_aggregates_table >> hourly_aggregates_task
create_aggregates_table >> anomaly_detection_task
[hourly_aggregates_task, anomaly_detection_task] >> daily_report_task >> cleanup_old_data