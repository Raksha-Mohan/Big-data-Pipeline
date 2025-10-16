#!/usr/bin/env python3
"""
Custom IoT Metrics Exporter for Prometheus
Exports business metrics from the IoT data pipeline
"""

import time
import psycopg2
import psycopg2.extras
from prometheus_client import start_http_server, Gauge, Counter, Histogram
import logging
from datetime import datetime, timedelta
import threading

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Prometheus metrics
sensor_readings_total = Counter('iot_sensor_readings_total', 'Total sensor readings', ['sensor_id', 'location'])
sensor_temperature = Gauge('iot_sensor_temperature_celsius', 'Current temperature', ['sensor_id', 'location'])
sensor_humidity = Gauge('iot_sensor_humidity_percent', 'Current humidity', ['sensor_id', 'location'])
sensor_pressure = Gauge('iot_sensor_pressure_hpa', 'Current pressure', ['sensor_id', 'location'])
sensor_light = Gauge('iot_sensor_light_lux', 'Current light level', ['sensor_id', 'location'])
sensor_co2 = Gauge('iot_sensor_co2_ppm', 'Current CO2 level', ['sensor_id', 'location'])
sensor_battery = Gauge('iot_sensor_battery_percent', 'Current battery level', ['sensor_id', 'location'])

active_sensors = Gauge('iot_active_sensors_total', 'Number of active sensors', ['location'])
offline_sensors = Gauge('iot_offline_sensors_total', 'Number of offline sensors', ['location'])
stale_sensors = Gauge('iot_stale_sensors_total', 'Number of sensors with stale data', ['location'])

alerts_total = Counter('iot_alerts_total', 'Total alerts generated', ['alert_type', 'severity'])
active_alerts = Gauge('iot_active_alerts_total', 'Number of active alerts', ['alert_type', 'severity'])

data_processing_time = Histogram('iot_data_processing_seconds', 'Time spent processing data')
database_query_time = Histogram('iot_database_query_seconds', 'Database query execution time')

class IoTMetricsExporter:
    def __init__(self, db_config, update_interval=30):
        self.db_config = db_config
        self.update_interval = update_interval
        self.running = False
        
    def connect_db(self):
        """Connect to PostgreSQL"""
        try:
            return psycopg2.connect(**self.db_config)
        except Exception as e:
            logger.error(f"Failed to connect to database: {e}")
            return None
    
    @database_query_time.time()
    def get_latest_sensor_data(self, connection):
        """Get latest sensor readings"""
        query = """
        SELECT sensor_id, location, temperature, humidity, pressure, light, co2, 
               battery_level, device_status, timestamp
        FROM latest_sensor_readings
        """
        
        with connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute(query)
            return cursor.fetchall()
    
    @database_query_time.time()
    def get_sensor_counts(self, connection):
        """Get sensor status counts by location"""
        query = """
        SELECT 
            location,
            COUNT(*) as total_sensors,
            COUNT(CASE WHEN device_status = 'online' THEN 1 END) as online_sensors,
            COUNT(CASE WHEN device_status = 'offline' THEN 1 END) as offline_sensors,
            COUNT(CASE WHEN timestamp < NOW() - INTERVAL '10 minutes' THEN 1 END) as stale_sensors
        FROM latest_sensor_readings
        GROUP BY location
        """
        
        with connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute(query)
            return cursor.fetchall()
    
    @database_query_time.time()
    def get_alert_counts(self, connection):
        """Get alert counts"""
        active_query = """
        SELECT alert_type, severity, COUNT(*) as count
        FROM sensor_alerts
        WHERE resolved = FALSE
        GROUP BY alert_type, severity
        """
        
        total_query = """
        SELECT alert_type, severity, COUNT(*) as count
        FROM sensor_alerts
        WHERE created_at >= NOW() - INTERVAL '24 hours'
        GROUP BY alert_type, severity
        """
        
        with connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute(active_query)
            active_results = cursor.fetchall()
            
            cursor.execute(total_query)
            total_results = cursor.fetchall()
            
            return active_results, total_results
    
    @database_query_time.time()
    def get_reading_counts(self, connection):
        """Get reading counts for the last hour"""
        query = """
        SELECT sensor_id, location, COUNT(*) as reading_count
        FROM sensor_data
        WHERE timestamp >= NOW() - INTERVAL '1 hour'
        GROUP BY sensor_id, location
        """
        
        with connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute(query)
            return cursor.fetchall()
    
    @data_processing_time.time()
    def update_metrics(self):
        """Update all Prometheus metrics"""
        connection = self.connect_db()
        if not connection:
            logger.error("Could not connect to database, skipping metrics update")
            return
        
        try:
            # Update sensor data metrics
            sensor_data = self.get_latest_sensor_data(connection)
            for row in sensor_data:
                labels = [row['sensor_id'], row['location']]
                
                if row['temperature'] is not None:
                    sensor_temperature.labels(*labels).set(row['temperature'])
                if row['humidity'] is not None:
                    sensor_humidity.labels(*labels).set(row['humidity'])
                if row['pressure'] is not None:
                    sensor_pressure.labels(*labels).set(row['pressure'])
                if row['light'] is not None:
                    sensor_light.labels(*labels).set(row['light'])
                if row['co2'] is not None:
                    sensor_co2.labels(*labels).set(row['co2'])
                if row['battery_level'] is not None:
                    sensor_battery.labels(*labels).set(row['battery_level'])
            
            # Update sensor count metrics
            sensor_counts = self.get_sensor_counts(connection)
            for row in sensor_counts:
                location = row['location']
                active_sensors.labels(location).set(row['online_sensors'])
                offline_sensors.labels(location).set(row['offline_sensors'])
                stale_sensors.labels(location).set(row['stale_sensors'])
            
            # Update alert metrics
            active_alert_data, total_alert_data = self.get_alert_counts(connection)
            
            # Clear existing active alert metrics
            active_alerts._metrics.clear()
            
            for row in active_alert_data:
                active_alerts.labels(row['alert_type'], row['severity']).set(row['count'])
            
            for row in total_alert_data:
                # Note: Counter metrics should be incremented, not set
                # This is a simplified approach - in production, you'd want to track increments
                current_value = alerts_total.labels(row['alert_type'], row['severity'])._value._value
                alerts_total.labels(row['alert_type'], row['severity'])._value._value = row['count']
            
            # Update reading count metrics (increment counters)
            reading_counts = self.get_reading_counts(connection)
            for row in reading_counts:
                # This is simplified - in practice you'd track increments
                sensor_readings_total.labels(row['sensor_id'], row['location'])._value._value = row['reading_count']
            
            logger.info(f"Updated metrics for {len(sensor_data)} sensors")
            
        except Exception as e:
            logger.error(f"Error updating metrics: {e}")
        finally:
            connection.close()
    
    def run_metrics_collector(self):
        """Run the metrics collection loop"""
        logger.info(f"Starting metrics collector with {self.update_interval}s interval")
        
        while self.running:
            try:
                self.update_metrics()
                time.sleep(self.update_interval)
            except Exception as e:
                logger.error(f"Error in metrics collection loop: {e}")
                time.sleep(self.update_interval)
    
    def start(self, port=8000):
        """Start the metrics exporter"""
        self.running = True
        
        # Start Prometheus HTTP server
        start_http_server(port)
        logger.info(f"Started Prometheus metrics server on port {port}")
        
        # Start metrics collection in a separate thread
        metrics_thread = threading.Thread(target=self.run_metrics_collector)
        metrics_thread.daemon = True
        metrics_thread.start()
        
        return metrics_thread
    
    def stop(self):
        """Stop the metrics exporter"""
        self.running = False
        logger.info("Stopped metrics exporter")

if __name__ == "__main__":
    # Configuration
    db_config = {
        'host': 'localhost',
        'database': 'iot_data',
        'user': 'iot_user',
        'password': 'iot_password',
        'port': 5432
    }
    
    # Create and start exporter
    exporter = IoTMetricsExporter(db_config, update_interval=30)
    
    try:
        metrics_thread = exporter.start(port=8000)
        
        logger.info("IoT Metrics Exporter is running. Press Ctrl+C to stop.")
        
        # Keep the main thread alive
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        logger.info("Shutting down metrics exporter...")
        exporter.stop()
    except Exception as e:
        logger.error(f"Exporter error: {e}")
        exporter.stop()