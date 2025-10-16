#!/usr/bin/env python3
"""
IoT Data Producer - Simulates sensor data and sends to Kafka
"""

from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime, timedelta
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class IoTDataProducer:
    def __init__(self, bootstrap_servers='localhost:9092', topic='iot-sensor-data'):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8')
        )
        
        # Sensor configurations
        self.sensors = {
            'temperature': {'min': 18.0, 'max': 35.0, 'unit': '°C'},
            'humidity': {'min': 30.0, 'max': 85.0, 'unit': '%'},
            'pressure': {'min': 1000.0, 'max': 1030.0, 'unit': 'hPa'},
            'light': {'min': 0.0, 'max': 1000.0, 'unit': 'lux'},
            'co2': {'min': 400.0, 'max': 2000.0, 'unit': 'ppm'}
        }
        
        self.locations = ['warehouse_a', 'warehouse_b', 'office_floor1', 'office_floor2', 'server_room']
        
    def generate_sensor_data(self):
        """Generate realistic IoT sensor data"""
        location = random.choice(self.locations)
        sensor_id = f"{location}_sensor_{random.randint(1, 5)}"
        
        # Add some correlation between sensors for realism
        base_temp = random.uniform(20, 30)
        
        data = {
            'sensor_id': sensor_id,
            'location': location,
            'timestamp': datetime.utcnow().isoformat(),
            'measurements': {}
        }
        
        # Generate correlated sensor readings
        for sensor_type, config in self.sensors.items():
            if sensor_type == 'temperature':
                value = base_temp + random.uniform(-2, 2)
            elif sensor_type == 'humidity':
                # Higher temp tends to lower humidity
                humidity_factor = max(0.3, 1 - (base_temp - 20) / 20)
                value = random.uniform(config['min'], config['max']) * humidity_factor
            else:
                value = random.uniform(config['min'], config['max'])
            
            data['measurements'][sensor_type] = {
                'value': round(value, 2),
                'unit': config['unit']
            }
        
        # Add device status
        data['device_status'] = random.choices(
            ['online', 'warning', 'offline'], 
            weights=[85, 10, 5]
        )[0]
        
        # Add battery level for wireless sensors
        data['battery_level'] = random.randint(20, 100)
        
        return data
    
    def run(self, interval=2, max_messages=None):
        """Run the producer continuously"""
        logger.info(f"Starting IoT data producer for topic: {self.topic}")
        logger.info(f"Sending data every {interval} seconds")
        
        message_count = 0
        try:
            while True:
                if max_messages and message_count >= max_messages:
                    break
                
                data = self.generate_sensor_data()
                
                # Use sensor_id as key for partitioning
                self.producer.send(
                    self.topic, 
                    key=data['sensor_id'],
                    value=data
                )
                
                message_count += 1
                logger.info(f"Sent message {message_count}: {data['sensor_id']} from {data['location']}")
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Producer stopped by user")
        except Exception as e:
            logger.error(f"Producer error: {e}")
        finally:
            self.producer.flush()
            self.producer.close()
            logger.info(f"Producer closed. Total messages sent: {message_count}")

if __name__ == "__main__":
    # Configuration
    KAFKA_SERVERS = 'localhost:9092'
    TOPIC = 'iot-sensor-data'
    INTERVAL = 2  # seconds between messages
    
    producer = IoTDataProducer(KAFKA_SERVERS, TOPIC)
    producer.run(INTERVAL)