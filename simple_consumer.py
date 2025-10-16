#!/usr/bin/env python3
"""
Simple Kafka Consumer - Just reads and displays IoT data
Run this first to verify Kafka data flow is working
"""

from kafka import KafkaConsumer
import json
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def simple_kafka_test():
    """Simple test to read from Kafka and display messages"""
    logger.info("Starting simple Kafka consumer test...")
    
    try:
        consumer = KafkaConsumer(
            'iot-sensor-data',
            bootstrap_servers=['localhost:9092'],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda m: m.decode('utf-8') if m else None,
            group_id='test-consumer-group',
            auto_offset_reset='latest',  # Only read new messages
            enable_auto_commit=True
        )
        
        logger.info("✅ Connected to Kafka successfully!")
        logger.info("📡 Listening for IoT sensor data... (Press Ctrl+C to stop)")
        logger.info("🚀 Make sure your producer.py is running in another terminal")
        
        message_count = 0
        
        for message in consumer:
            message_count += 1
            data = message.value
            
            # Display the received data in a nice format
            print(f"\n📊 Message #{message_count}")
            print(f"🏭 Sensor: {data.get('sensor_id')}")
            print(f"📍 Location: {data.get('location')}")
            print(f"🕐 Timestamp: {data.get('timestamp')}")
            print(f"🔋 Battery: {data.get('battery_level')}%")
            print(f"📶 Status: {data.get('device_status')}")
            
            measurements = data.get('measurements', {})
            print("📏 Measurements:")
            for metric, info in measurements.items():
                value = info.get('value')
                unit = info.get('unit')
                print(f"   {metric}: {value} {unit}")
            
            print("-" * 50)
            
    except KeyboardInterrupt:
        logger.info(f"\n🛑 Consumer stopped. Processed {message_count} messages.")
    except Exception as e:
        logger.error(f"❌ Error: {e}")
    finally:
        if 'consumer' in locals():
            consumer.close()
        logger.info("👋 Consumer closed.")

if __name__ == "__main__":
    simple_kafka_test()