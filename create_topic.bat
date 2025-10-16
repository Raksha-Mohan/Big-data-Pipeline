@echo off
echo Creating Kafka topic for IoT data...

REM Wait a bit for Kafka to be fully ready
echo Waiting for Kafka to be ready...
timeout /t 10 /nobreak > nul

REM Create the topic
docker exec kafka kafka-topics --create --topic iot-sensor-data --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

echo.
echo Checking if topic was created...
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo.
echo Kafka topic setup complete!
pause