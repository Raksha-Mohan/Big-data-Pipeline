@echo off
echo Fixing and starting IoT Pipeline...
echo.

REM Stop everything first
echo Stopping all containers...
docker-compose down --remove-orphans
docker system prune -f

REM Create ALL required directories and files
echo Creating required directories and files...
if not exist "dags" mkdir dags
if not exist "logs" mkdir logs
if not exist "plugins" mkdir plugins
if not exist "scripts" mkdir scripts
if not exist "monitoring" mkdir monitoring

REM Create prometheus config file
echo Creating Prometheus configuration...
echo global: > monitoring\prometheus.yml
echo   scrape_interval: 15s >> monitoring\prometheus.yml
echo   evaluation_interval: 15s >> monitoring\prometheus.yml
echo. >> monitoring\prometheus.yml
echo scrape_configs: >> monitoring\prometheus.yml
echo   - job_name: 'prometheus' >> monitoring\prometheus.yml
echo     static_configs: >> monitoring\prometheus.yml
echo       - targets: ['localhost:9090'] >> monitoring\prometheus.yml

REM Create init.sql file with basic content
echo Creating database initialization script...
echo -- Basic setup > init.sql
echo CREATE DATABASE IF NOT EXISTS airflow; >> init.sql

echo Files created successfully!
echo.

REM Start services one by one for better debugging
echo Starting core services first...
docker-compose up -d zookeeper postgres redis grafana

echo Waiting for core services to stabilize...
timeout /t 15 /nobreak > nul

echo Starting Kafka...
docker-compose up -d kafka

echo Waiting for Kafka to be ready...
timeout /t 20 /nobreak > nul

echo Starting remaining services...
docker-compose up -d prometheus airflow

echo.
echo Waiting for all services to stabilize...
timeout /t 30 /nobreak > nul

REM Check service status
echo.
echo Checking service status...
docker ps

echo.
echo Checking for any failed containers...
docker ps -a

echo.
echo Creating Kafka topic...
timeout /t 5 /nobreak > nul
docker exec kafka kafka-topics --create --topic iot-sensor-data --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 2>nul

echo.
echo Verifying Kafka topic creation...
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo.
echo Setup complete! Check the docker ps output above.
echo If all containers are running, you can proceed with:
echo.
echo 1. pip install -r requirements.txt
echo 2. python producer.py
echo 3. python consumer.py
echo.
pause