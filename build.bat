
@echo off
title SCADA - System Startup

echo ==========================================
echo          STARTING SCADA SYSTEM
echo ==========================================
echo.

REM 0. MQTT BROKER
echo [0/6] Starting MQTT Broker...
start "0 - MQTT Broker" /D "C:\Program Files\mosquitto" cmd /k ""C:\Program Files\mosquitto\mosquitto.exe" -p 1883"

timeout /t 2 /nobreak > nul

REM 1. OPC UA SERVER
echo [1/6] Starting OPC UA Server...
start "1 - OPC UA Server" /D "%~dp0" cmd /k "py -3.14 app_opcua_server.py --port 4840 --runtime 0"

timeout /t 2 /nobreak > nul

REM 2. CONTROL SERVER
echo [2/6] Starting Control Server...
start "2 - Control Server" /D "%~dp0" cmd /k "py -3.14 app_tcp_concurrency.py --port 5000 --num-iter 0"

timeout /t 2 /nobreak > nul

REM 3. MQTT MONITOR
echo [3/6] Starting MQTT Monitor...
start "3 - MQTT Monitor" /D "%~dp0" cmd /k "py -3.14 app_mqtt_pubsub.py --mode sub --num-iter 0"

timeout /t 2 /nobreak > nul

REM 4. GATEWAY BRIDGE
echo [4/6] Starting Gateway Bridge...
start "4 - Gateway Bridge" /D "%~dp0" cmd /k "py -3.14 app_gateway_bridge.py --udp-port 3000 --tcp-port 5000 --num-iter 0"

timeout /t 2 /nobreak > nul

REM 5. UDP SENSOR
echo [5/6] Starting UDP Sensor...
start "5 - UDP Sensor" /D "%~dp0" cmd /k "py -3.14 app_udp_sensor.py --port 3000 --scada-port 3001 --num-iter 0"

echo.
echo ==========================================
echo       SCADA SYSTEM STARTED
echo ==========================================
echo.

REM 6. OPTIONAL OPC UA CLIENT
REM Remove REM from the next line to enable it.
REM start "6 - OPC UA Client" /D "%~dp0" cmd /k "py -3.14 app_opcua_client.py --port 4840 --num-iter 10"

pause
