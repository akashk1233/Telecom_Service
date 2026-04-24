@echo off
REM Test producer script (Windows)

echo.
echo =========================================
echo Testing Telecom Event Producer
echo =========================================
echo.

echo Checking producer health...
curl -s http://localhost:8080/api/producer/health > nul
if !errorlevel! equ 0 (
    echo [OK] Producer is running
) else (
    echo [ERROR] Producer is not running
    exit /b 1
)

echo.
echo Sending single event...
curl -s -X POST http://localhost:8080/api/producer/single

echo.
echo Sending batch of 10 events...
curl -s -X POST "http://localhost:8080/api/producer/batch?count=10"

echo.
echo Sending high-frequency pattern (fraud test)...
curl -s -X POST "http://localhost:8080/api/producer/high-frequency?subscriberId=SUB_5555&count=25"

echo.
echo =========================================
echo [OK] Test events sent!
echo =========================================
echo.
echo Check logs in consumer terminals to see processing
echo.

pause
