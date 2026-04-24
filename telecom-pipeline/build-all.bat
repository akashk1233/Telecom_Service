@echo off
REM Build script for all services (Windows)

setlocal enabledelayedexpansion

echo.
echo =========================================
echo Building Telecom Pipeline Project
echo =========================================
echo.

echo 1. Building Common Model...
cd common-model
call mvn clean install -q
if !errorlevel! neq 0 exit /b !errorlevel!
echo [OK] Common Model built successfully
cd ..

echo.
echo 2. Building Telecom Producer...
cd telecom-producer
call mvn clean install -q
if !errorlevel! neq 0 exit /b !errorlevel!
echo [OK] Telecom Producer built successfully
cd ..

echo.
echo 3. Building Billing Consumer...
cd billing-consumer
call mvn clean install -q
if !errorlevel! neq 0 exit /b !errorlevel!
echo [OK] Billing Consumer built successfully
cd ..

echo.
echo 4. Building Analytics Consumer...
cd analytics-consumer
call mvn clean install -q
if !errorlevel! neq 0 exit /b !errorlevel!
echo [OK] Analytics Consumer built successfully
cd ..

echo.
echo 5. Building Fraud Consumer...
cd fraud-consumer
call mvn clean install -q
if !errorlevel! neq 0 exit /b !errorlevel!
echo [OK] Fraud Consumer built successfully
cd ..

echo.
echo 6. Building Flink Processor...
cd flink-processor
call mvn clean install -q
if !errorlevel! neq 0 exit /b !errorlevel!
echo [OK] Flink Processor built successfully
cd ..

echo.
echo =========================================
echo [OK] All services built successfully!
echo =========================================
echo.
echo Next steps:
echo 1. Start Docker: docker-compose up -d
echo 2. Start consumers in separate terminals
echo 3. Start producer: mvn spring-boot:run
echo.

pause
