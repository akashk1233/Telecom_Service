@echo off
REM Stop infrastructure and cleanup (Windows)

echo.
echo =========================================
echo Stopping Telecom Pipeline Infrastructure
echo =========================================
echo.

docker-compose down

echo.
echo =========================================
echo [OK] Infrastructure stopped
echo =========================================
echo.
echo To remove volumes (clean slate):
echo   docker-compose down -v
echo.

pause
