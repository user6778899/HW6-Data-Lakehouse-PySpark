@echo off
setlocal EnableExtensions
if /I not "%~1"=="__HW6_KEEP_OPEN__" (
    start "HW6 - Spark ML only" "%ComSpec%" /k ""%~f0" __HW6_KEEP_OPEN__"
    exit /b
)
chcp 65001 >nul
cd /d "%~dp0"
title HW6 - Spark ML only
set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
set "SPARK_LOCAL_IP=127.0.0.1"
set "PYARROW_IGNORE_TIMEZONE=1"
set "SPARK_HOME="
set "JAVA_HOME="
if not defined LOCALAPPDATA set "LOCALAPPDATA=%USERPROFILE%\AppData\Local"
if not exist "run_hw6_ml_only.py" (
  echo ERROR: run_hw6_ml_only.py is missing. Copy all ML-only files into this folder.
  pause
  exit /b 1
)
if not exist ".venv\Scripts\python.exe" (
  echo ERROR: .venv not found. Run START_HW6.bat once first.
  pause
  exit /b 1
)
call ".venv\Scripts\activate.bat"
if errorlevel 1 goto failed
set "HADOOP_HOME=%LOCALAPPDATA%\HW6\hadoop-3.4.1"
if not exist "%HADOOP_HOME%\bin\winutils.exe" (
  echo ERROR: Hadoop winutils.exe not found. Run START_HW6.bat first.
  pause
  exit /b 1
)
set "PATH=%HADOOP_HOME%\bin;%PATH%"
for /f "delims=" %%I in ('python -c "import pathlib,pyspark; print(pathlib.Path(pyspark.__file__).resolve().parent)"') do set "SPARK_HOME_REAL=%%I"
if not defined SPARK_HOME_REAL goto failed
set "SPARK_ALIAS=%SystemDrive%\_hw6_spark_ml_%RANDOM%_%RANDOM%"
mklink /J "%SPARK_ALIAS%" "%SPARK_HOME_REAL%" >nul 2>nul
if errorlevel 1 goto failed
set "SPARK_HOME=%SPARK_ALIAS%"
echo ============================================================
echo   HW6 - Resume Spark ML only (Iceberg tables are preserved)
echo ============================================================
echo.
python -u run_hw6_ml_only.py
set "RUN_EXIT=%ERRORLEVEL%"
if defined SPARK_ALIAS if exist "%SPARK_ALIAS%" rmdir "%SPARK_ALIAS%" >nul 2>nul
if not "%RUN_EXIT%"=="0" goto failed
echo.
echo Spark ML completed. Check results\spark_ml_metrics.json and screenshots\09_spark_ml_metrics.png.
echo Existing Bronze/Silver/Gold tables were not rebuilt.
echo.
pause
exit /b 0
:failed
if defined SPARK_ALIAS if exist "%SPARK_ALIAS%" rmdir "%SPARK_ALIAS%" >nul 2>nul
echo.
echo Spark ML failed. See logs\spark_ml_only.log.
echo.
pause
exit /b 1
