@echo off
setlocal EnableExtensions

rem Reopen this batch in a persistent CMD window so errors never disappear.
if /I not "%~1"=="__HW6_KEEP_OPEN__" (
    start "HW6 - PySpark and Iceberg" "%ComSpec%" /k ""%~f0" __HW6_KEEP_OPEN__"
    exit /b
)

chcp 65001 >nul
cd /d "%~dp0"
title HW6 - PySpark and Iceberg

set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
set "SPARK_LOCAL_IP=127.0.0.1"
set "PYARROW_IGNORE_TIMEZONE=1"
rem Do not inherit a stale Spark installation from another lab.
set "SPARK_HOME="
set "LOG_DIR=%~dp0logs"
set "LAUNCH_LOG=%LOG_DIR%\launcher.log"

if not exist "%LOG_DIR%" mkdir "%LOG_DIR%" >nul 2>nul
> "%LAUNCH_LOG%" echo HW6 launcher started: %DATE% %TIME%
>>"%LAUNCH_LOG%" echo Project folder: %CD%

echo ============================================================
echo   HW6 - Bronze / Silver / Gold / Iceberg / Spark ML
echo ============================================================
echo Project: %CD%
echo Launch log: %LAUNCH_LOG%
echo.

if not exist "run_hw6.py" goto wrong_folder
if not exist "requirements.txt" goto wrong_folder
if not exist "config.py" goto wrong_folder

where java >nul 2>nul
if errorlevel 1 goto java_missing
java -version >>"%LAUNCH_LOG%" 2>&1

echo [CHECK] Java found.
where py >nul 2>nul
if not errorlevel 1 goto python_launcher_found
where python >nul 2>nul
if errorlevel 1 goto python_missing

:python_command_found
if exist ".venv\Scripts\python.exe" goto venv_ready
python -m venv .venv >>"%LAUNCH_LOG%" 2>&1
if errorlevel 1 goto venv_failed
goto venv_ready

:python_launcher_found
if exist ".venv\Scripts\python.exe" goto venv_ready

echo [CHECK] Looking for Python 3.10 - 3.13...
py -3.13 -m venv .venv >>"%LAUNCH_LOG%" 2>&1
if not errorlevel 1 goto venv_ready
py -3.12 -m venv .venv >>"%LAUNCH_LOG%" 2>&1
if not errorlevel 1 goto venv_ready
py -3.11 -m venv .venv >>"%LAUNCH_LOG%" 2>&1
if not errorlevel 1 goto venv_ready
py -3.10 -m venv .venv >>"%LAUNCH_LOG%" 2>&1
if not errorlevel 1 goto venv_ready

rem If the py launcher exists but has no matching registered version,
rem try the regular python command as a fallback.
where python >nul 2>nul
if errorlevel 1 goto venv_failed
python -m venv .venv >>"%LAUNCH_LOG%" 2>&1
if errorlevel 1 goto venv_failed

goto venv_ready

:venv_ready
if not exist ".venv\Scripts\python.exe" goto venv_failed
call ".venv\Scripts\activate.bat"
if errorlevel 1 goto activate_failed

python -c "import sys; print('Python:', sys.version); raise SystemExit(0 if (3, 10) <= sys.version_info[:2] <= (3, 13) else 1)" >>"%LAUNCH_LOG%" 2>&1
if errorlevel 1 goto python_version_failed

set "PYSPARK_PYTHON=%CD%\.venv\Scripts\python.exe"
set "PYSPARK_DRIVER_PYTHON=%CD%\.venv\Scripts\python.exe"

echo [1/2] Checking Python packages...
rem Avoid contacting PyPI on every run when the complete environment is already installed.
python -c "import pyspark, pyiceberg, boto3, pandas, matplotlib, pyarrow; assert pyspark.__version__ == '4.0.1'; print('Dependencies OK. PySpark:', pyspark.__version__)" >nul 2>nul
if not errorlevel 1 goto packages_ready

echo [CHECK] One or more packages are missing. Installing requirements...
python -m pip --version
if errorlevel 1 goto pip_failed
python -m pip install -r requirements.txt
if errorlevel 1 goto pip_failed

:packages_ready
echo [CHECK] Python dependencies are ready.

rem Spark 4.0.x bundles Hadoop 3.4.1. On Windows Hadoop needs winutils.exe
rem for local Parquet writes; install the matching native tools once if absent.
if not defined LOCALAPPDATA set "LOCALAPPDATA=%USERPROFILE%\AppData\Local"
set "HADOOP_HOME=%LOCALAPPDATA%\HW6\hadoop-3.4.1"
if not exist "%HADOOP_HOME%\bin\winutils.exe" (
    echo.
    echo [CHECK] Installing Windows Hadoop 3.4.1 native tools...
    powershell -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0setup_hadoop_windows.ps1" -InstallDir "%HADOOP_HOME%"
    if errorlevel 1 goto hadoop_install_failed
)
if not exist "%HADOOP_HOME%\bin\winutils.exe" goto hadoop_install_failed
set "PATH=%HADOOP_HOME%\bin;%PATH%"
echo [CHECK] HADOOP_HOME: %HADOOP_HOME%
echo [CHECK] winutils.exe found.
>>"%LAUNCH_LOG%" echo HADOOP_HOME: %HADOOP_HOME%

rem Point Spark to the distribution bundled with this virtual environment.
for /f "delims=" %%I in ('python -c "import pathlib,pyspark; print(pathlib.Path(pyspark.__file__).resolve().parent)"') do set "SPARK_HOME_REAL=%%I"
if not defined SPARK_HOME_REAL goto spark_home_failed
if not exist "%SPARK_HOME_REAL%\bin\spark-submit.cmd" goto spark_home_failed

rem Spark's Windows .cmd launch chain may fail to pass a classpath containing
rem non-ASCII folder names. Create an ASCII directory junction on the system
rem drive and use it as SPARK_HOME. This does not copy or move the PySpark JARs.
set "SPARK_ALIAS=%SystemDrive%\_hw6_spark_%RANDOM%_%RANDOM%"
mklink /J "%SPARK_ALIAS%" "%SPARK_HOME_REAL%" >nul 2>nul
if errorlevel 1 goto spark_alias_failed
set "SPARK_HOME=%SPARK_ALIAS%"

rem Make the Java selected through PATH the same Java used by Spark's scripts.
rem A stale JAVA_HOME from another lab can otherwise override it.
set "JAVA_HOME="

echo [CHECK] PySpark installation: %SPARK_HOME_REAL%
echo [CHECK] ASCII Spark path: %SPARK_HOME%
>>"%LAUNCH_LOG%" echo PySpark installation: %SPARK_HOME_REAL%
>>"%LAUNCH_LOG%" echo ASCII Spark path: %SPARK_HOME%

rem Test that Java can actually load SparkSubmit from the installed JARs
rem before starting the full PySpark/Iceberg pipeline.
echo [CHECK] Testing SparkSubmit classpath...
java -cp "%SPARK_HOME%\jars\*" org.apache.spark.deploy.SparkSubmit --version
if errorlevel 1 goto spark_class_test_failed

echo.
echo [2/2] Running the HW6 pipeline...
echo.
python -u run_hw6.py
set "PIPELINE_EXIT=%ERRORLEVEL%"
if defined SPARK_ALIAS if exist "%SPARK_ALIAS%" rmdir "%SPARK_ALIAS%" >nul 2>nul
if not "%PIPELINE_EXIT%"=="0" goto pipeline_failed

echo.
echo ============================================================
echo DONE. Check results, screenshots, catalog and logs folders.
echo ============================================================
echo Launch details: %LAUNCH_LOG%
echo Main log: logs\run.log
echo.
pause
exit /b 0

:wrong_folder
echo ERROR: The project was not extracted completely.
echo This folder must contain run_hw6.py, config.py and requirements.txt.
echo Extract the whole ZIP archive, then run START_HW6.bat inside hw6_automation.
>>"%LAUNCH_LOG%" echo ERROR: Project files are missing. Wrong folder or archive not extracted.
goto finish_error

:java_missing
echo ERROR: Java was not found in PATH.
echo Install JDK 17 or newer, then reopen this window and try again.
>>"%LAUNCH_LOG%" echo ERROR: java command was not found in PATH.
goto finish_error

:python_missing
echo ERROR: Python 3.10 - 3.13 was not found.
echo Install Python and enable the Add Python to PATH option.
>>"%LAUNCH_LOG%" echo ERROR: Neither py nor python command was found.
goto finish_error

:venv_failed
echo ERROR: Could not create the virtual environment.
echo Check that Python 3.10 - 3.13 is installed. See launcher.log.
>>"%LAUNCH_LOG%" echo ERROR: venv creation failed.
goto finish_error

:activate_failed
echo ERROR: Could not activate .venv.
>>"%LAUNCH_LOG%" echo ERROR: venv activation failed.
goto finish_error

:python_version_failed
echo ERROR: The selected Python version must be 3.10 - 3.13.
echo Install a supported version and remove the .venv folder before retrying.
>>"%LAUNCH_LOG%" echo ERROR: Unsupported Python version.
goto finish_error

:pip_failed
echo ERROR: Package installation failed. Check internet access and launcher.log.
>>"%LAUNCH_LOG%" echo ERROR: pip command failed.
goto finish_error

:spark_home_failed
echo ERROR: Could not locate spark-submit.cmd inside the installed PySpark package.
echo Delete the .venv folder and run START_HW6.bat again to reinstall packages.
>>"%LAUNCH_LOG%" echo ERROR: PySpark installation is missing bin\spark-submit.cmd.
goto finish_error


:hadoop_install_failed
echo ERROR: Could not install the Windows Hadoop 3.4.1 tools.
echo Check internet access to api.github.com and github.com, then run START_HW6.bat again.
echo You can also inspect the PowerShell error printed above.
>>"%LAUNCH_LOG%" echo ERROR: Hadoop winutils installation failed or winutils.exe is missing.
goto finish_error

:spark_alias_failed
echo ERROR: Could not create the ASCII Spark directory junction.
echo Try moving the project to a simple path such as C:\HW6 and run again.
>>"%LAUNCH_LOG%" echo ERROR: mklink /J failed for SPARK_HOME alias.
goto finish_error

:spark_class_test_failed
echo ERROR: Java cannot load org.apache.spark.deploy.SparkSubmit from the PySpark JARs.
echo This indicates a damaged or incomplete PySpark JAR set, or an incompatible Java installation.
echo Send logs\launcher.log and the output above for diagnosis.
>>"%LAUNCH_LOG%" echo ERROR: Direct SparkSubmit classpath test failed.
goto finish_error

:pipeline_failed
echo ERROR: The HW6 pipeline failed. Check logs\run.log and results\run_summary.json.
>>"%LAUNCH_LOG%" echo ERROR: run_hw6.py returned a non-zero exit code.
goto finish_error

:finish_error
if defined SPARK_ALIAS if exist "%SPARK_ALIAS%" rmdir "%SPARK_ALIAS%" >nul 2>nul
echo.
echo ---------------- DIAGNOSTICS ----------------
echo Project folder: %CD%
echo Launcher log: %LAUNCH_LOG%
if exist "logs\run.log" echo Pipeline log: %CD%\logs\run.log
if exist "results\run_summary.json" echo Summary: %CD%\results\run_summary.json
echo ------------------------------------------------
echo.
pause
exit /b 1
