"""Настройки ДЗ №6. При необходимости меняются только значения в этом файле."""
from pathlib import Path
import os

PROJECT_DIR = Path(__file__).resolve().parent

# Исходный CSV. Можно положить файл в input/ или рядом с START_HW6.bat.
CSV_FILE_NAME = "it_vacancies_2024.csv"

# Вариант №2: Python-разработчик. Правило совпадает с ДЗ №3.
SEGMENT_WORD = "python"

# Локальный RustFS из ДЗ №3. Если CSV не найден локально, скрипт попробует
# скачать его из этого бакета. Пароль можно переопределить переменной среды.
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://127.0.0.1:9001")
S3_BUCKET = os.getenv("S3_BUCKET", "hh-lake")
S3_OBJECT_KEY = os.getenv("S3_OBJECT_KEY", CSV_FILE_NAME)
S3_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "admin")
S3_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "MySecretPassword123")
S3_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

# Локальное хранилище Iceberg + SQLite-каталог.
# Важно для Windows: PyArrow/PyIceberg может некорректно обработать URI file://,
# если в пути есть кириллица (Path.as_uri() превращает её в %D0%...).
# Поэтому сам каталог и warehouse размещаются в ASCII-пути вне папки проекта.
def _iceberg_storage_root() -> Path:
    local_app_data = os.getenv("LOCALAPPDATA")
    if local_app_data:
        candidate = Path(local_app_data) / "HW6" / "iceberg_catalog"
        # Исключаем пробелы, кириллицу и спецсимволы, которые могут кодироваться в URI.
        candidate_text = str(candidate)
        if all(ch.isascii() and (ch.isalnum() or ch in "\\/:._-") for ch in candidate_text):
            return candidate

    if os.name == "nt":
        # Резервный короткий ASCII-путь, если профиль Windows содержит не-ASCII символы.
        system_drive = os.getenv("SystemDrive", "C:")
        return Path(system_drive) / "_hw6_iceberg_catalog"

    # На Linux/macOS папка проекта обычно не требует Windows URI-обхода.
    return PROJECT_DIR / "catalog"


CATALOG_DIR = _iceberg_storage_root()
WAREHOUSE_DIR = CATALOG_DIR / "warehouse"
SQLITE_CATALOG = CATALOG_DIR / "catalog.db"

RESULTS_DIR = PROJECT_DIR / "results"
SCREENSHOTS_DIR = PROJECT_DIR / "screenshots"
LOGS_DIR = PROJECT_DIR / "logs"
MODELS_DIR = PROJECT_DIR / "models"

# Локальный Spark. 2g — умеренное значение для обычного учебного ПК.
SPARK_MASTER = "local[*]"
SPARK_DRIVER_MEMORY = "2g"
SPARK_SHUFFLE_PARTITIONS = "8"

# Правила расчёта медианы.
INITIAL_MIN_SALARY_COUNT = 30
NEW_MIN_SALARY_COUNT = 10
MIN_SALARY_RUB = 10_000.0
MAX_SALARY_RUB = 2_000_000.0
GROSS_TAX_RATE = 0.13

# Spark ML: количество признаков и число итераций логистической регрессии.
ML_HASHING_FEATURES = 1 << 15
ML_MAX_ITER = 12
