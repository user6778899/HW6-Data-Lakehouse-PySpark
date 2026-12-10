from __future__ import annotations

import csv
import json
import logging
import os
import re
import shutil
import sys
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import boto3
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import pyarrow as pa
import pyspark
from botocore.exceptions import BotoCoreError, ClientError
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, NaiveBayes
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import HashingTF, IDF, RegexTokenizer, StopWordsRemover
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window
from pyiceberg.catalog import load_catalog

import config


# -----------------------------------------------------------------------------
# Общие функции
# -----------------------------------------------------------------------------

def prepare_directories() -> None:
    for path in [config.CATALOG_DIR, config.WAREHOUSE_DIR, config.RESULTS_DIR,
                 config.SCREENSHOTS_DIR, config.LOGS_DIR, config.MODELS_DIR,
                 config.PROJECT_DIR / "tmp" / "spark"]:
        path.mkdir(parents=True, exist_ok=True)


def setup_logging() -> logging.Logger:
    logger = logging.getLogger("hw6")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s", "%H:%M:%S")

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    logger.addHandler(console)

    file_handler = logging.FileHandler(config.LOGS_DIR / "run.log", mode="w", encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    return logger


def save_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file:
        json.dump(data, file, ensure_ascii=False, indent=2, default=str)


def iceberg_location_to_path(location: str) -> Path:
    if location.startswith("file://"):
        parsed = urlparse(location)
        raw_path = unquote(parsed.path)
        if os.name == "nt" and re.match(r"^/[A-Za-z]:", raw_path):
            raw_path = raw_path[1:]
        return Path(raw_path)
    return Path(location)


def quote_spark_col(name: str):
    return F.col("`" + name.replace("`", "``") + "`")


def find_column(columns: list[str], names: tuple[str, ...], required: bool = False) -> str | None:
    lookup = {str(c).strip().lower(): c for c in columns}
    for name in names:
        if name.lower() in lookup:
            return lookup[name.lower()]
    if required:
        raise ValueError(
            "В CSV не найдена обязательная колонка. Ожидалась одна из: " + ", ".join(names)
            + "\nКолонки файла: " + ", ".join(columns)
        )
    return None


def clean_column_names(df: DataFrame) -> DataFrame:
    """Очищаем пробелы по краям заголовков и делаем имена уникальными."""
    used: set[str] = set()
    new_names: list[str] = []
    for old in df.columns:
        base = str(old).strip() or "column"
        new = base
        suffix = 2
        while new.lower() in used:
            new = f"{base}_{suffix}"
            suffix += 1
        used.add(new.lower())
        new_names.append(new)
    return df.toDF(*new_names)


def parse_date(column):
    raw = F.trim(column.cast("string"))
    return F.coalesce(
        F.to_timestamp(raw),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ssXXX"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ss.SSSZ"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ssZ"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        F.to_timestamp(raw, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(raw, "yyyy-MM-dd"),
    )


def parse_number(column):
    """Преобразуем строковую сумму в double; пробелы и валютные символы удаляются."""
    raw = F.trim(column.cast("string"))
    cleaned = F.regexp_replace(raw, r"[^0-9,\.\-]", "")
    # В учебном наборе зарплаты обычно записаны целыми числами. Запятая считается
    # десятичным разделителем, если в строке нет точки.
    normalized = F.when(
        cleaned.contains(",") & (~cleaned.contains(".")),
        F.regexp_replace(cleaned, ",", "."),
    ).otherwise(F.regexp_replace(cleaned, ",", ""))
    return F.when((raw.isNull()) | (cleaned == ""), F.lit(None).cast("double")).otherwise(
        normalized.cast("double")
    )


def split_skills(column, drop_empty: bool = True):
    """Разбираем строку навыков в массив, снимая лишние пробелы и кавычки."""
    cleaned = F.regexp_replace(column.cast("string"), r"[\[\]\(\)\"']", "")
    parts = F.transform(F.split(cleaned, r"[,;\n\r]"), lambda value: F.trim(value))
    if drop_empty:
        parts = F.filter(parts, lambda value: value != "")
    return parts


def spark_to_arrow(df: DataFrame, schema: pa.Schema) -> pa.Table:
    """Переносим уже агрегированный/отфильтрованный результат из Spark в PyIceberg."""
    pdf = df.toPandas()
    return pa.Table.from_pandas(pdf, schema=schema, preserve_index=False)


def reset_local_catalog(logger: logging.Logger) -> None:
    """Каждый запуск создаёт чистый каталог, чтобы результаты не дублировались."""
    if config.WAREHOUSE_DIR.exists():
        shutil.rmtree(config.WAREHOUSE_DIR, ignore_errors=True)
    config.WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    for sqlite_sidecar in [
        config.SQLITE_CATALOG,
        Path(str(config.SQLITE_CATALOG) + "-wal"),
        Path(str(config.SQLITE_CATALOG) + "-shm"),
    ]:
        if sqlite_sidecar.exists():
            sqlite_sidecar.unlink()
    logger.info("Локальный каталог SQLite и warehouse подготовлены с нуля.")
    logger.info("ASCII-путь каталога Iceberg: %s", config.CATALOG_DIR.resolve())
    logger.info("ASCII-путь warehouse Iceberg: %s", config.WAREHOUSE_DIR.resolve())


# -----------------------------------------------------------------------------
# Получение исходного CSV
# -----------------------------------------------------------------------------

def locate_csv(logger: logging.Logger) -> Path:
    candidates = [
        config.PROJECT_DIR / "input" / config.CSV_FILE_NAME,
        config.PROJECT_DIR / config.CSV_FILE_NAME,
        Path.cwd() / config.CSV_FILE_NAME,
        Path.cwd() / "input" / config.CSV_FILE_NAME,
    ]
    for candidate in candidates:
        if candidate.exists() and candidate.is_file():
            logger.info("Найден исходный CSV: %s", candidate)
            return candidate.resolve()

    # Автоматическая загрузка из RustFS по настройкам из ЛР №3.
    target = config.PROJECT_DIR / "input" / config.CSV_FILE_NAME
    target.parent.mkdir(parents=True, exist_ok=True)
    logger.info("CSV локально не найден. Пробую скачать %s из RustFS (%s / %s)...",
                config.S3_OBJECT_KEY, config.S3_ENDPOINT_URL, config.S3_BUCKET)
    try:
        client = boto3.client(
            "s3",
            endpoint_url=config.S3_ENDPOINT_URL,
            aws_access_key_id=config.S3_ACCESS_KEY,
            aws_secret_access_key=config.S3_SECRET_KEY,
            region_name=config.S3_REGION,
        )
        client.download_file(config.S3_BUCKET, config.S3_OBJECT_KEY, str(target))
        logger.info("CSV скачан из RustFS: %s", target)
        return target.resolve()
    except (BotoCoreError, ClientError, OSError) as exc:
        raise FileNotFoundError(
            "Не удалось найти исходный CSV и скачать его из RustFS.\n"
            f"Положи файл {config.CSV_FILE_NAME} в папку input рядом с START_HW6.bat.\n"
            "Либо запусти RustFS из ЛР №3 и проверь бакет hh-lake и объект "
            "it_vacancies_2024.csv.\n"
            f"Причина подключения: {exc}"
        ) from exc


# -----------------------------------------------------------------------------
# Spark и Iceberg
# -----------------------------------------------------------------------------

def create_spark(logger: logging.Logger) -> SparkSession:
    # На компьютере могут остаться системные SPARK_HOME / SPARK_CONF_DIR
    # от другой лабораторной или отдельной установки Spark. Если SPARK_HOME
    # указывает не на ту сборку, Java не находит org.apache.spark.deploy.SparkSubmit.
    # Поэтому используем Spark, установленный вместе с PySpark в текущем .venv.
    pyspark_install = Path(pyspark.__file__).resolve().parent
    # On Windows, Java's batch launch chain can mis-handle non-ASCII paths
    # in the classpath. START_HW6.bat creates an ASCII junction and passes it
    # as SPARK_HOME. Keep that alias as-is (do NOT resolve the junction here).
    spark_home_env = os.environ.get("SPARK_HOME", "").strip()
    if spark_home_env and (Path(spark_home_env) / "jars").is_dir():
        pyspark_home = Path(spark_home_env)
    else:
        pyspark_home = pyspark_install

    submit_name = "spark-submit.cmd" if os.name == "nt" else "spark-submit"
    submit_path = pyspark_home / "bin" / submit_name
    jars_dir = pyspark_home / "jars"
    core_jars = sorted(jars_dir.glob("spark-core_*.jar"))

    if not submit_path.is_file():
        raise RuntimeError(
            "В установленном PySpark не найден запускаемый файл Spark: "
            f"{submit_path}. Удали папку .venv и запусти START_HW6.bat заново."
        )
    if not core_jars:
        raise RuntimeError(
            f"В установленном PySpark отсутствуют Spark JAR-файлы: {jars_dir}. "
            "Удали папку .venv и запусти START_HW6.bat заново."
        )

    # On Windows, Hadoop's local filesystem invokes winutils.exe when Spark
    # writes Parquet files. Spark 4.0.x bundles Hadoop 3.4.1, so the launcher
    # installs the matching Windows native tools and sets HADOOP_HOME.
    if os.name == "nt":
        hadoop_home_text = os.environ.get("HADOOP_HOME", "").strip()
        if not hadoop_home_text:
            local_app_data = os.environ.get("LOCALAPPDATA", str(Path.home() / "AppData" / "Local"))
            hadoop_home_text = str(Path(local_app_data) / "HW6" / "hadoop-3.4.1")
        hadoop_home = Path(hadoop_home_text)
        winutils_path = hadoop_home / "bin" / "winutils.exe"
        if not winutils_path.is_file():
            raise RuntimeError(
                "Для локальной записи Parquet в Windows нужен winutils.exe. "
                f"Файл не найден: {winutils_path}. "
                "Запусти START_HW6.bat: он автоматически установит Hadoop 3.4.1 tools."
            )
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["PATH"] = str(hadoop_home / "bin") + os.pathsep + os.environ.get("PATH", "")
        logger.info("Hadoop Windows tools: %s", winutils_path)

    # Главное исправление: явно направляем PySpark на собственную сборку,
    # а не на возможный старый/неполный SPARK_HOME из Windows.
    os.environ["SPARK_HOME"] = str(pyspark_home)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYARROW_IGNORE_TIMEZONE"] = "1"

    logger.info("PySpark version: %s", pyspark.__version__)
    logger.info("Используется SPARK_HOME: %s", pyspark_home)
    logger.info("Spark submit: %s", submit_path)
    logger.info("Spark core JAR: %s", core_jars[0])

    spark = (
        SparkSession.builder
        .appName("HW6-Data-Lakehouse-Python-Variant")
        .master(config.SPARK_MASTER)
        .config("spark.driver.memory", config.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", config.SPARK_SHUFFLE_PARTITIONS)
        .config("spark.default.parallelism", config.SPARK_SHUFFLE_PARTITIONS)
        .config("spark.driver.maxResultSize", "1g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.local.dir", str(config.PROJECT_DIR / "tmp" / "spark"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Spark запущен: %s", spark.version)
    return spark


def create_iceberg_catalog(logger: logging.Logger):
    uri = "sqlite:///" + config.SQLITE_CATALOG.resolve().as_posix()
    catalog = load_catalog(
        "hw6",
        type="sql",
        uri=uri,
        # Pass a native local path (C:\... on Windows), not file:///C:/... .
        # PyIceberg PyArrowFileIO recognises Windows drive paths directly;
        # converting them to file URIs makes PyArrow see an invalid /C:/ path.
        warehouse=str(config.WAREHOUSE_DIR.resolve()),
    )
    for namespace in ["bronze", "silver", "gold"]:
        try:
            catalog.create_namespace(namespace)
        except Exception:
            # Повторный запуск в уже созданном namespace допустим.
            if not catalog.namespace_exists(namespace):
                raise
    logger.info("PyIceberg подключён к SQLite-каталогу: %s", config.SQLITE_CATALOG)
    return catalog


def spark_read_iceberg_table(table, spark: SparkSession) -> DataFrame:
    """Получаем список файлов из актуального Iceberg snapshot и читаем их в Spark."""
    # Берём только data files: inspect.files() также может вернуть delete files.
    files_arrow = table.inspect.data_files()
    if "file_path" not in files_arrow.column_names:
        raise RuntimeError(f"В метаданных таблицы {table.name()} не найден file_path.")
    file_paths = files_arrow.column("file_path").to_pylist()
    if not file_paths:
        raise RuntimeError(f"В Iceberg-таблице {table.name()} нет файлов данных.")
    local_paths = [str(iceberg_location_to_path(path)) for path in file_paths]
    return spark.read.option("recursiveFileLookup", "true").parquet(*local_paths)


def make_arrow_silver_schema() -> pa.Schema:
    return pa.schema([
        pa.field("vacancy_id", pa.string()),
        pa.field("name", pa.string()),
        pa.field("area", pa.string()),
        pa.field("description", pa.string()),
        pa.field("published_at", pa.timestamp("us")),
        pa.field("published_month", pa.string()),
        pa.field("salary_from", pa.float64()),
        pa.field("salary_to", pa.float64()),
        pa.field("salary_gross", pa.bool_()),
        pa.field("salary_currency", pa.string()),
        pa.field("salary_rub", pa.float64()),
        pa.field("skills", pa.list_(pa.string())),
    ])


def make_arrow_gold_schema() -> pa.Schema:
    return pa.schema([
        pa.field("stack_size", pa.int32()),
        pa.field("stack", pa.string()),
        pa.field("vacancy_count", pa.int64()),
        pa.field("salary_count", pa.int64()),
        pa.field("median_salary", pa.float64()),
    ])


def make_arrow_raw_schema(columns: list[str]) -> pa.Schema:
    return pa.schema([pa.field(name, pa.string()) for name in columns])


def create_partitioned_silver_table(catalog, schema: pa.Schema):
    # PyIceberg создаёт Iceberg-таблицу и identity-партицию по месяцу публикации.
    with catalog.create_table_transaction("silver.vacancies", schema=schema) as transaction:
        with transaction.update_spec() as update_spec:
            update_spec.add_identity("published_month")
    return catalog.load_table("silver.vacancies")


# -----------------------------------------------------------------------------
# Этап 1 — Bronze
# -----------------------------------------------------------------------------

def build_bronze(csv_path: Path, spark: SparkSession, catalog, logger: logging.Logger):
    logger.info("ЭТАП 1 / BRONZE: читаю CSV как строки без автоматической типизации.")
    raw_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("encoding", "UTF-8")
        .option("multiLine", True)
        .option("quote", '"')
        .option("escape", '"')
        .csv(str(csv_path))
    )
    raw_df = clean_column_names(raw_df)
    for col_name, dtype in raw_df.dtypes:
        if dtype != "string":
            raw_df = raw_df.withColumn(col_name, quote_spark_col(col_name).cast("string"))

    # Count and Parquet write are separate Spark actions. Cache the parsed CSV
    # so Spark does not parse the full source file twice.
    raw_df = raw_df.persist(StorageLevel.MEMORY_AND_DISK)
    row_count = raw_df.count()
    if row_count == 0:
        raise ValueError("CSV прочитан, но в нём нет строк с вакансиями.")

    raw_table_path = config.WAREHOUSE_DIR / "bronze" / "vacancies_raw"
    import_path = raw_table_path / "import_parquet"
    if import_path.exists():
        shutil.rmtree(import_path, ignore_errors=True)
    import_path.mkdir(parents=True, exist_ok=True)

    # Spark выполняет чтение исходного CSV, а запись в Iceberg регистрируется
    # PyIceberg через add_files. Сами файлы — Parquet, типы всех колонок string.
    raw_df.write.mode("overwrite").option("compression", "snappy").parquet(str(import_path))
    raw_schema = make_arrow_raw_schema(raw_df.columns)
    bronze_table = catalog.create_table(
        "bronze.vacancies_raw",
        schema=raw_schema,
        location=str(raw_table_path.resolve()),
        properties={"write.format.default": "parquet"},
    )
    parquet_files = sorted(import_path.glob("*.parquet"))
    if not parquet_files:
        raise RuntimeError("Spark не создал Parquet-файлы для слоя Bronze.")
    # add_files also receives native local paths for Windows compatibility.
    bronze_table.add_files([str(p.resolve()) for p in parquet_files])
    bronze_table.refresh()
    raw_df.unpersist()

    logger.info("Bronze заполнен: строк=%s, колонок=%s, Parquet-файлов=%s",
                f"{row_count:,}".replace(",", " "), len(raw_df.columns), len(parquet_files))
    logger.info("Все %s колонок исходного CSV сохранены строковыми.", len(raw_df.columns))
    return bronze_table, raw_df.columns, row_count


# -----------------------------------------------------------------------------
# Этап 2 — Silver + проверки качества
# -----------------------------------------------------------------------------

def build_silver_df(raw_df: DataFrame, logger: logging.Logger) -> tuple[DataFrame, DataFrame, dict[str, Any]]:
    cols = raw_df.columns
    name_col = find_column(cols, ("name", "vacancy_name", "title"), required=True)
    date_col = find_column(cols, ("published_at", "publication_date", "published", "created_at", "date"), required=True)
    skills_col = find_column(cols, ("key_skills", "skills", "professional_skills"), required=True)
    from_col = find_column(cols, ("salary_from", "salary.from", "salary_min", "salary_minimum"))
    to_col = find_column(cols, ("salary_to", "salary.to", "salary_to", "salary_max", "salary_maximum"))
    gross_col = find_column(cols, ("salary_gross", "gross", "is_gross"))
    currency_col = find_column(cols, ("salary_currency", "currency", "salary.currency"))
    area_col = find_column(cols, ("area", "city", "region"))
    description_col = find_column(cols, ("description", "vacancy_description", "snippet"))
    id_col = find_column(cols, ("id", "vacancy_id"))

    name = F.trim(quote_spark_col(name_col).cast("string"))
    published_at = parse_date(quote_spark_col(date_col))
    skills = split_skills(quote_spark_col(skills_col), drop_empty=True)

    salary_from = parse_number(quote_spark_col(from_col)) if from_col else F.lit(None).cast("double")
    salary_to = parse_number(quote_spark_col(to_col)) if to_col else F.lit(None).cast("double")
    # Как и в analytics.py из ДЗ №3, репрезентативная зарплата — середина диапазона.
    # Если одна из границ отсутствует, медиану по такой вакансии не считаем.
    salary_candidate = F.when(
        salary_from.isNotNull() & salary_to.isNotNull(), (salary_from + salary_to) / F.lit(2.0)
    ).otherwise(F.lit(None).cast("double"))

    if gross_col:
        gross_text = F.lower(F.trim(quote_spark_col(gross_col).cast("string")))
        salary_gross = gross_text.isin("true", "1", "yes", "да", "gross", "y")
    else:
        salary_gross = F.lit(False)

    if currency_col:
        currency = F.upper(F.trim(quote_spark_col(currency_col).cast("string")))
        currency_ok = currency.isin("RUR", "RUB", "РУБ", "РУБ.")
    else:
        # В отсутствие отдельной колонки валюты предполагаем рубли,
        # поскольку исходный файл относится к российскому рынку вакансий.
        currency = F.lit("RUR")
        currency_ok = F.lit(True)

    salary_net_candidate = F.when(
        salary_gross,
        salary_candidate * F.lit(1.0 - config.GROSS_TAX_RATE),
    ).otherwise(salary_candidate)

    if area_col:
        area = quote_spark_col(area_col).cast("string")
    else:
        area = F.lit(None).cast("string")

    if description_col:
        description = F.coalesce(quote_spark_col(description_col).cast("string"), F.lit(""))
        description = F.regexp_replace(description, r"<[^>]*>", " ")
        description = F.regexp_replace(description, r"\s+", " ")
    else:
        description = F.lit("")

    if id_col:
        vacancy_id = quote_spark_col(id_col).cast("string")
    else:
        vacancy_id = F.monotonically_increasing_id().cast("string")

    candidates = (
        raw_df
        .filter(F.lower(name).contains(config.SEGMENT_WORD))
        .select(
            vacancy_id.alias("vacancy_id"),
            name.alias("name"),
            area.alias("area"),
            description.alias("description"),
            published_at.alias("published_at"),
            salary_from.alias("salary_from"),
            salary_to.alias("salary_to"),
            salary_gross.cast("boolean").alias("salary_gross"),
            currency.alias("salary_currency"),
            salary_candidate.alias("salary_candidate"),
            salary_net_candidate.alias("salary_net_candidate"),
            currency_ok.alias("currency_ok"),
            skills.alias("skills"),
        )
        .withColumn("published_month", F.date_format(F.col("published_at"), "yyyy-MM"))
    )

    required_ok = (
        F.col("name").isNotNull() & (F.col("name") != "") & F.col("published_at").isNotNull()
    )
    date_not_future = F.col("published_at").isNotNull() & (F.col("published_at") <= F.current_timestamp())
    skills_ok = F.size(F.col("skills")) > 0
    salary_range_ok = F.col("salary_net_candidate").between(config.MIN_SALARY_RUB, config.MAX_SALARY_RUB)
    salary_order_checked = F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull()
    salary_order_ok = (~salary_order_checked) | (F.col("salary_from") <= F.col("salary_to"))
    currency_checked = F.col("salary_candidate").isNotNull()
    currency_pass = (~currency_checked) | F.col("currency_ok")

    # Выполняем все шесть проверок одним Spark action. До оптимизации каждая
    # проверка запускала отдельный agg().first(), повторно вычисляя общий план.
    candidates = candidates.persist(StorageLevel.MEMORY_AND_DISK)
    check_definitions = [
        ("required_fields", "Обязательные поля: название и дата публикации не пустые.", F.lit(True), required_ok),
        ("date_not_future", "Дата публикации не позже текущего момента; ловит ошибочные даты из будущего.", F.col("published_at").isNotNull(), date_not_future),
        ("salary_range", "Зарплата на руки в диапазоне 10 000–2 000 000 руб.; ловит выбросы и ошибки единиц измерения.", F.col("salary_net_candidate").isNotNull(), salary_range_ok),
        ("salary_bounds_order", "Нижняя граница не превышает верхнюю; ловит перепутанные salary_from и salary_to.", salary_order_checked, salary_order_ok),
        ("skills_parsed", "После разбора массива есть хотя бы один непустой навык; ловит пустые и повреждённые строки.", F.lit(True), skills_ok),
        ("currency_rub", "Для расчёта в рублях принимаются только RUR/RUB; ловит смешение валют.", currency_checked, currency_pass),
    ]
    quality_aggregations = [F.count(F.lit(1)).alias("total_rows")]
    for index, (_, _, checked_expr, passed_expr) in enumerate(check_definitions):
        quality_aggregations.extend([
            F.sum(F.when(checked_expr, 1).otherwise(0)).alias(f"checked_{index}"),
            F.sum(F.when(checked_expr & passed_expr, 1).otherwise(0)).alias(f"passed_{index}"),
        ])
    quality_stats = candidates.agg(*quality_aggregations).first()
    total = int(quality_stats["total_rows"] or 0)
    quality_rows: list[dict[str, Any]] = []
    for index, (check_id, explanation, _, _) in enumerate(check_definitions):
        checked = int(quality_stats[f"checked_{index}"] or 0)
        passed = int(quality_stats[f"passed_{index}"] or 0)
        quality_rows.append({
            "check": check_id,
            "explanation": explanation,
            "checked_rows": checked,
            "passed_rows": passed,
            "failed_rows": checked - passed,
        })

    salary_valid = (
        F.col("salary_net_candidate").between(config.MIN_SALARY_RUB, config.MAX_SALARY_RUB)
        & salary_order_ok
        & currency_pass
    )
    cleaned = (
        candidates
        .filter(required_ok & date_not_future & skills_ok)
        .withColumn("salary_rub", F.when(salary_valid, F.col("salary_net_candidate")).otherwise(F.lit(None).cast("double")))
        .select(
            "vacancy_id", "name", "area", "description", "published_at", "published_month",
            "salary_from", "salary_to", "salary_gross", "salary_currency", "salary_rub", "skills",
        )
    ).persist(StorageLevel.MEMORY_AND_DISK)

    silver_stats = cleaned.agg(
        F.count(F.lit(1)).alias("silver_count"),
        F.count("salary_rub").alias("salary_valid_count"),
    ).first()
    silver_count = int(silver_stats["silver_count"] or 0)
    salary_valid_count = int(silver_stats["salary_valid_count"] or 0)
    quality_info = {
        "variant": 2,
        "segment_filter": "lower(name) contains 'python'",
        "source_python_vacancies": total,
        "silver_vacancies": silver_count,
        "vacancies_with_valid_salary": salary_valid_count,
        "removed_rows": total - silver_count,
        "checks": quality_rows,
        "gross_to_net_rule": f"gross salary × {1.0 - config.GROSS_TAX_RATE:.2f}; net salary left unchanged",
        "salary_range_rub": [config.MIN_SALARY_RUB, config.MAX_SALARY_RUB],
    }
    logger.info("Silver: Python-вакансий до очистки=%s, после очистки=%s, с корректной ЗП=%s",
                total, silver_count, salary_valid_count)
    for item in quality_rows:
        logger.info("Проверка %-20s checked=%s passed=%s failed=%s",
                    item["check"], item["checked_rows"], item["passed_rows"], item["failed_rows"])
    candidates.unpersist()
    return cleaned, candidates, quality_info


def write_silver(cleaned_df: DataFrame, catalog, logger: logging.Logger):
    schema = make_arrow_silver_schema()
    arrow_table = spark_to_arrow(cleaned_df.select(*schema.names), schema)
    if arrow_table.num_rows == 0:
        raise ValueError("После проверок качества не осталось Python-вакансий для Silver.")

    silver_table = create_partitioned_silver_table(catalog, schema)
    silver_table.append(arrow_table, snapshot_properties={"layer": "silver", "description": "cleaned Python vacancies"})
    silver_table.refresh()
    logger.info("Silver записан в Iceberg: %s строк, партиционирование published_month.", arrow_table.num_rows)
    return silver_table, arrow_table.num_rows


# -----------------------------------------------------------------------------
# Этап 3 — генерация стеков и Gold
# -----------------------------------------------------------------------------

def generate_stacks(base_df: DataFrame) -> DataFrame:
    """Генерация одиночных навыков, пар и троек в Spark без Python UDF."""
    skills_base = (
        base_df.select(F.array_sort("skills").alias("skills"), "salary_rub")
        .filter(F.size("skills") > 0)
    )

    singles = (
        skills_base
        .select("salary_rub", F.explode("skills").alias("skill"))
        .select(F.lit(1).cast("int").alias("stack_size"), F.col("skill").alias("stack"), "salary_rub")
    )

    pairs = (
        skills_base
        .select("skills", "salary_rub", F.posexplode("skills").alias("i", "skill1"))
        .select("skills", "salary_rub", "i", "skill1", F.posexplode("skills").alias("j", "skill2"))
        .filter(F.col("i") < F.col("j"))
        .select(
            F.lit(2).cast("int").alias("stack_size"),
            F.concat_ws(" + ", "skill1", "skill2").alias("stack"),
            "salary_rub",
        )
    )

    triples = (
        skills_base
        .select("skills", "salary_rub", F.posexplode("skills").alias("i", "skill1"))
        .select("skills", "salary_rub", "i", "skill1", F.posexplode("skills").alias("j", "skill2"))
        .filter(F.col("i") < F.col("j"))
        .select("skills", "salary_rub", "i", "j", "skill1", "skill2", F.posexplode("skills").alias("k", "skill3"))
        .filter(F.col("j") < F.col("k"))
        .select(
            F.lit(3).cast("int").alias("stack_size"),
            F.concat_ws(" + ", "skill1", "skill2", "skill3").alias("stack"),
            "salary_rub",
        )
    )
    return singles.unionByName(pairs).unionByName(triples)


def aggregate_stacks_base(base_df: DataFrame) -> DataFrame:
    """Один раз агрегируем стеки; порог медианы применяем уже к компактной витрине."""
    generated = generate_stacks(base_df)
    return generated.groupBy("stack_size", "stack").agg(
        F.count(F.lit(1)).cast("long").alias("vacancy_count"),
        F.count("salary_rub").cast("long").alias("salary_count"),
        F.expr("percentile_approx(salary_rub, 0.5, 10000)").cast("double").alias("median_candidate"),
    )


def apply_median_threshold(grouped: DataFrame, min_salary_count: int) -> DataFrame:
    """Получаем версию Gold с выбранным минимальным числом зарплат."""
    return grouped.select(
        "stack_size", "stack", "vacancy_count", "salary_count",
        F.when(F.col("salary_count") >= F.lit(min_salary_count), F.col("median_candidate"))
         .otherwise(F.lit(None).cast("double")).alias("median_salary"),
    )


def aggregate_stacks(base_df: DataFrame, min_salary_count: int) -> DataFrame:
    # Совместимая обёртка для независимого расчёта, например HW3 reference.
    return apply_median_threshold(aggregate_stacks_base(base_df), min_salary_count)


def create_gold_table(catalog, schema: pa.Schema):
    return catalog.create_table(
        "gold.skill_stacks",
        schema=schema,
        properties={"write.format.default": "parquet", "write.metadata.previous-versions-max": "20"},
    )


def write_gold_version(gold_table, gold_df: DataFrame, threshold: int, logger: logging.Logger, overwrite: bool):
    schema = make_arrow_gold_schema()
    arrow_table = spark_to_arrow(gold_df.orderBy("stack_size", F.desc("vacancy_count"), "stack"), schema)
    if arrow_table.num_rows == 0:
        raise ValueError("В Gold не сформировано ни одного стека навыков.")
    props = {"median_salary_min_count": str(threshold), "version": "hw3" if threshold == 30 else "threshold_10"}
    if overwrite:
        gold_table.overwrite(arrow_table, snapshot_properties=props)
    else:
        gold_table.append(arrow_table, snapshot_properties=props)
    gold_table.refresh()
    logger.info("Gold записан: строк=%s, порог вакансий с зарплатой=%s.", arrow_table.num_rows, threshold)
    return arrow_table


# -----------------------------------------------------------------------------
# Этап 4 — сопоставление с логикой ДЗ №3
# -----------------------------------------------------------------------------

def build_hw3_reference(raw_df: DataFrame, logger: logging.Logger) -> DataFrame:
    """Воспроизводим алгоритм mapper из приложенного lab3.py на том же CSV."""
    name_col = find_column(raw_df.columns, ("name", "vacancy_name", "title"), required=True)
    skills_col = find_column(raw_df.columns, ("key_skills", "skills", "professional_skills"), required=True)
    raw_skills = F.transform(
        F.split(quote_spark_col(skills_col).cast("string"), ","),
        lambda value: F.trim(value),
    )
    # В lab3.py пустые элементы не удалялись, а пары/тройки сортировались перед combinations.
    return (
        raw_df.filter(F.lower(quote_spark_col(name_col).cast("string")).contains(config.SEGMENT_WORD))
        .select(raw_skills.alias("skills"), F.lit(None).cast("double").alias("salary_rub"))
        .filter(F.col("skills").isNotNull())
        .withColumn("skills", F.array_sort(F.col("skills")))
    )


def top10_by_size(df: DataFrame, count_name: str) -> DataFrame:
    window = Window.partitionBy("stack_size").orderBy(F.desc(count_name), F.asc("stack"))
    return (
        df.withColumn("rank", F.row_number().over(window))
        .filter(F.col("rank") <= 10)
        .select("stack_size", "rank", "stack", F.col(count_name).alias("count"))
    )


def compare_hw3_salary_baselines(raw_df: DataFrame, silver_df: DataFrame, logger: logging.Logger) -> pd.DataFrame:
    """Сопоставляем три контрольных расчёта из analytics.py с очищенной net-зарплатой."""
    name_col = find_column(raw_df.columns, ("name", "vacancy_name", "title"), required=True)
    from_col = find_column(raw_df.columns, ("salary_from", "salary.from", "salary_min"))
    to_col = find_column(raw_df.columns, ("salary_to", "salary.to", "salary_max"))
    skills_col = find_column(raw_df.columns, ("key_skills", "skills", "professional_skills"))
    if not from_col or not to_col:
        logger.warning("Не удалось сопоставить зарплатные метрики ДЗ №3: отсутствуют обе границы зарплаты.")
        return pd.DataFrame()

    raw_from = parse_number(quote_spark_col(from_col))
    raw_to = parse_number(quote_spark_col(to_col))
    raw_mid = F.when(raw_from.isNotNull() & raw_to.isNotNull(), (raw_from + raw_to) / 2.0)
    raw_python = raw_df.filter(F.lower(quote_spark_col(name_col).cast("string")).contains(config.SEGMENT_WORD))
    raw_kub = raw_python
    raw_html = raw_python
    if skills_col:
        raw_kub = raw_python.filter(F.lower(quote_spark_col(skills_col).cast("string")).contains("kubernetes"))
        raw_html = raw_python.filter(F.lower(quote_spark_col(skills_col).cast("string")).contains("html"))

    def raw_median(frame: DataFrame) -> tuple[float | None, int]:
        row = frame.select(raw_mid.alias("salary_mid")).agg(
            F.expr("percentile_approx(salary_mid, 0.5, 10000)").alias("median"),
            F.count("salary_mid").alias("n"),
        ).first()
        return (float(row["median"]) if row["median"] is not None else None, int(row["n"] or 0))

    def silver_median(frame: DataFrame) -> tuple[float | None, int]:
        row = frame.agg(
            F.expr("percentile_approx(salary_rub, 0.5, 10000)").alias("median"),
            F.count("salary_rub").alias("n"),
        ).first()
        return (float(row["median"]) if row["median"] is not None else None, int(row["n"] or 0))

    metrics = [
        ("Python overall", raw_python, silver_df, "В ДЗ №6: net, контроль качества и рублёвая валюта."),
        ("Python + Kubernetes", raw_kub,
         silver_df.filter(F.exists(F.col("skills"), lambda value: F.lower(value).contains("kubernetes"))),
         "В ДЗ №6 медиана берётся по нормализованному навыку Kubernetes и net-зарплате."),
        ("Python + HTML", raw_html,
         silver_df.filter(F.exists(F.col("skills"), lambda value: F.lower(value).contains("html"))),
         "В ДЗ №6 медиана берётся по нормализованному навыку HTML и net-зарплате."),
    ]
    rows = []
    for label, raw_frame, silver_frame, note in metrics:
        old_median, old_n = raw_median(raw_frame)
        new_median, new_n = silver_median(silver_frame)
        rows.append({
            "metric": label,
            "hw3_median_gross_or_unspecified": old_median,
            "hw3_salary_count": old_n,
            "hw6_median_net": new_median,
            "hw6_salary_count": new_n,
            "difference_rub": (new_median - old_median) if old_median is not None and new_median is not None else None,
            "explanation": note,
        })
    result = pd.DataFrame(rows)
    result.to_csv(config.RESULTS_DIR / "hw3_salary_baseline_comparison.csv", index=False, encoding="utf-8-sig")
    logger.info("Контрольные зарплатные показатели ДЗ №3 сопоставлены с net-зарплатой Silver.")
    return result


def compare_hw3_and_hw6(reference_df: DataFrame, silver_grouped: DataFrame, logger: logging.Logger):
    ref_agg = aggregate_stacks(reference_df, 0).select("stack_size", "stack", "vacancy_count")
    # Silver Gold-агрегация уже рассчитана для порога 30 и будет повторно
    # использована для порога 10: не генерируем пары/тройки второй раз.
    hw6_agg = silver_grouped.select("stack_size", "stack", "vacancy_count")
    ref_top = top10_by_size(ref_agg, "vacancy_count").withColumnRenamed("rank", "hw3_rank").withColumnRenamed("count", "hw3_count")
    hw6_top = top10_by_size(hw6_agg, "vacancy_count").withColumnRenamed("rank", "hw6_rank").withColumnRenamed("count", "hw6_count")
    comparison = (
        ref_top.alias("old").join(hw6_top.alias("new"), ["stack_size", "stack"], "full")
        .select(
            "stack_size", "stack", "hw3_rank", "hw3_count", "hw6_rank", "hw6_count",
            (F.coalesce(F.col("hw6_count"), F.lit(0)) - F.coalesce(F.col("hw3_count"), F.lit(0))).alias("count_difference"),
        )
        .orderBy("stack_size", F.coalesce(F.col("hw3_rank"), F.col("hw6_rank")), "stack")
    )
    logger.info("Сверка с ДЗ №3: повторно выполнена логика mapper из lab3.py на исходном Bronze.")
    return ref_top, hw6_top, comparison


# -----------------------------------------------------------------------------
# Этап 5 — snapshots, tag hw3 и сравнение версий
# -----------------------------------------------------------------------------

def arrow_to_pandas(arrow_table: pa.Table) -> pd.DataFrame:
    return arrow_table.to_pandas() if arrow_table is not None else pd.DataFrame()


def create_hw3_tag_and_rewrite(gold_table, old_snapshot_id: int, gold_v2_df: DataFrame,
                               logger: logging.Logger):
    # Фиксируем имя hw3 на старом снимке до перезаписи таблицы.
    gold_table.manage_snapshots().create_tag(old_snapshot_id, "hw3").commit()
    gold_table.refresh()
    tagged = gold_table.snapshot_by_name("hw3")
    if tagged is None:
        raise RuntimeError("Не удалось создать Iceberg tag hw3.")

    schema = make_arrow_gold_schema()
    v2_arrow = spark_to_arrow(gold_v2_df.orderBy("stack_size", F.desc("vacancy_count"), "stack"), schema)
    gold_table.overwrite(
        v2_arrow,
        snapshot_properties={"median_salary_min_count": "10", "version": "threshold_10"},
    )
    gold_table.refresh()

    # Читаем именно сохранённую прежнюю версию по метке hw3, а не CSV/копию файла.
    tagged = gold_table.snapshot_by_name("hw3")
    old_arrow = gold_table.scan(snapshot_id=tagged.snapshot_id).to_arrow()
    new_arrow = gold_table.scan().to_arrow()
    old_pdf = arrow_to_pandas(old_arrow)
    new_pdf = arrow_to_pandas(new_arrow)

    merged = old_pdf.merge(
        new_pdf,
        on=["stack_size", "stack", "vacancy_count", "salary_count"],
        how="outer",
        suffixes=("_hw3", "_threshold10"),
    )
    merged["new_median_appeared"] = merged["median_salary_hw3"].isna() & merged["median_salary_threshold10"].notna()
    merged["median_changed"] = (
        merged["median_salary_hw3"].fillna(-1) != merged["median_salary_threshold10"].fillna(-1)
    )
    logger.info("Сравнение версий: hw3 строк=%s, threshold10 строк=%s, новых медиан=%s.",
                len(old_pdf), len(new_pdf), int(merged["new_median_appeared"].sum()))
    return old_pdf, new_pdf, merged, gold_table


def save_snapshot_history(gold_table, logger: logging.Logger) -> pd.DataFrame:
    gold_table.refresh()
    snapshots_arrow = gold_table.inspect.snapshots()
    snapshots_pdf = snapshots_arrow.to_pandas()
    refs_arrow = gold_table.inspect.refs()
    refs_pdf = refs_arrow.to_pandas()
    if not snapshots_pdf.empty:
        snapshots_pdf = snapshots_pdf.sort_values("committed_at")
    snapshots_pdf.to_csv(config.RESULTS_DIR / "snapshot_history.csv", index=False, encoding="utf-8-sig")
    refs_pdf.to_csv(config.RESULTS_DIR / "snapshot_refs.csv", index=False, encoding="utf-8-sig")
    logger.info("История Iceberg snapshots сохранена: %s записей; refs: %s.", len(snapshots_pdf), len(refs_pdf))
    return snapshots_pdf


# -----------------------------------------------------------------------------
# Усложнение — Spark ML: классификация Python-вакансий по описанию
# -----------------------------------------------------------------------------

def run_spark_ml(raw_df: DataFrame, logger: logging.Logger) -> dict[str, Any]:
    """Обучаем малоресурсный текстовый классификатор на Spark ML.

    Для локального компьютера используем ограниченный TF-IDF размер,
    дисковое хранение промежуточных данных и Complement Naive Bayes.
    Это остаётся полноценной моделью Spark ML, но не требует большой Java heap.
    """
    cols = raw_df.columns
    name_col = find_column(cols, ("name", "vacancy_name", "title"), required=True)
    date_col = find_column(cols, ("published_at", "publication_date", "published", "created_at", "date"), required=True)
    description_col = find_column(cols, ("description", "vacancy_description", "snippet"))
    skills_col = find_column(cols, ("key_skills", "skills", "professional_skills"))
    responsibility_col = find_column(cols, ("responsibility", "responsibilities"))
    requirement_col = find_column(cols, ("requirement", "requirements"))

    name_expr = F.coalesce(quote_spark_col(name_col).cast("string"), F.lit(""))
    if description_col:
        text_expr = F.coalesce(quote_spark_col(description_col).cast("string"), F.lit(""))
        text_source = "description (first 6000 characters)"
    elif responsibility_col or requirement_col:
        parts = []
        if responsibility_col:
            parts.append(F.coalesce(quote_spark_col(responsibility_col).cast("string"), F.lit("")))
        if requirement_col:
            parts.append(F.coalesce(quote_spark_col(requirement_col).cast("string"), F.lit("")))
        text_expr = F.concat_ws(" ", *parts)
        text_source = "responsibility + requirement (first 6000 characters)"
    else:
        skill_expr = F.coalesce(quote_spark_col(skills_col).cast("string"), F.lit("")) if skills_col else F.lit("")
        text_expr = F.concat_ws(" ", name_expr, skill_expr)
        text_source = "name + key_skills fallback (first 6000 characters)"

    # Последние два месяца определяются по полному набору вакансий, а не только
    # по строкам с непустым описанием, чтобы тестовый период не смещался.
    all_months_df = (
        raw_df.select(parse_date(quote_spark_col(date_col)).alias("published_at"))
        .withColumn("month", F.date_format("published_at", "yyyy-MM"))
        .filter(F.col("month").isNotNull())
    )
    months = [
        r["month"] for r in all_months_df.select("month").distinct()
        .orderBy(F.desc("month")).limit(2).collect()
    ]
    if len(months) < 2:
        raise ValueError(f"Для временного теста нужно минимум 2 месяца данных, найдено: {months}")

    # Ограничиваем описание 6000 символами: длинные HTML/шаблонные тексты
    # не дают полезного прироста для учебной классификации, но раздувают память.
    ml_df = (
        raw_df.select(
            parse_date(quote_spark_col(date_col)).alias("published_at"),
            name_expr.alias("vacancy_name"),
            F.substring(F.regexp_replace(text_expr, r"<[^>]*>", " "), 1, 6000).alias("text"),
        )
        .withColumn("month", F.date_format("published_at", "yyyy-MM"))
        .withColumn("label", F.when(F.lower(F.col("vacancy_name")).contains(config.SEGMENT_WORD), 1.0).otherwise(0.0))
        .filter(
            F.col("published_at").isNotNull()
            & F.col("month").isNotNull()
            & (F.length(F.trim("text")) > 0)
        )
        .select("month", "vacancy_name", "text", "label")
        .repartition(max(4, min(int(config.SPARK_SHUFFLE_PARTITIONS), 8)))
        .persist(StorageLevel.DISK_ONLY)
    )

    predictions = None
    try:
        train = ml_df.filter(~F.col("month").isin(months))
        test = ml_df.filter(F.col("month").isin(months))
        train_count = train.count()
        test_count = test.count()
        if train_count == 0 or test_count == 0:
            raise ValueError("После временного разбиения train или test оказался пустым.")

        class_counts = {int(r["label"]): int(r["count"]) for r in train.groupBy("label").count().collect()}
        if 0 not in class_counts or 1 not in class_counts:
            raise ValueError(f"В обучающей части должны присутствовать оба класса. Найдено: {class_counts}")

        # Умеренно уменьшаем доминирующий отрицательный класс: все Python-вакансии
        # остаются в обучении, а неположительный класс ограничивается отношением 5:1.
        positive_train = train.filter(F.col("label") == 1.0)
        negative_train = train.filter(F.col("label") == 0.0)
        negative_fraction = min(1.0, (5.0 * class_counts[1]) / max(1, class_counts[0]))
        balanced_train = positive_train.unionByName(
            negative_train.sample(withReplacement=False, fraction=negative_fraction, seed=42)
        )
        balanced_train_count = balanced_train.count()

        tokenizer = RegexTokenizer(
            inputCol="text", outputCol="tokens", pattern=r"[^\p{L}\p{N}]+", minTokenLength=2
        )
        remover = StopWordsRemover(inputCol="tokens", outputCol="filtered_tokens")
        # 8192 хеш-признаков достаточно для учебной классификации текста и
        # существенно сокращают расход памяти по сравнению с 32768 признаками.
        hashing_features = min(int(config.ML_HASHING_FEATURES), 8192)
        hashing = HashingTF(
            inputCol="filtered_tokens", outputCol="raw_features",
            numFeatures=hashing_features, binary=True,
        )
        idf = IDF(inputCol="raw_features", outputCol="features", minDocFreq=2)
        classifier = NaiveBayes(
            featuresCol="features", labelCol="label", modelType="complement", smoothing=1.0
        )
        pipeline = Pipeline(stages=[tokenizer, remover, hashing, idf, classifier])

        max_month = train.agg(F.max("month").alias("month")).first()["month"]
        logger.info(
            "Spark ML: Complement Naive Bayes; train до %s (%s строк после балансировки), "
            "test: %s (%s строк); TF-IDF features=%s.",
            max_month, balanced_train_count, ", ".join(months), test_count, hashing_features,
        )
        started = time.time()
        model = pipeline.fit(balanced_train)

        # Сохраняем только короткий набор полей и на диск. Не кэшируем огромные
        # промежуточные token/feature-векторы в Java heap — именно это вызывало OOM.
        predictions = (
            model.transform(test)
            .select("month", "vacancy_name", "label", "prediction", "probability", "rawPrediction")
            .persist(StorageLevel.DISK_ONLY)
        )

        counts_row = predictions.agg(
            F.sum(F.when((F.col("label") == 1.0) & (F.col("prediction") == 1.0), 1).otherwise(0)).alias("tp"),
            F.sum(F.when((F.col("label") == 0.0) & (F.col("prediction") == 1.0), 1).otherwise(0)).alias("fp"),
            F.sum(F.when((F.col("label") == 1.0) & (F.col("prediction") == 0.0), 1).otherwise(0)).alias("fn"),
            F.sum(F.when((F.col("label") == 0.0) & (F.col("prediction") == 0.0), 1).otherwise(0)).alias("tn"),
        ).first()
        tp, fp, fn, tn = [int(counts_row[k] or 0) for k in ("tp", "fp", "fn", "tn")]
        total = tp + fp + fn + tn
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = (2 * precision * recall / (precision + recall)) if precision + recall else 0.0
        accuracy = (tp + tn) / total if total else 0.0
        try:
            auc = float(BinaryClassificationEvaluator(
                labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
            ).evaluate(predictions))
        except Exception as auc_exc:
            logger.warning("Не удалось рассчитать ROC-AUC: %s", auc_exc)
            auc = None

        # Spark пишет модель и CSV во временный ASCII-каталог (AppData), после чего
        # обычный Python копирует артефакты в папку проекта с кириллицей в пути.
        artifact_root = config.CATALOG_DIR / "ml_artifacts"
        artifact_root.mkdir(parents=True, exist_ok=True)
        model_path_ascii = artifact_root / "python_segment_model"
        if model_path_ascii.exists():
            shutil.rmtree(model_path_ascii, ignore_errors=True)
        model.write().overwrite().save(str(model_path_ascii))

        predictions_ascii = artifact_root / "spark_ml_test_predictions"
        if predictions_ascii.exists():
            shutil.rmtree(predictions_ascii, ignore_errors=True)
        predictions.select(
            "month", "vacancy_name", "label", "prediction",
            F.col("probability").cast("string").alias("probability"),
        ).write.mode("overwrite").option("header", True).option("encoding", "UTF-8").csv(str(predictions_ascii))

        model_path = config.MODELS_DIR / "python_segment_model"
        if model_path.exists():
            shutil.rmtree(model_path, ignore_errors=True)
        shutil.copytree(model_path_ascii, model_path)

        predictions_path = config.RESULTS_DIR / "spark_ml_test_predictions"
        if predictions_path.exists():
            shutil.rmtree(predictions_path, ignore_errors=True)
        shutil.copytree(predictions_ascii, predictions_path)

        metrics = {
            "status": "success",
            "task": "binary classification: Python vacancy / other IT vacancy",
            "model": "Spark ML Complement Naive Bayes",
            "text_feature_source": text_source,
            "text_limit_characters": 6000,
            "label_rule": "vacancy name contains 'python' (case-insensitive), matching variant 2",
            "train_months": "all available months except the latest two",
            "test_months": months,
            "train_rows": train_count,
            "balanced_train_rows": balanced_train_count,
            "test_rows": test_count,
            "train_class_counts": {str(k): v for k, v in class_counts.items()},
            "test_confusion_matrix": {"TP": tp, "FP": fp, "FN": fn, "TN": tn},
            "accuracy": accuracy,
            "precision": precision,
            "recall": recall,
            "f1": f1,
            "roc_auc": auc,
            "features": hashing_features,
            "training_seconds": round(time.time() - started, 2),
            "model_path": str(model_path),
            "test_predictions_path": str(predictions_path),
            "memory_optimizations": [
                "disk-only persistence for prepared data and predictions",
                "description text limited to 6000 characters",
                "8192 HashingTF features maximum",
                "negative class downsampled to max 5:1",
                "Complement Naive Bayes classifier",
            ],
        }
        logger.info(
            "Spark ML завершён: accuracy=%.4f precision=%.4f recall=%.4f F1=%.4f AUC=%s",
            accuracy, precision, recall, f1, f"{auc:.4f}" if auc is not None else "n/a",
        )
        return metrics
    finally:
        if predictions is not None:
            predictions.unpersist(blocking=True)
        ml_df.unpersist(blocking=True)
        try:
            raw_df.sparkSession.catalog.clearCache()
        except Exception:
            pass


# -----------------------------------------------------------------------------
# Скриншоты для отчёта
# -----------------------------------------------------------------------------

def save_table_image(df: pd.DataFrame, path: Path, title: str, max_rows: int = 20) -> None:
    data = df.head(max_rows).copy()
    if data.empty:
        data = pd.DataFrame({"Результат": ["Нет строк для отображения"]})
    for col in data.columns:
        data[col] = data[col].map(lambda x: str(x)[:90] if pd.notna(x) else "—")
    height = max(3.0, 0.55 * (len(data) + 1))
    fig, ax = plt.subplots(figsize=(max(10, len(data.columns) * 2.2), height))
    ax.axis("off")
    ax.set_title(title, fontsize=14, fontweight="bold", pad=18)
    table = ax.table(cellText=data.values, colLabels=data.columns, loc="center", cellLoc="left")
    table.auto_set_font_size(False)
    table.set_fontsize(8)
    table.scale(1, 1.35)
    fig.tight_layout()
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=180, bbox_inches="tight")
    plt.close(fig)


def build_screenshots(summary: dict[str, Any], quality_df: pd.DataFrame, hw3_df: pd.DataFrame,
                      hw6_df: pd.DataFrame, snapshots_df: pd.DataFrame,
                      version_df: pd.DataFrame, ml_metrics: dict[str, Any],
                      salary_baseline_df: pd.DataFrame | None = None) -> None:
    layer_df = pd.DataFrame([
        {"Слой": "Bronze", "Строк": summary.get("bronze_rows", 0), "Назначение": "Все ИТ-вакансии, CSV-колонки string"},
        {"Слой": "Silver", "Строк": summary.get("silver_rows", 0), "Назначение": "Python-вакансии после очистки"},
        {"Слой": "Gold", "Строк": summary.get("gold_rows_v2", 0), "Назначение": "Навыки, пары, тройки и медианы"},
    ])
    save_table_image(layer_df, config.SCREENSHOTS_DIR / "01_layers.png", "ДЗ №6 — слои Bronze / Silver / Gold")
    save_table_image(quality_df, config.SCREENSHOTS_DIR / "02_quality_checks.png", "Проверки качества данных (Silver)", max_rows=10)
    save_table_image(hw3_df, config.SCREENSHOTS_DIR / "03_hw3_top10.png", "Топ-10 стеков по логике ДЗ №3", max_rows=30)
    save_table_image(hw6_df, config.SCREENSHOTS_DIR / "04_hw6_top10.png", "Топ-10 стеков Gold (версия threshold=10)", max_rows=30)
    if not snapshots_df.empty:
        snap_view = snapshots_df.copy()
        for col in ["manifest_list", "summary"]:
            if col in snap_view:
                snap_view[col] = snap_view[col].astype(str).str.slice(0, 70)
        save_table_image(snap_view, config.SCREENSHOTS_DIR / "05_snapshot_history.png", "История снапшотов Iceberg", max_rows=20)
    save_table_image(version_df, config.SCREENSHOTS_DIR / "06_version_comparison.png", "Сравнение версии hw3 и новой версии", max_rows=25)
    if salary_baseline_df is not None and not salary_baseline_df.empty:
        save_table_image(salary_baseline_df, config.SCREENSHOTS_DIR / "08_hw3_salary_baselines.png",
                         "Контрольные зарплатные показатели: ДЗ №3 vs ДЗ №6", max_rows=10)
    if ml_metrics.get("status") == "success":
        ml_df = pd.DataFrame([
            {"Метрика": "Accuracy", "Значение": ml_metrics.get("accuracy")},
            {"Метрика": "Precision", "Значение": ml_metrics.get("precision")},
            {"Метрика": "Recall", "Значение": ml_metrics.get("recall")},
            {"Метрика": "F1", "Значение": ml_metrics.get("f1")},
            {"Метрика": "ROC-AUC", "Значение": ml_metrics.get("roc_auc")},
            {"Метрика": "Train / Test", "Значение": f"{ml_metrics.get('train_rows')} / {ml_metrics.get('test_rows')}"},
            {"Метрика": "Тестовые месяцы", "Значение": ", ".join(ml_metrics.get("test_months", []))},
            {"Метрика": "Матрица ошибок", "Значение": str(ml_metrics.get("test_confusion_matrix"))},
        ])
        save_table_image(ml_df, config.SCREENSHOTS_DIR / "07_spark_ml_metrics.png", "Усложнение: Spark ML — классификация вакансий", max_rows=12)
    else:
        save_table_image(pd.DataFrame([{"Spark ML": ml_metrics.get("error", "не выполнено")}]),
                         config.SCREENSHOTS_DIR / "07_spark_ml_metrics.png", "Усложнение: Spark ML — статус")


def make_archive(logger: logging.Logger) -> Path:
    archive_path = config.RESULTS_DIR / "hw6_iceberg_catalog_and_tables.zip"
    if archive_path.exists():
        archive_path.unlink()
    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        if config.SQLITE_CATALOG.exists():
            archive.write(config.SQLITE_CATALOG, arcname="catalog/catalog.db")
        for file in config.WAREHOUSE_DIR.rglob("*"):
            if file.is_file():
                archive.write(file, arcname=str(Path("catalog/warehouse") / file.relative_to(config.WAREHOUSE_DIR)))
    logger.info("Архив Iceberg-каталога и трёх слоёв сохранён: %s", archive_path)
    return archive_path


def main() -> int:
    prepare_directories()
    logger = setup_logging()
    start_time = time.time()
    spark = None
    summary: dict[str, Any] = {
        "assignment": "Домашнее задание №6 — Пакетная обработка больших данных",
        "variant": "2 — Python-разработчик",
        "segment_rule": "name contains Python (case-insensitive)",
        "started_at": datetime.now(timezone.utc).isoformat(),
    }

    try:
        logger.info("Старт автоматизации ДЗ №6. Вариант 2 — Python-разработчик.")
        csv_path = locate_csv(logger)
        summary["source_csv"] = str(csv_path)
        reset_local_catalog(logger)
        spark = create_spark(logger)
        catalog = create_iceberg_catalog(logger)

        # Bronze: исходные колонки сохраняются строковыми.
        bronze_table, raw_columns, bronze_rows = build_bronze(csv_path, spark, catalog, logger)
        summary["bronze_rows"] = bronze_rows
        summary["bronze_columns"] = len(raw_columns)
        summary["bronze_table"] = "bronze.vacancies_raw"

        # Spark читает только файлы, входящие в текущий snapshot Bronze,
        # список которых получает через метаданные PyIceberg.
        raw_df = spark_read_iceberg_table(bronze_table, spark)
        raw_df = clean_column_names(raw_df)
        raw_df.cache()

        # Silver: фильтр варианта, типизация, обработка skills, расчёт net salary.
        logger.info("ЭТАП 2 / SILVER: фильтрация, типизация, очистка навыков и зарплат.")
        silver_df, candidate_df, quality_info = build_silver_df(raw_df, logger)
        quality_df = pd.DataFrame(quality_info["checks"])
        quality_df.to_csv(config.RESULTS_DIR / "quality_checks.csv", index=False, encoding="utf-8-sig")
        save_json(config.RESULTS_DIR / "quality_summary.json", quality_info)
        silver_table, silver_rows = write_silver(silver_df, catalog, logger)
        summary["silver_rows"] = silver_rows
        summary["silver_table"] = "silver.vacancies"
        summary["quality_checks_count"] = len(quality_info["checks"])

        # Дополнительная сверка зарплатных контрольных чисел из analytics.py ДЗ №3.
        salary_baseline_pdf = compare_hw3_salary_baselines(raw_df, silver_df, logger)
        silver_df.unpersist()

        # Читаем Silver из текущего Iceberg snapshot через метаданные PyIceberg,
        # а дальнейшую генерацию стеков выполняем уже в PySpark.
        silver_from_iceberg = spark_read_iceberg_table(silver_table, spark)
        silver_from_iceberg.cache()

        # Gold version 1: медиана выводится при >= 30 вакансиях с указанной ЗП.
        logger.info("ЭТАП 3 / GOLD: считаю одиночные навыки, пары и тройки.")
        # Полную агрегацию стеков выполняем один раз; дальше меняется только порог медианы.
        silver_stacks_grouped = aggregate_stacks_base(silver_from_iceberg).persist(StorageLevel.MEMORY_AND_DISK)
        gold_v1_df = apply_median_threshold(silver_stacks_grouped, config.INITIAL_MIN_SALARY_COUNT)
        schema_gold = make_arrow_gold_schema()
        gold_table = create_gold_table(catalog, schema_gold)
        gold_v1_arrow = write_gold_version(
            gold_table, gold_v1_df, config.INITIAL_MIN_SALARY_COUNT, logger, overwrite=False
        )
        old_snapshot = gold_table.current_snapshot()
        if old_snapshot is None:
            raise RuntimeError("Для первой версии Gold не создан Iceberg snapshot.")
        old_snapshot_id = int(old_snapshot.snapshot_id)
        summary["gold_rows_v1"] = gold_v1_arrow.num_rows
        summary["gold_table"] = "gold.skill_stacks"
        summary["gold_v1_snapshot_id"] = old_snapshot_id

        # Этап 4: репликация mapper из lab3.py и честная сверка топ-10.
        logger.info("ЭТАП 4 / СВЕРКА: воспроизвожу MapReduce-логику из lab3.py.")
        reference_base = build_hw3_reference(raw_df, logger)
        ref_top_df, hw6_top_df, comparison_df = compare_hw3_and_hw6(reference_base, silver_stacks_grouped, logger)
        ref_top_pdf = ref_top_df.orderBy("stack_size", "hw3_rank").toPandas()
        hw6_top_pdf = hw6_top_df.orderBy("stack_size", "hw6_rank").toPandas()
        comparison_pdf = comparison_df.toPandas()
        ref_top_pdf.to_csv(config.RESULTS_DIR / "hw3_reference_top10.csv", index=False, encoding="utf-8-sig")
        hw6_top_pdf.to_csv(config.RESULTS_DIR / "hw6_silver_top10.csv", index=False, encoding="utf-8-sig")
        comparison_pdf.to_csv(config.RESULTS_DIR / "hw3_vs_hw6_top10.csv", index=False, encoding="utf-8-sig")

        # Этап 5: tag hw3 на первом снимке; перезапись с порогом 10.
        logger.info("ЭТАП 5 / SNAPSHOTS: сохраняю версию hw3 и пересчитываю медиану с порогом 10.")
        gold_v2_df = apply_median_threshold(silver_stacks_grouped, config.NEW_MIN_SALARY_COUNT)
        old_pdf, new_pdf, version_pdf, gold_table = create_hw3_tag_and_rewrite(
            gold_table, old_snapshot_id, gold_v2_df, logger
        )
        old_pdf.to_csv(config.RESULTS_DIR / "gold_version_hw3.csv", index=False, encoding="utf-8-sig")
        new_pdf.to_csv(config.RESULTS_DIR / "gold_version_threshold10.csv", index=False, encoding="utf-8-sig")
        version_pdf.to_csv(config.RESULTS_DIR / "gold_version_comparison.csv", index=False, encoding="utf-8-sig")
        summary["gold_rows_v2"] = len(new_pdf)
        summary["gold_new_medians_count"] = int(version_pdf["new_median_appeared"].sum())
        summary["gold_v2_snapshot_id"] = int(gold_table.current_snapshot().snapshot_id)
        summary["gold_hw3_tag_snapshot_id"] = int(gold_table.snapshot_by_name("hw3").snapshot_id)

        snapshots_pdf = save_snapshot_history(gold_table, logger)
        silver_stacks_grouped.unpersist(blocking=True)

        # Все базовые расчёты и сверки завершены. Освобождаем большие кэши Bronze
        # и Silver до запуска Spark ML, иначе исходный CSV удерживается в heap.
        raw_df.unpersist(blocking=True)
        silver_from_iceberg.unpersist(blocking=True)
        spark.catalog.clearCache()
        try:
            spark._jvm.java.lang.System.gc()
        except Exception:
            pass
        logger.info("Кэши Bronze/Silver/Gold освобождены перед Spark ML.")

        # Усложнение: классификация вакансий Spark ML с временным разбиением.
        logger.info("УСЛОЖНЕНИЕ / SPARK ML: обучаю модель на всех месяцах, кроме двух последних.")
        try:
            ml_metrics = run_spark_ml(raw_df, logger)
        except Exception as ml_exc:
            ml_metrics = {"status": "failed", "error": f"{type(ml_exc).__name__}: {ml_exc}"}
            logger.exception("Spark ML не завершился. Основные слои Iceberg уже сохранены.")
        save_json(config.RESULTS_DIR / "spark_ml_metrics.json", ml_metrics)
        summary["spark_ml"] = ml_metrics

        # Экспорт top-10 второй версии для скриншотов отчёта.
        current_gold_pdf = new_pdf.copy()
        top_gold_pdf = (
            current_gold_pdf.sort_values(["stack_size", "vacancy_count", "stack"], ascending=[True, False, True])
            .groupby("stack_size", as_index=False, group_keys=False).head(10)
        )
        # Повторно сортируем для читаемости и нумеруем позиции.
        top_gold_pdf = top_gold_pdf.sort_values(["stack_size", "vacancy_count", "stack"], ascending=[True, False, True])
        top_gold_pdf.to_csv(config.RESULTS_DIR / "gold_top10_threshold10.csv", index=False, encoding="utf-8-sig")

        summary["status"] = "success" if ml_metrics.get("status") == "success" else "partial_success"
        summary["elapsed_seconds"] = round(time.time() - start_time, 2)
        summary["finished_at"] = datetime.now(timezone.utc).isoformat()
        summary["iceberg_tables"] = ["bronze.vacancies_raw", "silver.vacancies", "gold.skill_stacks"]
        summary["comparison_note"] = (
            "Входные файлы ДЗ №3 содержат код, но не содержат сохранённого CSV с фактическим top-10. "
            "Поэтому HW3 reference воспроизведён по mapper-логике lab3.py на том же Bronze CSV "
            "без случайной симуляции падений маппера; это не подмена отсутствующего старого вывода. "
            "Контрольные зарплатные медианы из analytics.py отдельно сохранены в "
            "hw3_salary_baseline_comparison.csv."
        )
        save_json(config.RESULTS_DIR / "run_summary.json", summary)

        # Снимки-таблицы для прикладывания в отчёт.
        build_screenshots(
            summary, quality_df,
            ref_top_pdf.rename(columns={"hw3_rank": "позиция", "stack_size": "размер", "stack": "стек", "hw3_count": "вакансии"}),
            top_gold_pdf.rename(columns={"stack_size": "размер", "stack": "стек", "vacancy_count": "вакансии", "salary_count": "с ЗП", "median_salary": "медиана"}),
            snapshots_pdf, version_pdf, ml_metrics, salary_baseline_pdf,
        )

        # Закрываем SQLite-каталог до упаковки, чтобы все изменения метаданных были сохранены.
        catalog.close()
        archive_path = make_archive(logger)
        summary["archive"] = str(archive_path)
        save_json(config.RESULTS_DIR / "run_summary.json", summary)

        logger.info("============================================================")
        if summary["status"] == "success":
            logger.info("УСПЕШНО: базовые слои и Spark ML завершены. Время: %s сек.", summary["elapsed_seconds"])
        else:
            logger.warning("БАЗОВАЯ ЧАСТЬ ГОТОВА, НО ML НЕ ЗАВЕРШЁН. Время: %s сек.", summary["elapsed_seconds"])
        logger.info("Bronze: %s | Silver: %s | Gold: %s", bronze_rows, silver_rows, len(new_pdf))
        logger.info("Результаты: %s", config.RESULTS_DIR)
        logger.info("Скриншоты: %s", config.SCREENSHOTS_DIR)
        logger.info("Архив Iceberg: %s", archive_path)
        if ml_metrics.get("status") != "success":
            logger.warning("Базовая часть сохранена, но Spark ML усложнение не завершилось: %s", ml_metrics.get("error"))
        logger.info("============================================================")
        return 0

    except Exception as exc:
        logger.exception("ОШИБКА ВЫПОЛНЕНИЯ: %s", exc)
        summary["status"] = "failed"
        summary["error"] = f"{type(exc).__name__}: {exc}"
        summary["failed_at"] = datetime.now(timezone.utc).isoformat()
        save_json(config.RESULTS_DIR / "run_summary.json", summary)
        return 1
    finally:
        if spark is not None:
            try:
                spark.stop()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
