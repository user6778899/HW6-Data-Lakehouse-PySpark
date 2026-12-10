from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

import config
import run_hw6 as hw6


def make_logger() -> logging.Logger:
    for folder in (config.RESULTS_DIR, config.SCREENSHOTS_DIR, config.LOGS_DIR, config.MODELS_DIR):
        folder.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("hw6_ml_only")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s", "%H:%M:%S")
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    logfile = logging.FileHandler(config.LOGS_DIR / "spark_ml_only.log", mode="w", encoding="utf-8")
    logfile.setFormatter(formatter)
    logger.addHandler(console)
    logger.addHandler(logfile)
    return logger


def main() -> int:
    logger = make_logger()
    spark = None
    raw_df = None
    try:
        logger.info("Продолжение ДЗ №6: запускаю только Spark ML, существующие таблицы не пересоздаю.")
        spark = hw6.create_spark(logger)
        catalog = hw6.create_iceberg_catalog(logger)
        try:
            bronze_table = catalog.load_table("bronze.vacancies_raw")
        except Exception as exc:
            raise RuntimeError(
                "Не найдена сохранённая таблица bronze.vacancies_raw. "
                "Сначала нужно успешно выполнить базовые этапы ДЗ №6."
            ) from exc
        raw_df = hw6.clean_column_names(hw6.spark_read_iceberg_table(bronze_table, spark))
        logger.info("Bronze загружен из Iceberg: %s строк.", raw_df.count())
        metrics = hw6.run_spark_ml(raw_df, logger)
        hw6.save_json(config.RESULTS_DIR / "spark_ml_metrics.json", metrics)

        view = pd.DataFrame([
            {"Метрика": "Модель", "Значение": metrics.get("model")},
            {"Метрика": "Train / Test", "Значение": f"{metrics.get('train_rows')} / {metrics.get('test_rows')}"},
            {"Метрика": "Тестовые месяцы", "Значение": ", ".join(metrics.get("test_months", []))},
            {"Метрика": "Accuracy", "Значение": metrics.get("accuracy")},
            {"Метрика": "Precision", "Значение": metrics.get("precision")},
            {"Метрика": "Recall", "Значение": metrics.get("recall")},
            {"Метрика": "F1", "Значение": metrics.get("f1")},
            {"Метрика": "ROC-AUC", "Значение": metrics.get("roc_auc")},
            {"Метрика": "Матрица ошибок", "Значение": metrics.get("test_confusion_matrix")},
        ])
        hw6.save_table_image(
            view,
            config.SCREENSHOTS_DIR / "09_spark_ml_metrics.png",
            "Spark ML — качество классификации на двух последних месяцах",
            max_rows=15,
        )

        summary_path = config.RESULTS_DIR / "run_summary.json"
        if summary_path.exists():
            try:
                summary = json.loads(summary_path.read_text(encoding="utf-8"))
            except Exception:
                summary = {}
        else:
            summary = {}
        summary["spark_ml"] = metrics
        summary["spark_ml_resumed_separately"] = True
        summary["status"] = "success"
        summary["spark_ml_finished_at"] = datetime.now(timezone.utc).isoformat()
        hw6.save_json(summary_path, summary)
        logger.info("Spark ML успешно выполнен. Метрики: %s", config.RESULTS_DIR / "spark_ml_metrics.json")
        logger.info("Скриншот: %s", config.SCREENSHOTS_DIR / "09_spark_ml_metrics.png")
        logger.info("Базовые Iceberg-таблицы не пересоздавались.")
        return 0
    except Exception as exc:
        logger.exception("Spark ML не завершён: %s", exc)
        try:
            hw6.save_json(config.RESULTS_DIR / "spark_ml_metrics.json", {"status": "failed", "error": str(exc)})
        except Exception:
            pass
        return 1
    finally:
        if raw_df is not None:
            try:
                raw_df.unpersist(blocking=True)
            except Exception:
                pass
        if spark is not None:
            try:
                spark.catalog.clearCache()
                spark.stop()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
