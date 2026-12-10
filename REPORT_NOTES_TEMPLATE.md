# Черновик фактических результатов для отчёта ДЗ №6

Этот файл заполняется после успешного запуска `START_HW6.bat` по результатам `results/run_summary.json` и CSV-файлов в `results/`.

## Вариант и источник

Вариант №2 — Python-разработчик. Правило сегмента: `lower(name) contains 'python'`, как в ДЗ №3. Источник данных: `it_vacancies_2024.csv`.

## Реализация слоёв

- Bronze: все строки исходного CSV, все исходные колонки строковые, Parquet, Iceberg + SQLite Catalog.
- Silver: типизация дат и зарплат, нормализация навыков, пересчёт gross → net, проверки качества, партиционирование по `published_month`.
- Gold: стек из 1, 2 и 3 навыков в рамках одной вакансии; число вакансий и медианная зарплата.

## Проверки качества

Скопировать фактические строки из `results/quality_checks.csv`.

## Сверка с ДЗ №3

Использовать `results/hw3_vs_hw6_top10.csv`. Сверка повторяет алгоритм генерации стеков из `mapper` файла `lab3.py` на том же исходном CSV, без случайной симуляции падений. Объяснять только те расхождения, которые видны в таблице и подтверждаются проверками качества. Контрольные зарплатные медианы дополнительно указаны в `hw3_salary_baseline_comparison.csv`.

## Snapshots и версии витрины

Использовать `results/snapshot_history.csv`, `results/snapshot_refs.csv`, `results/gold_version_hw3.csv`, `results/gold_version_threshold10.csv` и `results/gold_version_comparison.csv`. Тег `hw3` указывает на первую витрину с порогом 30; новый снимок содержит порог 10.

## Усложнение: Spark ML

Использовать `results/spark_ml_metrics.json` и `screenshots/07_spark_ml_metrics.png`. Указать последние два месяца тестирования и фактические Accuracy / Precision / Recall / F1 / ROC-AUC.

## Приложения

Добавить изображения из папки `screenshots/` и архив `results/hw6_iceberg_catalog_and_tables.zip`.
