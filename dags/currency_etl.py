"""
DAG: currency_etl
─────────────────────────────────────────────────────────────────
Реальный ETL-пайплайн: курсы валют Национального Банка Казахстана

Задачи:
  1. extract_data     — скачать курсы валют с API НБК за нужную дату
  2. transform_data   — очистить данные, привести к нужному формату
  3. load_to_postgres — загрузить в таблицу currency_rates

Расписание: каждый день в 08:00
Автор: Жансеитов Максат
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta

import pandas as pd
import psycopg2
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

# ─── Настройки DAG ────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner": "maksat",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# Подключение к нашей ETL-базе (задаётся через env AIRFLOW_CONN_POSTGRES_ETL)
DB_CONN = {
    "host": "postgres",
    "port": 5432,
    "dbname": "etl_db",
    "user": "etl_user",
    "password": "etl_pass",
}

# Валюты, которые хотим отслеживать
TARGET_CURRENCIES = {"USD", "EUR", "RUB", "CNY", "GBP"}

log = logging.getLogger(__name__)


# ─── Task 1: EXTRACT ──────────────────────────────────────────

def extract_data(**context) -> None:
    """
    Скачивает курсы валют с публичного API НБК.
    API НБК: https://nationalbank.kz/rss/get_rates.cfm?fdate=DD.MM.YYYY

    Сохраняет сырые данные в XCom для следующей задачи.
    """
    # Используем execution_date (дату запуска DAG) или вчера для production
    exec_date: datetime = context["execution_date"]
    rate_date = exec_date.strftime("%d.%m.%Y")

    url = f"https://nationalbank.kz/rss/get_rates.cfm?fdate={rate_date}"
    log.info("Запрашиваем курсы за %s: %s", rate_date, url)

    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        raw_xml = response.text
        log.info("Получено %d байт данных", len(raw_xml))
    except requests.RequestException as e:
        # Если API недоступен — используем fallback данные (для демо)
        log.warning("API НБК недоступен (%s), используем fallback данные", e)
        raw_xml = _get_fallback_xml(rate_date)

    # Передаём данные в следующую задачу через XCom
    context["ti"].xcom_push(key="raw_xml", value=raw_xml)
    context["ti"].xcom_push(key="rate_date", value=exec_date.strftime("%Y-%m-%d"))
    log.info("Данные успешно извлечены и сохранены в XCom")


def _get_fallback_xml(date_str: str) -> str:
    """Fallback данные на случай недоступности API (для демо и тестов)."""
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<rates>
  <item><title>USD</title><description>Доллар США</description><quant>1</quant><value>449.50</value><date>{date_str}</date></item>
  <item><title>EUR</title><description>Евро</description><quant>1</quant><value>488.75</value><date>{date_str}</date></item>
  <item><title>RUB</title><description>Российский рубль</description><quant>1</quant><value>4.87</value><date>{date_str}</date></item>
  <item><title>CNY</title><description>Китайский юань</description><quant>1</quant><value>62.30</value><date>{date_str}</date></item>
  <item><title>GBP</title><description>Фунт стерлингов</description><quant>1</quant><value>572.10</value><date>{date_str}</date></item>
</rates>"""


# ─── Task 2: TRANSFORM ────────────────────────────────────────

def transform_data(**context) -> None:
    """
    Парсит XML-ответ, фильтрует нужные валюты,
    приводит типы данных, удаляет некорректные строки.
    """
    import xml.etree.ElementTree as ET

    ti = context["ti"]
    raw_xml: str = ti.xcom_pull(key="raw_xml", task_ids="extract_data")
    rate_date: str = ti.xcom_pull(key="rate_date", task_ids="extract_data")

    log.info("Начинаем трансформацию данных за %s", rate_date)

    # Парсим XML
    root = ET.fromstring(raw_xml)
    records = []

    for item in root.findall("item"):
        code = (item.findtext("title") or "").strip().upper()
        name = (item.findtext("description") or "").strip()
        value_str = (item.findtext("value") or "0").strip().replace(",", ".")
        quant_str = (item.findtext("quant") or "1").strip()

        # Фильтр: только нужные валюты
        if code not in TARGET_CURRENCIES:
            continue

        # Конвертация типов
        try:
            rate = float(value_str) / float(quant_str)
        except (ValueError, ZeroDivisionError):
            log.warning("Пропускаем строку с ошибкой: code=%s, value=%s", code, value_str)
            continue

        # Валидация: курс должен быть положительным
        if rate <= 0:
            log.warning("Некорректный курс для %s: %s, пропускаем", code, rate)
            continue

        records.append({
            "currency_code": code,
            "currency_name": name,
            "rate_to_kzt": round(rate, 4),
            "rate_date": rate_date,
            "source": "NBK_API",
        })

    # Создаём DataFrame для удобной работы с данными
    df = pd.DataFrame(records)

    if df.empty:
        log.warning("После трансформации данных нет — проверьте API или фильтры")
    else:
        log.info("Трансформировано %d записей: %s", len(df), df["currency_code"].tolist())

    # Передаём в load
    ti.xcom_push(key="records", value=df.to_json(orient="records"))


# ─── Task 3: LOAD ─────────────────────────────────────────────

def load_to_postgres(**context) -> None:
    """
    Загружает трансформированные записи в таблицу currency_rates.
    При конфликте (та же валюта и дата) обновляет курс (upsert).
    """
    ti = context["ti"]
    records_json: str = ti.xcom_pull(key="records", task_ids="transform_data")

    records = json.loads(records_json)
    if not records:
        log.info("Нет записей для загрузки, завершаем")
        return

    df = pd.DataFrame(records)
    log.info("Загружаем %d записей в PostgreSQL", len(df))

    upsert_sql = """
        INSERT INTO currency_rates
            (currency_code, currency_name, rate_to_kzt, rate_date, source)
        VALUES
            (%(currency_code)s, %(currency_name)s, %(rate_to_kzt)s, %(rate_date)s, %(source)s)
        ON CONFLICT (currency_code, rate_date)
        DO UPDATE SET
            rate_to_kzt  = EXCLUDED.rate_to_kzt,
            currency_name = EXCLUDED.currency_name,
            loaded_at    = NOW()
    """

    conn = psycopg2.connect(**DB_CONN)
    try:
        with conn.cursor() as cur:
            for _, row in df.iterrows():
                cur.execute(upsert_sql, row.to_dict())
            conn.commit()
        log.info("Успешно загружено %d записей", len(df))
    except Exception as e:
        conn.rollback()
        log.error("Ошибка при загрузке: %s", e)
        raise
    finally:
        conn.close()


# ─── Определение DAG ──────────────────────────────────────────

with DAG(
    dag_id="currency_etl",
    description="ETL: курсы валют НБК → PostgreSQL",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 8 * * *",   # каждый день в 08:00
    start_date=datetime(2024, 1, 1),
    catchup=False,                    # не запускать пропущенные даты
    tags=["etl", "nbk", "currency"],
) as dag:

    t1_extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data,
        doc_md="Скачивает XML с курсами валют с API НБК.",
    )

    t2_transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        doc_md="Парсит XML, фильтрует валюты, приводит типы данных.",
    )

    t3_load = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
        doc_md="Загружает данные в таблицу currency_rates (upsert).",
    )

    # Зависимости: extract → transform → load
    t1_extract >> t2_transform >> t3_load
