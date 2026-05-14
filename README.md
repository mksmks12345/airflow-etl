# Airflow ETL — Курсы валют НБК → PostgreSQL

Учебный pet-проект: реальный ETL-пайплайн на Apache Airflow.  
Данные: Национальный Банк Казахстана (публичное API).

---

## Структура проекта

```
airflow-etl/
├── docker-compose.yml     ← поднимает Airflow + PostgreSQL
├── init-etl-db.sql        ← создаёт etl_db и таблицу currency_rates
├── dags/
│   └── currency_etl.py    ← сам DAG (extract → transform → load)
├── logs/                  ← логи задач (создаётся автоматически)
└── plugins/               ← место для плагинов Airflow
```

---

## Быстрый старт

### 1. Установить Docker Desktop
https://www.docker.com/products/docker-desktop/

### 2. Создать папку и скопировать файлы
```bash
mkdir airflow-etl
cd airflow-etl
# скопируй сюда все файлы из архива
```

### 3. Создать папки для логов (нужны права)
```bash
mkdir -p logs plugins
# На Linux/Mac дополнительно:
echo -e "AIRFLOW_UID=$(id -u)" > .env
```

### 4. Запустить
```bash
# Первый раз (инициализация БД + создание пользователя admin)
docker compose up airflow-init

# Потом запустить всё
docker compose up -d
```

### 5. Открыть Airflow UI
- URL: http://localhost:8080
- Логин: `admin`
- Пароль: `admin`

DAG `currency_etl` появится в списке — нажми кнопку ▶ (Trigger DAG) чтобы запустить вручную.

---

## Что происходит внутри

### extract_data
- Запрашивает курсы валют с `https://nationalbank.kz/rss/get_rates.cfm`
- Если API недоступен — использует fallback данные (для демо)
- Сохраняет XML в XCom (внутренний механизм передачи данных между задачами)

### transform_data
- Парсит XML с помощью `xml.etree.ElementTree`
- Фильтрует только нужные валюты: USD, EUR, RUB, CNY, GBP
- Конвертирует строки в числа, убирает некорректные данные
- Использует `pandas.DataFrame` для удобной работы

### load_to_postgres
- Подключается к PostgreSQL через `psycopg2`
- Делает **upsert** — если запись уже есть (та же валюта + та же дата), обновляет курс
- При ошибке делает rollback транзакции

---

## Проверить данные в БД

```bash
# Подключиться к PostgreSQL напрямую
docker compose exec postgres psql -U etl_user -d etl_db

# Внутри psql:
SELECT * FROM currency_rates ORDER BY rate_date DESC;
\q
```

---

## Остановить
```bash
docker compose down          # остановить контейнеры
docker compose down -v       # остановить + удалить данные БД
```

---

## Стек
- Apache Airflow 2.9.1
- PostgreSQL 16
- Python 3.11 (внутри контейнера)
- Библиотеки: requests, pandas, psycopg2-binary

---

## Что это показывает на собеседовании
1. Понимание ETL-принципов (Extract → Transform → Load)
2. Работа с DAG-ами в Airflow (PythonOperator, зависимости, расписание)
3. Работа с реальным API и XML
4. SQL: upsert-паттерн (`ON CONFLICT DO UPDATE`)
5. Проектирование схемы БД (индексы, уникальные ключи)
6. Обработка ошибок и логирование
7. Docker Compose для локальной разработки
