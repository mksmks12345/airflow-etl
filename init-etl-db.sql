-- ─────────────────────────────────────────────────────────
--  Инициализация ETL-базы данных
--  Выполняется автоматически при первом запуске PostgreSQL
-- ─────────────────────────────────────────────────────────

-- Создаём отдельную БД для ETL-данных (Airflow использует свою БД)
CREATE USER etl_user WITH PASSWORD 'etl_pass';
CREATE DATABASE etl_db OWNER etl_user;

-- Подключаемся к etl_db и создаём таблицу
\c etl_db

-- Таблица курсов валют
CREATE TABLE IF NOT EXISTS currency_rates (
    id            SERIAL PRIMARY KEY,
    currency_code VARCHAR(3)     NOT NULL,       -- USD, EUR, RUB...
    currency_name VARCHAR(100),                  -- Название валюты
    rate_to_kzt   NUMERIC(18, 4) NOT NULL,       -- Курс к тенге
    rate_date     DATE           NOT NULL,        -- Дата курса
    source        VARCHAR(50)    DEFAULT 'NBK',   -- Источник данных
    loaded_at     TIMESTAMP      DEFAULT NOW(),   -- Когда загружено в БД
    UNIQUE (currency_code, rate_date)             -- Нет дублей
);

-- Индекс для быстрого поиска по дате
CREATE INDEX idx_currency_rates_date ON currency_rates (rate_date DESC);
CREATE INDEX idx_currency_rates_code ON currency_rates (currency_code);

GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO etl_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO etl_user;

-- Пример данных (чтобы сразу что-то было в таблице)
INSERT INTO currency_rates (currency_code, currency_name, rate_to_kzt, rate_date, source)
VALUES
    ('USD', 'Доллар США',       450.00, CURRENT_DATE - 1, 'seed'),
    ('EUR', 'Евро',             490.00, CURRENT_DATE - 1, 'seed'),
    ('RUB', 'Российский рубль',   4.90, CURRENT_DATE - 1, 'seed')
ON CONFLICT DO NOTHING;
