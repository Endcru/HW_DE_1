CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dm;

-- Подключение BI имеет только чтение аналитической БД.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        CREATE USER bi_reader WITH PASSWORD 'bi_password';
    END IF;
END
$$;
SELECT format('GRANT CONNECT ON DATABASE %I TO bi_reader', current_database()) \gexec
GRANT USAGE ON SCHEMA stg TO bi_reader;
GRANT USAGE ON SCHEMA ods TO bi_reader;
GRANT USAGE ON SCHEMA dm TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA stg TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA ods TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA dm TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA stg GRANT SELECT ON TABLES TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA ods GRANT SELECT ON TABLES TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA dm GRANT SELECT ON TABLES TO bi_reader;

-- Сырой слой: строка файла как текст, до приведения типов.
CREATE TABLE IF NOT EXISTS stg.news (
    id SERIAL PRIMARY KEY,
    unnamed_0 TEXT,
    date TEXT,
    article_title TEXT,
    stock_symbol TEXT,
    url TEXT,
    publisher TEXT,
    author TEXT,
    article TEXT,
    lsa_summary TEXT,
    luhn_summary TEXT,
    textrank_summary TEXT,
    lexrank_summary TEXT,
    loaded_at TIMESTAMP NOT NULL DEFAULT now()
);

-- Очищенный слой: типы приведены, повтор новости отсекается ключом.
CREATE TABLE IF NOT EXISTS ods.news (
    id SERIAL PRIMARY KEY,
    date TIMESTAMP NOT NULL,
    article_title TEXT NOT NULL,
    stock_symbol VARCHAR(32),
    url TEXT,
    publisher TEXT,
    author TEXT,
    article TEXT,
    lsa_summary TEXT,
    luhn_summary TEXT,
    textrank_summary TEXT,
    lexrank_summary TEXT,
    loaded_at TIMESTAMP NOT NULL DEFAULT now(),
    CONSTRAINT uq_ods_news_date_title UNIQUE (date, article_title)
);
