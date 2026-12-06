CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;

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