CREATE SCHEMA IF NOT EXISTS vkr;

CREATE TABLE IF NOT EXISTS vkr.news (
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
    loaded_at TIMESTAMP DEFAULT now(),
    CONSTRAINT uq_news_date_title UNIQUE (date, article_title)
);