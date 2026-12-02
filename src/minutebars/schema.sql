CREATE TABLE IF NOT EXISTS companies (
    cik BIGINT PRIMARY KEY CHECK (cik > 0),
    legal_name VARCHAR NOT NULL,
    ticker_current VARCHAR,
    first_seen DATE,
    last_seen DATE,
    source VARCHAR,
    confidence VARCHAR
);

CREATE TABLE IF NOT EXISTS companies_unmapped (
    ticker VARCHAR PRIMARY KEY,
    legal_name VARCHAR,
    first_seen DATE NOT NULL,
    last_seen DATE NOT NULL,
    reason VARCHAR NOT NULL
);

-- 起止日期来自参考映射中的观测范围。
CREATE TABLE IF NOT EXISTS ticker_map (
    ticker VARCHAR NOT NULL,
    cik BIGINT NOT NULL REFERENCES companies (cik),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL CHECK (valid_to >= valid_from),
    source VARCHAR,
    confidence VARCHAR,
    PRIMARY KEY (ticker, cik, valid_from)
);

CREATE TABLE IF NOT EXISTS membership_spells (
    spell_id VARCHAR PRIMARY KEY,
    ticker VARCHAR NOT NULL,
    cik BIGINT REFERENCES companies (cik),
    spell_no INTEGER NOT NULL,
    spell_start DATE NOT NULL,
    spell_end DATE NOT NULL CHECK (spell_end >= spell_start),
    gap_days_prev INTEGER,
    needs_review BOOLEAN NOT NULL,
    UNIQUE (ticker, spell_no)
);

-- 写入时保证 (hf_ticker, datetime) 唯一，行情表无需为此维护 ART 索引。
-- 按时间顺序写入，便于 DuckDB 用区块统计跳过查询范围之外的数据。
CREATE TABLE IF NOT EXISTS bars_1m (
    datetime TIMESTAMP NOT NULL,
    ticker VARCHAR NOT NULL,
    hf_ticker VARCHAR NOT NULL,
    cik BIGINT,
    spell_id VARCHAR,
    open DOUBLE NOT NULL,
    high DOUBLE NOT NULL,
    low DOUBLE NOT NULL,
    close DOUBLE NOT NULL,
    volume BIGINT NOT NULL,
    source VARCHAR NOT NULL
);

CREATE VIEW IF NOT EXISTS bars_1m_in_index AS
SELECT * FROM bars_1m WHERE spell_id IS NOT NULL;
