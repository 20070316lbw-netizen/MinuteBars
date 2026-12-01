-- S&P 500 1-minute bars — DuckDB schema (draft, 2026-12-01)
-- Decision locked by Ong 2026-12-01: identity key is CIK (SEC EDGAR).
-- CIK is a BIGINT, not a string: Apple 320193, Meta 1326801, etc.
-- Display zero-padded with lpad(cik::VARCHAR, 10, '0') when needed.
-- DuckDB parses PRIMARY KEY / FOREIGN KEY; enforce the joins in ETL,
-- do not rely on DuckDB to reject bad rows at load time.

-- 1. Companies: one row per legal entity, keyed by CIK.
--    A rename (FB -> META) is one row. A ticker reuse is two rows.
--    A name reuse (old GM / new GM) is two rows with different cik.
CREATE TABLE IF NOT EXISTS companies (
    cik BIGINT PRIMARY KEY,
    legal_name VARCHAR NOT NULL,
    ticker_current VARCHAR,
    first_seen DATE,
    last_seen DATE,
    source VARCHAR,          -- 'sec_edgar' | 'wikipedia' | 'manual'
    confidence VARCHAR,      -- 'high' | 'low'
    updated_at TIMESTAMP DEFAULT current_timestamp
);

-- Unmapped / CIK-not-found names go here, NOT as cik = 0 in companies.
-- Keeps the FK on the other tables clean (NULL cik = unknown, not a company).
CREATE TABLE IF NOT EXISTS companies_unmapped (
    name_slug VARCHAR PRIMARY KEY,
    legal_name VARCHAR,
    first_seen DATE,
    last_seen DATE,
    reason VARCHAR
);

-- 2. Ticker map: a ticker label is valid for one company over one interval.
--    Same ticker, two cik values, disjoint intervals => ticker reuse.
--    Same cik, two tickers, adjacent intervals => rename.
CREATE TABLE IF NOT EXISTS ticker_map (
    ticker VARCHAR NOT NULL,
    cik BIGINT NOT NULL REFERENCES companies (cik),
    valid_from DATE NOT NULL,
    valid_to DATE,           -- NULL = still valid at window end 2026-11-28
    event VARCHAR,           -- 'ipo' | 'rename_from_X' | 'rename_to_X' | 'reuse' | 'delist'
    source VARCHAR,
    PRIMARY KEY (ticker, cik, valid_from)
);

-- 3. Index membership spells: one row per continuous in-index spell.
--    gap < 30 days is merged upstream (announcement vs effective date);
--    gap >= 30 days is a new spell. See identity-spells-design.md §4.
CREATE TABLE IF NOT EXISTS membership_spells (
    spell_id VARCHAR PRIMARY KEY,  -- '{ticker}-{spell_no}', e.g. 'COIN-2'
    ticker VARCHAR NOT NULL,
    cik BIGINT REFERENCES companies (cik),  -- NULL when CIK unknown
    spell_no INTEGER NOT NULL,
    spell_start DATE NOT NULL,
    spell_end DATE,              -- NULL = still in index at 2026-11-28
    gap_days_prev INTEGER,       -- NULL for spell 1
    reason VARCHAR,              -- 'add' | 're-add' | 'rename' | 'ipo_reuse'
    reuse_suspected BOOLEAN DEFAULT FALSE,
    needs_review BOOLEAN DEFAULT FALSE,
    UNIQUE (ticker, spell_no)
);

-- 4. Bars: 1-minute OHLCV, Clean, IEX-only, 2022-03-07 .. 2026-11-28.
--    Load from Parquet, then fill cik / spell_id by joining ticker_map
--    and membership_spells on the bar date. Do NOT fill cik at download
--    time: the HF file is keyed by ticker only, and a reused ticker
--    would otherwise silently mix two companies.
--    Recommended load (Parquet files are data/{ticker}.parquet):
--      CREATE VIEW bars_raw AS
--        SELECT * FROM read_parquet('data/*.parquet', filename = true);
--    then INSERT INTO bars_1m ... SELECT ... FROM bars_raw
--    JOIN ticker_map ON ticker AND datetime::DATE BETWEEN valid_from
--      AND coalesce(valid_to, DATE '2026-11-28').
CREATE TABLE IF NOT EXISTS bars_1m (
    datetime TIMESTAMP NOT NULL,
    ticker VARCHAR NOT NULL,
    cik BIGINT REFERENCES companies (cik),
    spell_id VARCHAR REFERENCES membership_spells (spell_id),
    open DOUBLE,
    high DOUBLE,
    low DOUBLE,
    close DOUBLE,
    volume BIGINT,
    source VARCHAR,              -- 'iex'
    PRIMARY KEY (ticker, datetime)
);

-- Useful indexes for the queries Ong will run most.
-- DuckDB is columnar; these are for the join keys, not for scanning bars.
CREATE INDEX IF NOT EXISTS idx_ticker_map_cik ON ticker_map (cik, valid_from);
CREATE INDEX IF NOT EXISTS idx_spells_cik ON membership_spells (cik, spell_start);
CREATE INDEX IF NOT EXISTS idx_bars_cik_time ON bars_1m (cik, datetime);
CREATE INDEX IF NOT EXISTS idx_bars_spell ON bars_1m (spell_id, datetime);

-- Example queries (not part of the load):
-- 1. All bars for one company across a rename (FB -> META, one cik):
--    SELECT * FROM bars_1m WHERE cik = 1326801 ORDER BY datetime;
-- 2. Index members on a date (point-in-time, no look-ahead):
--    SELECT ticker, cik FROM membership_spells
--    WHERE spell_start <= DATE '2024-06-03' AND coalesce(spell_end, DATE '2026-11-28') >= DATE '2024-06-03';
-- 3. Reused tickers (same ticker, >1 company):
--    SELECT ticker, count(DISTINCT cik) AS n_companies FROM ticker_map GROUP BY ticker HAVING n_companies > 1;
-- 4. Bars that fall outside every spell (should be 0 after filtering):
--    SELECT count(*) FROM bars_1m WHERE spell_id IS NULL;
