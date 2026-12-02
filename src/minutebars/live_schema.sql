CREATE TABLE IF NOT EXISTS hf_downloads (
    hf_ticker VARCHAR PRIMARY KEY,
    remote_last_modified VARCHAR,
    remote_size_bytes BIGINT,
    first_date DATE NOT NULL,
    through_date DATE NOT NULL,
    last_bar_date DATE,
    available_last_date DATE
);

-- A queued ticker has already been downloaded and filtered locally.
CREATE TABLE IF NOT EXISTS pending_downloads (
    hf_ticker VARCHAR PRIMARY KEY,
    remote_last_modified VARCHAR,
    remote_size_bytes BIGINT,
    first_date DATE NOT NULL,
    through_date DATE NOT NULL,
    last_bar_date DATE,
    available_last_date DATE,
    replace_from DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS pending_exports (
    trade_date DATE PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS loaded_months (
    month_start DATE PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS loaded_reference (
    filename VARCHAR PRIMARY KEY,
    size_bytes BIGINT NOT NULL,
    modified_ns BIGINT NOT NULL
);
