CREATE DATABASE warehouse;
\connect warehouse

CREATE TABLE transactions (
    data_date        DATE          NOT NULL,
    transaction_id   TEXT          NOT NULL,
    customer_id      TEXT          NOT NULL,
    transaction_time TIMESTAMP     NOT NULL,
    transaction_date DATE          NOT NULL,
    amount           NUMERIC(18,2) NOT NULL,
    status           TEXT          NOT NULL,
    currency         TEXT          NOT NULL,
    PRIMARY KEY (data_date, transaction_id)
);
CREATE INDEX ON transactions (transaction_id, data_date DESC);
CREATE INDEX ON transactions (transaction_date);

CREATE TABLE daily_success_summary (
    data_date         DATE          NOT NULL,
    transaction_date  DATE          NOT NULL,
    currency          TEXT          NOT NULL,
    transaction_count INT           NOT NULL,
    total_amount      NUMERIC(18,2) NOT NULL,
    PRIMARY KEY (data_date, transaction_date, currency)
);

CREATE TABLE pipeline_run_log (
    run_id        TEXT PRIMARY KEY,
    data_date     DATE        NOT NULL,
    status        TEXT        NOT NULL,
    loaded_rows   INT,
    rejected_rows INT,
    error_message TEXT,
    logged_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
