CREATE TABLE IF NOT EXISTS account_overview_v1 (
    id      UUID   PRIMARY KEY,
    owner   TEXT   NOT NULL,
    balance BIGINT NOT NULL
);
