-- SQL Server objects used by both scenarios. Column list mirrors spark/schemas/sample_schema.json
-- plus the derived columns added in transform(); replace with the customer's real target (TBD-SCHEMA).

IF OBJECT_ID('dbo.transactions') IS NULL
CREATE TABLE dbo.transactions (
    txn_id        VARCHAR(16)    NOT NULL PRIMARY KEY,
    account_id    VARCHAR(16)    NOT NULL,
    txn_ts        DATETIME2(0)   NOT NULL,
    amount        DECIMAL(18,2)  NOT NULL,
    currency      CHAR(3)        NOT NULL,
    merchant      NVARCHAR(200)  NULL,
    status        VARCHAR(16)    NOT NULL,
    source_file   NVARCHAR(260)  NOT NULL,
    txn_date      DATE           NOT NULL,
    is_large_txn  BIT            NOT NULL,
    batch_id      VARCHAR(64)    NOT NULL,
    load_run_id   VARCHAR(250)   NOT NULL,
    loaded_at     DATETIME2(3)   NOT NULL
);

-- Overwritten (TRUNCATE + insert) by the Spark job on every batch, then MERGEd into dbo.transactions.
IF OBJECT_ID('dbo.stg_transactions') IS NULL
CREATE TABLE dbo.stg_transactions (
    txn_id        VARCHAR(16)    NOT NULL,
    account_id    VARCHAR(16)    NOT NULL,
    txn_ts        DATETIME2(0)   NOT NULL,
    amount        DECIMAL(18,2)  NOT NULL,
    currency      CHAR(3)        NOT NULL,
    merchant      NVARCHAR(200)  NULL,
    status        VARCHAR(16)    NOT NULL,
    source_file   NVARCHAR(260)  NOT NULL,
    txn_date      DATE           NOT NULL,
    is_large_txn  BIT            NOT NULL,
    batch_id      VARCHAR(64)    NOT NULL,
    load_run_id   VARCHAR(250)   NOT NULL,
    loaded_at     DATETIME2(3)   NOT NULL
);

-- One row per processed batch. The Airflow verify_load task compares this with dbo.transactions.
IF OBJECT_ID('dbo.etl_batch_audit') IS NULL
CREATE TABLE dbo.etl_batch_audit (
    audit_id       BIGINT IDENTITY(1,1) PRIMARY KEY,
    load_run_id    VARCHAR(250)  NOT NULL,
    batch_id       VARCHAR(64)   NOT NULL,
    rows_in        BIGINT        NOT NULL,
    rows_valid     BIGINT        NOT NULL,
    rows_rejected  BIGINT        NOT NULL,
    loaded_at      DATETIME2(3)  NOT NULL
);
