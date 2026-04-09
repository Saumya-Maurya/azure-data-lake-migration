-- Source database schema (simulates Oracle on-premise source)
-- This represents the LEGACY system being migrated to Azure Data Lake

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ── Customers ─────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS customers (
    customer_id     BIGINT PRIMARY KEY,
    first_name      VARCHAR(50)  NOT NULL,
    last_name       VARCHAR(50)  NOT NULL,
    email           VARCHAR(120) NOT NULL UNIQUE,
    phone           VARCHAR(20),
    address         VARCHAR(200),
    city            VARCHAR(60),
    country         CHAR(2)      NOT NULL DEFAULT 'CA',
    tier            VARCHAR(20)  NOT NULL DEFAULT 'standard',  -- standard | gold | platinum
    annual_spend    NUMERIC(12,2) DEFAULT 0,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_cust_updated ON customers(updated_at);
CREATE INDEX idx_cust_tier    ON customers(tier);

-- ── Accounts ──────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS accounts (
    account_id      BIGINT PRIMARY KEY,
    customer_id     BIGINT NOT NULL REFERENCES customers(customer_id),
    account_type    VARCHAR(20) NOT NULL,   -- chequing | savings | credit
    balance         NUMERIC(14,2) NOT NULL DEFAULT 0,
    status          VARCHAR(20) NOT NULL DEFAULT 'active',   -- active | frozen | closed
    credit_limit    NUMERIC(12,2),
    risk_score      NUMERIC(5,3) DEFAULT 0,
    opened_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_acct_customer ON accounts(customer_id);
CREATE INDEX idx_acct_updated  ON accounts(updated_at);

-- ── Transactions ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id  BIGINT PRIMARY KEY,
    account_id      BIGINT NOT NULL REFERENCES accounts(account_id),
    amount          NUMERIC(12,2) NOT NULL,
    transaction_type VARCHAR(20) NOT NULL,  -- debit | credit | transfer
    merchant_name   VARCHAR(100),
    merchant_category VARCHAR(30),
    status          VARCHAR(20) NOT NULL DEFAULT 'completed',
    transaction_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_txn_account   ON transactions(account_id);
CREATE INDEX idx_txn_ts        ON transactions(transaction_at DESC);
CREATE INDEX idx_txn_updated   ON transactions(updated_at);

-- ── Trigger: auto-update updated_at ──────────────────────────────────────────
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN NEW.updated_at = NOW(); RETURN NEW; END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_customers_updated
    BEFORE UPDATE ON customers FOR EACH ROW EXECUTE FUNCTION update_updated_at();
CREATE TRIGGER trg_accounts_updated
    BEFORE UPDATE ON accounts  FOR EACH ROW EXECUTE FUNCTION update_updated_at();
CREATE TRIGGER trg_txn_updated
    BEFORE UPDATE ON transactions FOR EACH ROW EXECUTE FUNCTION update_updated_at();
