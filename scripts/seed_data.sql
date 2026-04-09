-- Seed realistic data for migration demo
-- Generates: 1,000 customers, 2,500 accounts, 50,000 transactions

-- ── Customers (1,000 rows) ────────────────────────────────────────────────────
INSERT INTO customers (customer_id, first_name, last_name, email, phone, address, city, country, tier, annual_spend, created_at, updated_at)
SELECT
    gs                                                          AS customer_id,
    (ARRAY['James','Sarah','Michael','Emily','David','Jessica','Robert','Ashley',
           'William','Amanda','Daniel','Stephanie','Liam','Olivia','Noah','Emma'])[1 + (gs % 16)]
                                                                AS first_name,
    (ARRAY['Smith','Johnson','Williams','Brown','Jones','Garcia','Miller','Davis',
           'Wilson','Moore','Taylor','Anderson','Thomas','Jackson','White','Harris'])[1 + (gs % 16)]
                                                                AS last_name,
    'user' || gs || '@example.com'                             AS email,
    '+1-' || (200 + gs % 800) || '-555-' || LPAD((gs % 9999)::text, 4, '0')
                                                                AS phone,
    gs || ' Main Street'                                       AS address,
    (ARRAY['Toronto','Vancouver','Montreal','Calgary','Ottawa','Edmonton',
           'Winnipeg','Halifax','Victoria','Saskatoon'])[1 + (gs % 10)]
                                                                AS city,
    'CA'                                                        AS country,
    (ARRAY['standard','standard','standard','gold','gold','platinum'])[1 + (gs % 6)]
                                                                AS tier,
    ROUND((RANDOM() * 50000)::numeric, 2)                      AS annual_spend,
    NOW() - (RANDOM() * INTERVAL '3 years')                    AS created_at,
    NOW() - (RANDOM() * INTERVAL '30 days')                    AS updated_at
FROM generate_series(1, 1000) gs
ON CONFLICT DO NOTHING;

-- ── Accounts (2,500 rows — ~2.5 per customer) ────────────────────────────────
INSERT INTO accounts (account_id, customer_id, account_type, balance, status, credit_limit, risk_score, opened_at, updated_at)
SELECT
    gs                                                          AS account_id,
    1 + (gs % 1000)                                            AS customer_id,
    (ARRAY['chequing','savings','credit'])[1 + (gs % 3)]       AS account_type,
    ROUND((RANDOM() * 25000 - 1000)::numeric, 2)               AS balance,
    (ARRAY['active','active','active','active','frozen','closed'])[1 + (gs % 6)]
                                                                AS status,
    CASE WHEN gs % 3 = 2 THEN ROUND((5000 + RANDOM() * 45000)::numeric, 2) ELSE NULL END
                                                                AS credit_limit,
    ROUND((RANDOM())::numeric, 3)                              AS risk_score,
    NOW() - (RANDOM() * INTERVAL '3 years')                    AS opened_at,
    NOW() - (RANDOM() * INTERVAL '14 days')                    AS updated_at
FROM generate_series(1, 2500) gs
ON CONFLICT DO NOTHING;

-- ── Transactions (50,000 rows) ────────────────────────────────────────────────
INSERT INTO transactions (transaction_id, account_id, amount, transaction_type, merchant_name, merchant_category, status, transaction_at, updated_at)
SELECT
    gs                                                          AS transaction_id,
    1 + (gs % 2500)                                            AS account_id,
    ROUND(ABS(((RANDOM() * 500) - 10))::numeric, 2)           AS amount,
    (ARRAY['debit','debit','credit','transfer'])[1 + (gs % 4)] AS transaction_type,
    (ARRAY['Whole Foods','Shell Gas','Amazon','Starbucks','Tim Hortons',
           'Netflix','Rogers','Bell','Shoppers Drug Mart','Canadian Tire',
           'Home Depot','Loblaw','Costco','IKEA','Apple Store'])[1 + (gs % 15)]
                                                                AS merchant_name,
    (ARRAY['grocery','gas','online','restaurant','subscription',
           'telecom','pharmacy','retail','home','electronics'])[1 + (gs % 10)]
                                                                AS merchant_category,
    'completed'                                                 AS status,
    NOW() - (RANDOM() * INTERVAL '180 days')                   AS transaction_at,
    NOW() - (RANDOM() * INTERVAL '180 days')                   AS updated_at
FROM generate_series(1, 50000) gs
ON CONFLICT DO NOTHING;

-- ── Simulate some changes (for incremental load testing) ─────────────────────
-- Update 50 customers (tier upgrades, address changes)
UPDATE customers SET
    tier        = 'platinum',
    annual_spend = annual_spend * 1.5,
    address     = '999 New Address St',
    updated_at  = NOW()
WHERE customer_id IN (SELECT customer_id FROM customers ORDER BY RANDOM() LIMIT 50);

-- Update 100 accounts (balance changes, risk score updates)
UPDATE accounts SET
    balance    = ROUND((RANDOM() * 30000)::numeric, 2),
    risk_score = ROUND((RANDOM())::numeric, 3),
    updated_at = NOW()
WHERE account_id IN (SELECT account_id FROM accounts ORDER BY RANDOM() LIMIT 100);
