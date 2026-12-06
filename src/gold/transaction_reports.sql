-- 1. Daily activity: how many transactions and active accounts did we see?
SELECT
    DATE(transaction_ts) AS transaction_date_utc,
    COUNT(*) AS transaction_count,
    COUNT(DISTINCT account_id) AS active_account_count
FROM transactions
WHERE transaction_ts >= UTC_DATE() - INTERVAL 29 DAY
GROUP BY DATE(transaction_ts)
ORDER BY transaction_date_utc DESC;

-- 2. Failure rates: which transaction types fail most often?
SELECT
    transaction_type,
    COUNT(*) AS total_attempts,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_attempts,
    ROUND(100.0 * SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) / COUNT(*), 2)
        AS failure_rate_pct
FROM transactions
WHERE transaction_ts >= UTC_TIMESTAMP() - INTERVAL 7 DAY
GROUP BY transaction_type
ORDER BY failure_rate_pct DESC, total_attempts DESC, transaction_type;

-- 3. Completed value: how much did each transaction type process per currency?
-- Older batches used 'successful' for completed transactions.
SELECT
    currency,
    transaction_type,
    COUNT(*) AS completed_count,
    SUM(amount) AS completed_amount
FROM transactions
WHERE status IN ('completed', 'successful')
  AND transaction_ts >= UTC_DATE() - INTERVAL 29 DAY
GROUP BY currency, transaction_type
ORDER BY currency, completed_amount DESC, transaction_type;

-- 4. Pending backlog: how many transactions older than two hours are marked pending?
SELECT
    currency,
    transaction_type,
    COUNT(*) AS pending_count,
    SUM(amount) AS pending_amount,
    MIN(transaction_ts) AS oldest_pending_at_utc
FROM transactions
WHERE status = 'pending'
  AND transaction_ts < UTC_TIMESTAMP() - INTERVAL 2 HOUR
GROUP BY currency, transaction_type
ORDER BY pending_count DESC, currency, transaction_type;

-- 5. Data freshness: when did the 20 most recent batches arrive?
SELECT
    batch_id,
    COUNT(*) AS rows_loaded,
    MAX(loaded_at) AS loaded_at_utc
FROM transactions
GROUP BY batch_id
ORDER BY loaded_at_utc DESC, batch_id DESC
LIMIT 20;
