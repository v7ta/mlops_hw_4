#!/bin/bash

echo "Running query: Category of Largest Transaction by State"
echo "========================================================="

clickhouse-client --host localhost --query "
SELECT
    us_state,
    cat_id AS category,
    amount AS max_amount
FROM transactions.transactions
WHERE (us_state, amount) IN (
    SELECT
        us_state,
        max(amount) AS max_amount
    FROM transactions.transactions
    GROUP BY us_state
)
ORDER BY us_state
FORMAT CSVWithNames
" > /scripts/result.csv

echo "Results saved to /scripts/result.csv"
echo ""
echo "Preview of results:"
head -20 /scripts/result.csv
