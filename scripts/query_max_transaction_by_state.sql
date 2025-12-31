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
ORDER BY us_state;
