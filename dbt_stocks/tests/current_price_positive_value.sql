SELECT *
FROM {{ ref('silver_stg_stock_quotes') }}
WHERE current_price <= 0