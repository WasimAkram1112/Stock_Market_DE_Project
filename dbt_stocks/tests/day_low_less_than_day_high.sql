SELECT *
FROM {{ ref('silver_stg_stock_quotes') }}
WHERE day_low > day_high