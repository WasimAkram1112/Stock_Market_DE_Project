{{ config(schema='COMMONS') }}

SELECT
    data:c::float AS current_price,
    data:d::float AS change_amount,
    data:dp::float AS change_percent,
    data:h::float AS day_high,
    data:l::float AS day_low,
    data:o::float AS day_open,
    data:pc::float AS prev_close,
    data:t::timestamp AS market_timestamp,
    data:symbol::string AS symbol,
    data:fetched_at::timestamp AS fetched_at
FROM {{ source('raw', 'bronze_stock_quotes_raw') }}