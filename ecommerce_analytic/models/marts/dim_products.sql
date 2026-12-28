
WITH products AS (
    SELECT *
    FROM {{ ref('stg_products') }}
)

SELECT
    product_id,
    product_name,
    category,
    unit_price,
    stock_quantity,
    updated_at,

    CASE
        WHEN stock_quantity = 0 THEN 'Out of Stock'
        WHEN stock_quantity <= 10 THEN 'Low Stock'
        ELSE 'In Stock'
    END AS stock_status,

    CASE
        WHEN unit_price < 1000000 THEN 'Low Price'
        WHEN unit_price < 5000000 THEN 'Mid Price'
        ELSE 'High Price'
    END AS price_segment

FROM products
