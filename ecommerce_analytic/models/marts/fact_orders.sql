
WITH orders AS (
    SELECT *
    FROM {{ ref('stg_orders') }}
),

customers AS (
    SELECT
        customer_id,
        customer_segment
    FROM {{ ref('dim_customers') }}
),

products AS (
    SELECT
        product_id,
        category,
        price_segment
    FROM {{ ref('dim_products') }}
)

SELECT
    o.order_id,
    o.customer_id,
    o.product_id,

    o.quantity,
    o.total_amount,
    o.status,
    o.ordered_at,

    DATE(o.ordered_at) AS order_date,

    c.customer_segment,

    p.category AS product_category,
    p.price_segment,

    CASE
        WHEN o.status = 'completed' THEN o.total_amount
        ELSE 0
    END AS recognized_revenue

FROM orders AS o

LEFT JOIN customers AS c
    ON o.customer_id = c.customer_id

LEFT JOIN products AS p
    ON o.product_id = p.product_id
