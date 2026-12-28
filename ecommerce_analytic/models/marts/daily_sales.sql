
WITH daily_sales AS (
    SELECT
        order_date,

        COUNT(DISTINCT order_id) AS total_orders,

        COUNT(DISTINCT CASE
            WHEN status = 'completed' THEN order_id
        END) AS completed_orders,

        COUNT(DISTINCT CASE
            WHEN status = 'cancelled' THEN order_id
        END) AS cancelled_orders,

        SUM(quantity) AS total_quantity,

        SUM(recognized_revenue) AS total_revenue

    FROM {{ ref('fact_orders') }}

    GROUP BY order_date
)

SELECT
    order_date,
    total_orders,
    completed_orders,
    cancelled_orders,
    total_quantity,
    total_revenue,

    ROUND(
        total_revenue / NULLIF(completed_orders, 0),
        2
    ) AS average_order_value

FROM daily_sales
