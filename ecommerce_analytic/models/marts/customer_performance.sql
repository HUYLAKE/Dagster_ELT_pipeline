
WITH customer_orders AS (
    SELECT
        customer_id,

        COUNT(DISTINCT order_id) AS total_orders,

        COUNT(DISTINCT CASE
            WHEN status = 'completed' THEN order_id
        END) AS completed_orders,

        COUNT(DISTINCT CASE
            WHEN status = 'cancelled' THEN order_id
        END) AS cancelled_orders,

        SUM(quantity) AS total_quantity,

        SUM(recognized_revenue) AS total_spent,

        MIN(order_date) AS first_order_date,

        MAX(order_date) AS last_order_date

    FROM {{ ref('fact_orders') }}

    GROUP BY customer_id
)

SELECT
    c.customer_id,
    c.full_name,
    c.email,
    c.city,
    c.customer_segment,

    COALESCE(o.total_orders, 0) AS total_orders,

    COALESCE(o.completed_orders, 0) AS completed_orders,

    COALESCE(o.cancelled_orders, 0) AS cancelled_orders,

    COALESCE(o.total_quantity, 0) AS total_quantity,

    COALESCE(o.total_spent, 0) AS total_spent,

    o.first_order_date,
    o.last_order_date,

    ROUND(
        COALESCE(o.total_spent, 0)
        / NULLIF(o.completed_orders, 0),
        2
    ) AS average_order_value

FROM {{ ref('dim_customers') }} AS c

LEFT JOIN customer_orders AS o
    ON c.customer_id = o.customer_id
