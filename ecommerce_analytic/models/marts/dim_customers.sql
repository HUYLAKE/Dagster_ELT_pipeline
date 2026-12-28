
WITH customers AS (
    SELECT *
    FROM {{ ref('stg_customers') }}
)

SELECT
    customer_id,
    full_name,
    email,
    phone,
    city,
    loyalty_tier,
    registered_at,

    DATE(registered_at) AS registration_date,

    CASE
        WHEN loyalty_tier = 'gold' THEN 'Premium'
        WHEN loyalty_tier = 'silver' THEN 'Standard'
        WHEN loyalty_tier = 'bronze' THEN 'Basic'
        ELSE 'Unknown'
    END AS customer_segment

FROM customers
