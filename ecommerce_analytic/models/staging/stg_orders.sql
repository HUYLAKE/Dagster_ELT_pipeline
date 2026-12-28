
WITH source AS (
    SELECT *
    FROM {{ source('ecommerce_raw', 'orders') }}
),

renamed AS (
    SELECT
        TRIM(order_id) AS order_id,
        TRIM(customer_id) AS customer_id,
        TRIM(product_id) AS product_id,
        quantity,
        total_amount,
        LOWER(TRIM(status)) AS status,
        {{ convert_to_vietnam_time('ordered_at') }} AS ordered_at
    FROM source
)

SELECT *
FROM renamed
