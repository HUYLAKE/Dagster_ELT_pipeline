
WITH source AS (

    SELECT *
    FROM {{ source('ecommerce_raw', 'products') }}

),

renamed AS (

    SELECT
        TRIM(product_id) AS product_id,
        TRIM(product_name) AS product_name,
        TRIM(category) AS category,
        unit_price,
        stock_quantity,
        {{ convert_to_vietnam_time('updated_at') }} AS updated_at


    FROM source

)

SELECT *
FROM renamed
