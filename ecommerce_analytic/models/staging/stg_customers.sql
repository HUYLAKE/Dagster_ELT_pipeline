
WITH source AS (

    SELECT *
    FROM {{ source('ecommerce_raw', 'customers') }}

),

cleaned AS (

    SELECT
        TRIM(customer_id) AS customer_id,
        TRIM(full_name) AS full_name,
        LOWER(TRIM(email)) AS email,
        TRIM(phone) AS phone,
        LOWER(
            TRIM(
                REPLACE(city, '.', '')
            )
        ) AS city_cleaned,
        LOWER(TRIM(loyalty_tier)) AS loyalty_tier,
        registered_at

    FROM source

),

standardized AS (

    SELECT
        customer_id,
        full_name,
        email,
        phone,

        CASE
            WHEN city_cleaned IN (
                'tp đà nẵng',
                'thành phố đà nẵng'
            ) THEN 'Đà Nẵng'

            WHEN city_cleaned IN (
                'tp hồ chí minh',
                'thành phố hồ chí minh'
            ) THEN 'Hồ Chí Minh'

            WHEN city_cleaned IN (
                'tp hải phòng',
                'thành phố hải phòng'
            ) THEN 'Hải Phòng'

            WHEN city_cleaned IN (
                'tp hà nội',
                'thành phố hà nội'
            ) THEN 'Hà Nội'

            WHEN city_cleaned IN (
                'tp huế',
                'thành phố huế'
            ) THEN 'Huế'

            WHEN city_cleaned IN (
                'tp cần thơ',
                'thành phố cần thơ'
            ) THEN 'Cần Thơ'

            ELSE TRIM(city_cleaned)
        END AS city,

        loyalty_tier,
        {{ convert_to_vietnam_time('registered_at') }} AS registered_at

    FROM cleaned

)

SELECT *
FROM standardized
