-- Измерение локаций (сбор всех уникальных планет из origin и location)
WITH unique_locations AS (
    SELECT DISTINCT location_name
    FROM (
        SELECT origin_name as location_name FROM {{ ref('stg_characters') }}
        UNION
        SELECT location_name FROM {{ ref('stg_characters') }}
    ) as sub
    WHERE location_name IS NOT NULL AND location_name != 'unknown'
)

SELECT 
    -- Создаем суррогатный ключ (хэш) для локации, так как у нас нет её оригинального ID из API
    MD5(location_name) as location_id,
    location_name
FROM unique_locations
