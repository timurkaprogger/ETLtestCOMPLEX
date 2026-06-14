-- Базовая очистка и приведение типов
WITH raw AS (
    SELECT * FROM {{ source('public', 'raw_characters') }}
)

SELECT 
    CAST(id AS INTEGER) as character_id,
    name,
    status,
    species,
    gender,
    -- Вытаскиваем название планеты из строки словаря
    SUBSTRING(origin FROM '''name'': ''([^'']+)''') as origin_name,
    SUBSTRING(location FROM '''name'': ''([^'']+)''') as location_name,
    
    -- Превращаем строковый Python-список в настоящий JSONB-массив для Postgres
    -- Строка вида: "['url1', 'url2']" -> '["url1", "url2"]'
    CAST(
        REPLACE(REPLACE(episode, '''', '"'), 'None', 'null') 
        AS JSONB
    ) as episode_json_array

FROM raw
WHERE id IS NOT NULL
