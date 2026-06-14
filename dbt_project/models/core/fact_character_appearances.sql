-- Таблица Фактов: фиксация события "Появление персонажа в эпизоде"
WITH unnested_episodes AS (
    SELECT 
        character_id,
        -- Эта функция Postgres разворачивает JSON-массив в строки
        jsonb_array_elements_text(episode_json_array) as episode_url
    FROM {{ ref('stg_characters') }}
)

SELECT 
    character_id,
    -- Вырезаем ID эпизода из конца ссылки (например '.../episode/28' -> 28)
    CAST(REPLACE(episode_url, 'https://rickandmortyapi.com/api/episode/', '') AS INTEGER) as episode_id
FROM unnested_episodes
