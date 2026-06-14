-- Измерение персонажей (только уникальные атрибуты конкретного лица)
SELECT 
    character_id,
    name,
    status,
    species,
    gender
FROM {{ ref('stg_characters') }}
