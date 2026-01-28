{{
  config(
    materialized = 'table',
    )
}}
SELECT
    event_type AS Event_Type,
    COUNT(DISTINCT user_id) AS Unique_Users,
    MIN(timestamp) AS First_Event_Time,
    MAX(timestamp) AS Last_Event_Time,
    COUNT(*) AS Event_Count
FROM
    {{ source('silver', 'events') }}
GROUP BY
    event_type
ORDER BY
    Event_Count DESC