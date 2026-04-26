{{
  config(
    materialized='incremental',
    schema='silver',
    unique_key='trip_id',
    on_schema_change='fail',
    incremental_strategy='merge'    
  )
}}

WITH trips AS (
    SELECT *
    FROM {{ source('silver_source', 'silver_trips') }}
)

SELECT *
FROM trips

{% if is_incremental() %}
WHERE trips.last_updated_timestamp >= (SELECT COALESCE(MAX(last_updated_timestamp), '1900-01-01')
    FROM {{ this }}
)
{% endif %}