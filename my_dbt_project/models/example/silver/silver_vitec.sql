{{ config(
    materialized='incremental',
    unique_key='vitec_id',
    incremental_strategy='merge',
    schema='silver'
) }}

WITH raw AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY record_hash
               ORDER BY txt_date DESC
           ) AS rn
    FROM {{ source('bronze', 'vitec_energy_usage') }}
),

latest AS (
    SELECT *
    FROM raw
    WHERE rn = 1
)

SELECT
    record_hash AS vitec_id,

    CASE
        WHEN Period RLIKE '^[0-9]{4}-[0-9]{1}$' THEN
            to_date(
                concat(substr(Period, 1, 5), '0', substr(Period, 6, 1)),
                'yyyy-MM'
            )
        WHEN Period RLIKE '^[0-9]{4}-[0-9]{2}$' THEN
            to_date(Period, 'yyyy-MM')
        ELSE NULL
    END AS Period_Date,

    regexp_extract(Visningsnamn, '^(\\d{5})', 1) AS PropertyNumber,
    ltrim(regexp_replace(Visningsnamn, '^(\\d{5})', '')) AS PropertyName,

    Rapportslag AS Energy_Type,

    CAST(regexp_replace(trim(Namnarens_varde), ',', '.') AS DOUBLE) AS Area,

    CASE 
        WHEN trim(Forbrukning_normalarskorrigering) IN ('-', '') THEN NULL
        ELSE CAST(regexp_replace(trim(Forbrukning_normalarskorrigering), ',', '.') AS DOUBLE)
    END AS Consumption,

    Enhet_forbrukning_normalarskorrigering AS Unit,

    current_timestamp() AS _load_time

FROM latest

{% if is_incremental() %}
WHERE latest.record_hash NOT IN (
    SELECT vitec_id FROM {{ this }}
)
{% endif %}
