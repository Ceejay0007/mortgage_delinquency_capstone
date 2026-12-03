-- One row per month from 2000 to 2026, with a recession flag from FRED (USREC)

WITH months AS (
    SELECT CAST(month_date AS DATE) AS month_date
    FROM UNNEST(sequence(DATE '2000-01-01', DATE '2026-12-01', INTERVAL '1' MONTH)) AS t(month_date)
),

recession AS (
    SELECT observation_date AS month_date, value AS recession_value
    FROM {{ ref('stg_fred_observations') }}
    WHERE measure = 'recession_indicator'
)

SELECT
    m.month_date,
    year(m.month_date)    AS year,
    quarter(m.month_date) AS quarter,
    month(m.month_date)   AS month_number,
    COALESCE(r.recession_value = 1, false) AS is_recession
FROM months m
LEFT JOIN recession r ON m.month_date = r.month_date