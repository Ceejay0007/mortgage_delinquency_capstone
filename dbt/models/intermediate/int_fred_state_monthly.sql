-- FRED reshaped to one row per state per month, with every indicator as a column.
-- The month list comes from dim_date, so every state has a row for every month.
-- Expected blanks are October 2025 (BLS reports canceled during the government shutdown)
-- and months not yet published in 2026. Loans use 2004-2022 only.

-- Step 1) put every FRED series on a monthly schedule
WITH fred_monthly AS (

    -- Monthly series generate one value per month (weekly values are averaged)
    SELECT geo_level, state_code, measure,
           date_trunc('month', observation_date) AS month_date,
           AVG(value) AS value
    FROM {{ ref('stg_fred_observations') }}
    WHERE frequency IN ('monthly', 'weekly')
    GROUP BY geo_level, state_code, measure, date_trunc('month', observation_date)

    UNION ALL

    -- Quarterly series copies to each month, the value of its quarter
    SELECT geo_level, state_code, measure,
           date_add('month', months_ahead, observation_date) AS month_date,
           value
    FROM {{ ref('stg_fred_observations') }}
    CROSS JOIN UNNEST(ARRAY[0, 1, 2]) AS t(months_ahead)
    WHERE frequency = 'quarterly'
),

-- Step 2) the grid, every state for every month in the calendar
grid AS (
    SELECT s.state_code, d.month_date
    FROM (SELECT DISTINCT state_code FROM fred_monthly WHERE geo_level = 'state') s
    CROSS JOIN {{ ref('dim_date') }} d
)

-- Step 3) fill the grid, each measure in its own column.
-- Each state gets its own state values plus the national values for that month.
SELECT
    g.state_code,
    g.month_date,
    AVG(CASE WHEN f.geo_level = 'state'    AND f.measure = 'unemployment_rate' THEN f.value END) AS state_unemployment_rate,
    AVG(CASE WHEN f.geo_level = 'state'    AND f.measure = 'house_price_index' THEN f.value END) AS state_house_price_index,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'unemployment_rate' THEN f.value END) AS national_unemployment_rate,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'mortgage_rate_30y' THEN f.value END) AS mortgage_rate_30y,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'cpi'               THEN f.value END) AS consumer_price_index,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'fed_funds_rate'    THEN f.value END) AS fed_funds_rate,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'house_price_index' THEN f.value END) AS national_house_price_index,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'real_gdp'          THEN f.value END) AS real_gdp
FROM grid g
LEFT JOIN fred_monthly f
  ON f.month_date = g.month_date
 AND (f.state_code = g.state_code OR f.geo_level = 'national')
GROUP BY g.state_code, g.month_date