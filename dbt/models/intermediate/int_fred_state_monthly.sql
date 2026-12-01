-- FRED reshaped to one row per state per month, with every indicator as a column.
-- Step 1) put every FRED series on a monthly schedule

-- Expected blanks are October 2025 (BLS reports canceled during the government shutdown)
-- and the most recent months of 2026 (not yet published). Loans use 2004-2022 only.
WITH fred_monthly AS (
    -- change every value to monthly (weekly values are averaged)
    SELECT
        geo_level,
        state_code,
        measure,
        date_trunc('month', observation_date) AS month_date,
        AVG(value) AS value
    FROM {{ ref('stg_fred_observations') }}
    WHERE frequency IN ('monthly', 'weekly')
    GROUP BY geo_level, state_code, measure, date_trunc('month', observation_date)

    UNION ALL
    -- This copies each quarterly value to each of the 3 months of its quarter
    SELECT
        geo_level,
        state_code,
        measure,
        date_add('month', months_ahead, observation_date) AS month_date,
        value
    FROM {{ ref('stg_fred_observations') }}
    CROSS JOIN UNNEST(ARRAY[0, 1, 2]) AS t(months_ahead)
    WHERE frequency = 'quarterly'
),

states AS (
    SELECT DISTINCT state_code FROM fred_monthly WHERE geo_level = 'state'
)

-- Step 2) one row per state per month, each measure in its own column.
-- Each state gets its own state values plus the national values for that month.
SELECT
    s.state_code,
    f.month_date,
    AVG(CASE WHEN f.geo_level = 'state'    AND f.measure = 'unemployment_rate' THEN f.value END) AS state_unemployment_rate,
    AVG(CASE WHEN f.geo_level = 'state'    AND f.measure = 'house_price_index' THEN f.value END) AS state_house_price_index,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'unemployment_rate' THEN f.value END) AS national_unemployment_rate,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'mortgage_rate_30y' THEN f.value END) AS mortgage_rate_30y,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'cpi'               THEN f.value END) AS consumer_price_index,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'fed_funds_rate'    THEN f.value END) AS fed_funds_rate,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'house_price_index' THEN f.value END) AS national_house_price_index,
    AVG(CASE WHEN f.geo_level = 'national' AND f.measure = 'real_gdp'          THEN f.value END) AS real_gdp
FROM states s
JOIN fred_monthly f
  ON f.state_code = s.state_code
  OR f.geo_level = 'national'
GROUP BY s.state_code, f.month_date