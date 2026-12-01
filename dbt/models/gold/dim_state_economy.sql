-- One row per state per month. economic levels plus their change over the past 12 months.
-- The 12 month change is found by joining each month to the same state 12 months earlier.

WITH economy AS (
    SELECT * FROM {{ ref('int_fred_state_monthly') }}
)

SELECT
    cur.state_code,
    cur.month_date,

    -- Levels
    cur.state_unemployment_rate,
    cur.state_house_price_index,
    cur.national_unemployment_rate,
    cur.mortgage_rate_30y,
    cur.fed_funds_rate,

    -- Changes over the past 12 months
    ROUND(cur.state_unemployment_rate - prev.state_unemployment_rate, 1 )                         AS state_unemployment_change_12m,
    ROUND((cur.state_house_price_index / prev.state_house_price_index - 1) * 100, 2)      AS state_house_price_change_12m_pct,
    ROUND(cur.national_unemployment_rate - prev.national_unemployment_rate, 1 )                   AS national_unemployment_change_12m,
    ROUND((cur.national_house_price_index / prev.national_house_price_index - 1) * 100, 2) AS national_house_price_change_12m_pct,
    ROUND((cur.consumer_price_index / prev.consumer_price_index - 1) * 100, 2)           AS inflation_12m_pct,
    ROUND((cur.real_gdp / prev.real_gdp - 1) * 100, 2)                                   AS real_gdp_growth_12m_pct

FROM economy cur
LEFT JOIN economy prev
       ON prev.state_code = cur.state_code
      AND prev.month_date = date_add('month', -12, cur.month_date)