-- One row per loan for modeling. All loan features at origination, the state economy
-- in the month before origination, the target, and the time window the loan belongs to.

SELECT
    -- Keys
    l.loan_id,
    l.vintage,
    l.property_state,
    l.origination_month,

    -- Time window for training and testing
    CASE WHEN l.vintage IN (2005, 2006)              THEN 'crisis_train'
         WHEN l.vintage IN (2007, 2008, 2009)        THEN 'crisis_test'
         WHEN l.vintage BETWEEN 2013 AND 2018        THEN 'covid_train'
         WHEN l.vintage IN (2019, 2020, 2021)        THEN 'covid_test'
         ELSE 'unused' END AS split,

    -- Loan features (known at origination)
    l.credit_score,
    l.orig_dti,
    l.orig_ltv,
    l.orig_cltv,
    l.mi_pct as mortgage_insurance_pct,
    l.orig_upb as loan_amount,
    l.orig_interest_rate,
    l.orig_loan_term,
    l.num_borrowers,
    l.num_units,
    l.first_time_homebuyer_flag,
    l.occupancy_status,
    l.loan_purpose,
    l.property_type,
    l.channel,

    -- Economic features (state economy in the month before origination)
    e.state_unemployment_rate,
    e.state_unemployment_change_12m,
    e.state_house_price_change_12m_pct,
    e.national_unemployment_rate,
    e.mortgage_rate_30y,
    l.orig_interest_rate - e.mortgage_rate_30y AS rate_spread,
    e.fed_funds_rate,
        e.inflation_12m_pct,
    e.real_gdp_growth_12m_pct,

    -- Stress test features (state economy change over the 24 months after origination)
    ROUND(post.state_unemployment_rate - e.state_unemployment_rate, 1)                AS post_unemployment_change_24m,
    ROUND((post.state_house_price_index / e.state_house_price_index - 1) * 100, 2)    AS post_house_price_change_24m_pct,

    -- Target and analysis columns
    l.is_delinquent,
    l.end_code,
    l.ever_forbearance

FROM {{ ref('dim_loan') }} l
JOIN {{ ref('dim_state_economy') }} e
  ON e.state_code = l.property_state
 AND e.month_date = date_add('month', -1, l.origination_month)

-- second join: the same state, 24 months after origination
LEFT JOIN {{ ref('dim_state_economy') }} post
  ON post.state_code = l.property_state
 AND post.month_date = date_add('month', 24, l.origination_month)

WHERE NOT l.is_territory
  AND NOT l.is_early_defect_exit
