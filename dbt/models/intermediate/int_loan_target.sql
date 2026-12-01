{{ config(materialized='table') }}

-- One row per loan, did it go seriously delinquent in its first 24 months,
-- how did it end, and was it ever in forbearance?

-- Step 1) label every monthly row with simple 1/0 flags
WITH monthly_flags AS (
    SELECT
        p.loan_id,
        o.vintage,
        p.zero_balance_code,

        -- How many months after the first payment this row is (0 = first payment month)
        date_diff('month', o.first_payment_date, p.period) AS months_since_first_payment,

        -- 1. if this month was a bad month, meaning 90+ days late, REO, or a foreclosure type ending
        CASE WHEN p.delinquency_months >= 3
               OR p.is_reo
               OR p.zero_balance_code IN ('02', '03', '09')
             THEN 1 ELSE 0 END AS is_bad_month,

        -- 1 if the loan was in a forbearance plan this month
        CASE WHEN p.borrower_assistance_plan = 'F' THEN 1 ELSE 0 END AS is_forbearance_month

    FROM {{ ref('stg_freddie_performance') }} p
    JOIN {{ ref('stg_freddie_origination') }} o
      ON p.loan_id = o.loan_id
)

-- Step 2) one row per loan
SELECT
    loan_id,
    vintage,

    -- first target is if any bad month happened in the first 24 months
        MAX(CASE WHEN months_since_first_payment BETWEEN 0 AND 23 THEN is_bad_month ELSE 0 END) AS is_delinquent,

    -- How the loan ended (null if still active), and how many months after first payment
    MAX(zero_balance_code) AS end_code,
    MAX(CASE WHEN zero_balance_code IS NOT NULL THEN months_since_first_payment END) AS months_to_end,

    -- if the loan was ever in forbearance
    MAX(is_forbearance_month) AS ever_forbearance

FROM monthly_flags
GROUP BY loan_id, vintage