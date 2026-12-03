-- One row per loan having every origination detail, plus the target and how the loan ended.

SELECT
    o.*,

    -- The month the loan was made (first payment is usually due 2 months after closing)
    date_add('month', -2, o.first_payment_date) AS origination_month,

    -- From int_loan_target
    t.is_delinquent,
    t.end_code,
    t.months_to_end,
    t.ever_forbearance,

    -- Flags for loans the models will leave out
    CASE WHEN o.property_state IN ('PR', 'GU', 'VI') THEN true ELSE false END AS is_territory,
    CASE WHEN t.end_code = '96' AND t.months_to_end < 24 AND t.is_delinquent = 0
         THEN true ELSE false END AS is_early_defect_exit

FROM {{ ref('stg_freddie_origination') }} o
JOIN {{ ref('int_loan_target') }} t
  ON o.loan_id = t.loan_id