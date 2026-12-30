
-- Query 1: Branch Credit Risk (NPL Ratio), CASA Share & Loan-to-Deposit Ratio (LDR) with Window Ranking
WITH branch_metrics AS (
    SELECT
        b.branch_code,
        b.branch_name,
        b.region,
        SUM(CASE WHEN p.product_category = 'Credit' THEN f.balance_vnd ELSE 0 END) AS total_loan_vnd,
        SUM(CASE WHEN p.product_category = 'Credit' AND f.is_npl_flag = 1 THEN f.balance_vnd ELSE 0 END) AS npl_loan_vnd,
        SUM(CASE WHEN p.product_category = 'Deposit' THEN f.balance_vnd ELSE 0 END) AS total_deposit_vnd,
        SUM(CASE WHEN p.is_casa = 1 THEN f.balance_vnd ELSE 0 END) AS casa_deposit_vnd
    FROM fact_banking_accounts f
    JOIN dim_branch b ON f.branch_code = b.branch_code
    JOIN dim_product p ON f.product_code = p.product_code
    GROUP BY b.branch_code, b.branch_name, b.region
)
SELECT
    branch_code,
    branch_name,
    region,
    ROUND(total_loan_vnd / 1e9, 2) AS loan_portfolio_bn_vnd,
    ROUND(total_deposit_vnd / 1e9, 2) AS deposit_portfolio_bn_vnd,
    ROUND(npl_loan_vnd * 100.0 / NULLIF(total_loan_vnd, 0), 2) AS npl_ratio_pct,
    ROUND(casa_deposit_vnd * 100.0 / NULLIF(total_deposit_vnd, 0), 2) AS casa_ratio_pct,
    ROUND(total_loan_vnd * 100.0 / NULLIF(total_deposit_vnd, 0), 2) AS ldr_pct,
    DENSE_RANK() OVER (ORDER BY (npl_loan_vnd * 1.0 / NULLIF(total_loan_vnd, 0)) DESC) AS risk_rank
FROM branch_metrics
ORDER BY risk_rank ASC;


-- Query 2: Monthly Net Interest & Fee Income Trend with LAG() Month-over-Month Variance
WITH monthly_rev AS (
    SELECT
        d.year_month,
        SUM(f.interest_income_vnd) AS interest_rev_vnd,
        SUM(f.fee_income_vnd) AS fee_rev_vnd,
        SUM(f.interest_income_vnd + f.fee_income_vnd) AS total_operating_inc_vnd
    FROM fact_banking_accounts f
    JOIN dim_date d ON f.date_key = d.date_key
    GROUP BY d.year_month
)
SELECT
    year_month,
    ROUND(interest_rev_vnd / 1e6, 2) AS interest_inc_mn_vnd,
    ROUND(fee_rev_vnd / 1e6, 2) AS fee_inc_mn_vnd,
    ROUND(total_operating_inc_vnd / 1e6, 2) AS total_inc_mn_vnd,
    ROUND(
        (total_operating_inc_vnd - LAG(total_operating_inc_vnd) OVER (ORDER BY year_month))
        * 100.0 / NULLIF(LAG(total_operating_inc_vnd) OVER (ORDER BY year_month), 0),
        2
    ) AS mom_growth_pct
FROM monthly_rev
ORDER BY year_month;


-- Query 3: Loan Portfolio Breakdown by SBV 5-Group Credit Classification (Circular 31/2024)
SELECT
    f.sbv_loan_group,
    COUNT(f.account_id) AS loan_accounts,
    ROUND(SUM(f.balance_vnd) / 1e9, 2) AS exposure_bn_vnd,
    ROUND(
        SUM(f.balance_vnd) * 100.0 / SUM(SUM(f.balance_vnd)) OVER (),
        2
    ) AS portfolio_share_pct
FROM fact_banking_accounts f
JOIN dim_product p ON f.product_code = p.product_code
WHERE p.product_category = 'Credit'
GROUP BY f.sbv_loan_group
ORDER BY f.sbv_loan_group;
