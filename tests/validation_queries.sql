
USE commercial_pharma_db;

--=============================================================================
-- D-1: HCP total, current and expired record counts.
-- Expected after Day 2: Total=13, Current=11, Expired=2.
--=============================================================================
SELECT
    COUNT(*) AS total_rows,
    SUM(is_current = TRUE) AS current_rows,
    SUM(is_current = FALSE) AS expired_rows
FROM Dim_HCP;


--=============================================================================
-- D-2: HCP territory and current-status distribution.
--=============================================================================
SELECT
    hcp_id,
    territory_code,
    tier,
    is_current,
    COUNT(*) AS row_count
FROM Dim_HCP
GROUP BY
    hcp_id,
    territory_code,
    tier,
    is_current
ORDER BY hcp_id;


--=============================================================================
-- D-3: Expected zero rows - duplicate active HCP natural keys.
--=============================================================================
SELECT
    hcp_id,
    COUNT(*) AS active_versions
FROM Dim_HCP
WHERE is_current = TRUE
  AND hcp_id <> 'UNKNOWN'
GROUP BY hcp_id
HAVING COUNT(*) > 1;


--=============================================================================
-- D-4: HCP cleansing spot checks.
--=============================================================================
SELECT
    hcp_id,
    npi,
    full_name,
    specialty,
    clinic_city,
    territory_code,
    tier,
    email
FROM Dim_HCP
WHERE hcp_id IN ('HCP-001', 'HCP-002', 'HCP-004')
ORDER BY
    hcp_id,
    eff_start_date;


--=============================================================================
-- D-5: Expected zero rows - mandatory HCP fields must not be NULL or blank.
-- Email is optional and is intentionally excluded.
--=============================================================================
SELECT
    hcp_sk,
    hcp_id
FROM Dim_HCP
WHERE
       hcp_id IS NULL
    OR TRIM(hcp_id) = ''
    OR npi IS NULL
    OR TRIM(npi) = ''
    OR full_name IS NULL
    OR TRIM(full_name) = ''
    OR specialty IS NULL
    OR TRIM(specialty) = ''
    OR clinic_city IS NULL
    OR TRIM(clinic_city) = ''
    OR territory_code IS NULL
    OR TRIM(territory_code) = ''
    OR tier IS NULL
    OR TRIM(tier) = '';


--=============================================================================
-- P-1: Product dimension record count.
-- Expected after loading mentor Product CSV: 5 records.
--=============================================================================
SELECT
    COUNT(*) AS product_count
FROM Dim_Product;


--=============================================================================
-- P-2: Expected zero rows - Product mandatory fields and rebate validation.
--=============================================================================
SELECT
    product_sk,
    product_id
FROM Dim_Product
WHERE
       product_id IS NULL
    OR TRIM(product_id) = ''
    OR brand_name IS NULL
    OR TRIM(brand_name) = ''
    OR therapeutic_area IS NULL
    OR TRIM(therapeutic_area) = ''
    OR unit_price IS NULL
    OR unit_price <= 0
    OR rebate_pct IS NULL
    OR rebate_pct < 0
    OR rebate_pct > 100
    OR launch_date IS NULL
    OR launch_year IS NULL;


--=============================================================================
-- F-1: Net sales stratification.
--=============================================================================
SELECT
    CASE
        WHEN net_sales_amt < 1000 THEN '< 1K'
        WHEN net_sales_amt <= 3000 THEN '1K - 3K'
        ELSE '> 3K'
    END AS sales_band,
    COUNT(*) AS transaction_count,
    SUM(trx_qty) AS total_trx_qty,
    SUM(net_sales_amt) AS total_net_sales
FROM Fact_Rx_Sales
GROUP BY sales_band;


--=============================================================================
-- F-2: RX-1011 must resolve to unknown HCP key -1.
--=============================================================================
SELECT
    rx_id,
    hcp_sk
FROM Fact_Rx_Sales
WHERE rx_id = 'RX-1011';


--=============================================================================
-- F-2: RX-1009 must map to HCP-001 SOUTH-T3 / Platinum version.
--=============================================================================
SELECT
    f.rx_id,
    f.rx_date,
    h.hcp_sk,
    h.hcp_id,
    h.territory_code,
    h.tier
FROM Fact_Rx_Sales f
JOIN Dim_HCP h
    ON f.hcp_sk = h.hcp_sk
WHERE f.rx_id = 'RX-1009';


--=============================================================================
-- F-2: RX-1010 should map to HCP-009.
--=============================================================================
SELECT
    f.rx_id,
    f.rx_date,
    h.hcp_id,
    h.territory_code,
    h.tier
FROM Fact_Rx_Sales f
JOIN Dim_HCP h
    ON f.hcp_sk = h.hcp_sk
WHERE f.rx_id = 'RX-1010';


--=============================================================================
-- F-3: Expected zero rows - incorrect Fact Sales calculations.
-- Net Sales = Gross Sales - Discount.
-- NRX Percentage = (NRX Quantity / TRX Quantity) * 100.
--=============================================================================

SELECT
    rx_id,
    gross_sales_amt,
    discount_amt,
    net_sales_amt,
    nrx_pct
FROM Fact_Rx_Sales
WHERE
       ABS(net_sales_amt - (gross_sales_amt - discount_amt)) > 0.01
    OR ABS(nrx_pct - ((nrx_qty * 100.0) / trx_qty)) > 0.01;

--=============================================================================
-- F-4: Expected zero rows - unresolved fact foreign keys.
--=============================================================================
SELECT
    f.rx_id
FROM Fact_Rx_Sales f
LEFT JOIN Dim_HCP h
    ON f.hcp_sk = h.hcp_sk
LEFT JOIN Dim_Product p
    ON f.product_sk = p.product_sk
WHERE
       h.hcp_sk IS NULL
    OR p.product_sk IS NULL;