-- Select the validated database recorded in published/v1/<batch-id>.json.

-- 1. Reconcile the monthly totals and calculate weighted margin and discount.
SELECT sum(transactions) AS orders, sum(units) AS units,
       sum(revenue_cents) AS revenue_cents, sum(gross_profit_cents) AS gross_profit_cents,
       sum(discount_cents) AS discount_cents,
       cast(sum(revenue_cents) AS decimal(20,2)) / 100 AS revenue_usd,
       cast(sum(gross_profit_cents) AS decimal(20,2)) / 100 AS gross_profit_usd,
       round(100.0 * cast(sum(gross_profit_cents) AS double) / nullif(sum(revenue_cents), 0), 2) AS margin_pct,
       round(100.0 * cast(sum(discount_cents) AS double) /
             nullif(sum(discount_cents + revenue_cents), 0), 2) AS discount_pct
FROM monthly_pricing;

-- 2. Find the largest below-cost losses by category and region.
SELECT category, region, count(*) AS below_cost_orders,
       -sum(gross_profit_cents) AS loss_cents,
       cast(-sum(gross_profit_cents) AS decimal(20,2)) / 100 AS loss_usd
FROM sales
WHERE selling_price_cents < cost_cents
GROUP BY category, region
ORDER BY loss_cents DESC, category, region
LIMIT 10;

-- 3. Audit India / Hydraulics / 2025 with a year partition filter.
SELECT count(*) AS orders, sum(quantity) AS units,
       sum(revenue_cents) AS revenue_cents,
       cast(sum(revenue_cents) AS decimal(20,2)) / 100 AS revenue_usd,
       round(100.0 * cast(sum(gross_profit_cents) AS double) / nullif(sum(revenue_cents), 0), 1) AS margin_pct,
       count(CASE WHEN selling_price_cents < cost_cents THEN 1 END) AS below_cost_orders
FROM sales
WHERE region = 'IN' AND category = 'Hydraulics' AND sale_year = 2025;

-- 4. Compare realized revenue with the same basket at the competitor midpoint.
SELECT category,
       round(100.0 * (cast(sum(revenue_cents) AS double) /
                      nullif(sum(units * market_cents), 0) - 1), 2) AS gap_pct
FROM monthly_pricing
GROUP BY category
ORDER BY gap_pct, category;

-- 5. Inspect lagged demand and inventory for a future forecast.
WITH features AS (
    SELECT sku, region, month, list_cents, promotion, market_cents,
           lag(units) OVER (PARTITION BY sku, region ORDER BY month) AS prior_units,
           lag(closing_units) OVER (PARTITION BY sku, region ORDER BY month) AS prior_inventory,
           units AS target_units
    FROM monthly_pricing
)
SELECT *
FROM features
WHERE prior_units IS NOT NULL
ORDER BY month, sku, region
LIMIT 10;
