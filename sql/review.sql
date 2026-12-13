-- 1. Reconcile the reporting totals. Use ratios of sums across SKUs.
SELECT sum(transactions) AS orders, sum(units) AS units,
       sum(revenue_cents)/100.0 AS revenue_usd,
       sum(gross_profit_cents)/100.0 AS gross_profit_usd,
       round(100.0*sum(gross_profit_cents)/nullif(sum(revenue_cents),0),2) AS margin_pct,
       round(100.0*sum(discount_cents)/nullif(sum(discount_cents+revenue_cents),0),2) AS discount_pct
FROM monthly_pricing;

-- 2. Where should a pricing analyst investigate exceptional concessions?
SELECT category, region, count(*) AS below_cost_orders,
       -sum(gross_profit_cents)/100.0 AS loss_usd
FROM sale_detail WHERE selling_price_cents < cost_cents
GROUP BY category,region ORDER BY loss_usd DESC LIMIT 10;

-- 3. Audit the India / Hydraulics / 2025 dashboard slice.
SELECT count(*) AS orders,sum(quantity) AS units,sum(revenue_cents)/100.0 AS revenue_usd,
       round(100.0*sum(gross_profit_cents)/sum(revenue_cents),1) AS margin_pct,
       sum(selling_price_cents<cost_cents) AS below_cost_orders
FROM sale_detail
WHERE region='IN' AND category='Hydraulics' AND sale_date BETWEEN '2025-01-01' AND '2025-12-31';

-- 4. Compare actual prices with the same basket at the competitor midpoint.
SELECT category, round(100.0*(sum(revenue_cents)/nullif(sum(units*market_cents),0)-1),2) AS gap_pct
FROM monthly_pricing GROUP BY category ORDER BY gap_pct;

-- 5. A future forecasting input. Only lagged sales and inventory are used.
WITH features AS (
  SELECT sku, region, month, list_cents, promotion, market_cents,
         lag(units) OVER w AS prior_units,
         lag(closing_units) OVER w AS prior_inventory,
         units AS target_units
  FROM monthly_pricing
  WINDOW w AS (PARTITION BY sku,region ORDER BY month)
)
SELECT * FROM features WHERE prior_units IS NOT NULL ORDER BY month,sku,region LIMIT 10;
