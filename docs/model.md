# Data model and measurement guide

The schema is in [schema.sql](../priceintel/schema.sql). Dates are ISO calendar dates. A month always uses the first day of that month. All input monetary fields are integer USD cents. The competitor midpoint can have half cents.

## Tables

| Table | One row represents | Key and important fields |
| --- | --- | --- |
| regions | One mutually exclusive sales territory | region, name. APAC excludes India. |
| products | One industrial part | sku, category, product_name, reference unit_cost_cents and base_price_cents |
| customers | One synthetic account | customer_id, region, segment. Segment is Dealer, Fleet or Independent. |
| pricing_history | One monthly offer | sku + region + month, list_cents, cost_cents, promotion flag |
| competitors | One fictional supplier | competitor_id, name |
| competitor_prices | One supplier quote per offer | sku + region + month + competitor_id, offer_cents |
| sales | One completed single-SKU transaction | transaction_id, sale_date, generated month, sku, region, customer_id, quantity, selling_price_cents |
| inventory | Monthly movements per offer | sku + region + month, opening_units, receipts, closing_units |
| predictions | One future demand estimate per model and cutoff | model_version + sku + region + as_of + target_month, forecast_units. Empty in this phase. |

Each customer belongs to one territory. A composite foreign key enforces the same territory on the sale. The sale date determines its price record. Historical analysis uses the monthly cost and list price, since catalog values are fixed reference amounts. Competitor quotes and inventory reference the same offer key.

## Analytical views

- **sale_detail** preserves one row per order and adds segment, category, effective pricing, revenue, gross profit and discount.
- **monthly_pricing** starts with all 21,600 offers. It aggregates the two quotes before joining sales. Months without sales have zero units and revenue, and a null realized price. Summing raw transactions after a direct join to both supplier quotes would double the totals.

## Measures

| Metric | Definition |
| --- | --- |
| Revenue | Sum of quantity × net selling price |
| Gross profit | Sum of quantity × (selling price − monthly unit cost) |
| Gross margin | Total gross profit / total revenue |
| Realized discount | (List value − revenue) / list value, using the monthly promotional list when applicable |
| Market basket | Sum of units × the arithmetic mean of both monthly competitor quotes |
| Price vs. market | Revenue / market basket − 1. A negative number means the realized price is lower. |
| Below-cost count | Number of transactions where unit selling price is less than monthly cost |
| Gross loss | Sum of the positive cost shortfall on those transactions only |
| Stock balance | Opening units + receipts − sold units = closing units. Next opening equals prior closing. |

In the summary CSV, orders and exceptions count transactions. Units count physical items. Revenue, profit, discount, benchmark and shortfall use cents. Calculate percentages after aggregating. The report displays a dash when a denominator is zero.

## Simulation and limits

The generator varies category, catalog cost, regional demand, seasonal volume, promotion status, trend and price sensitivity. Relative price affects the share of the fixed transaction total assigned to each offer. Cumulative rounding preserves that total. Transaction IDs follow generation order. Use sale_date for temporal splits.

Larger dealer and fleet purchases typically have higher concessions. A small random subset receives an extra 24 percentage points of discount to exercise margin review. Only some of these fall below cost. Inventory starts at 50 units per SKU and region. Receipts are simulated after observing demand to cover sales and a target buffer. They embed current sales and cannot serve as advance demand signals.

The generator creates known relationships for pipeline testing. Estimated elasticities or model performance on these records cannot establish real-world causal effects.
