# Phase 1 · Business requirements

A regional pricing analyst needs to decide which industrial parts to review first. Management needs a consistent revenue and margin baseline before testing price changes. A data engineer needs a repeatable extract with clear keys, dates, and units.

## Decisions and acceptance evidence

| Question | Required behavior | How to check |
| --- | --- | --- |
| Where did we sell below cost? | Count loss-making transactions and rank gross loss by category and region. Preserve these sales in total revenue. | Report table and SQL query 2 |
| What changed by market? | Slice monthly sales by year, region and category using the cost and list price effective at sale. | Report and SQL query 3 |
| Are prices above the market? | Compare the realized basket with two competitors on identical quantities. | SQL query 4 |
| Can we reconcile the pipeline? | Match order count, units, revenue, gross profit and discount against transaction detail. Check every inventory balance and opening carryover. | Run verify and inspect quality.json |
| Can another engineer reproduce the sample? | Generate exactly one million orders, 120 SKUs, 5,000 customers, 5 regions and 36 monthly periods from seed 42. Keep writes out of existing output directories. | Run build and tests |
| Can the dataset support a forecasting exercise? | Preserve zero-demand months, provide an example with lagged features and reserve an empty predictions table. | SQL query 5 and schema |

## Decision rules

- A below-cost sale has a net unit price strictly below the SKU's regional cost that month. A review flag does not change the transaction or imply an error.
- Use the largest total gross loss to prioritize investigation. Look at counts and units before generalizing from a small group. Check promotions and customer segment before suggesting any policy change.
- Reject a build on failed checks. The generator validates a temporary database before publishing the output directory. Verification opens the saved database read-only and compares the checks with its baseline. This is a data quality check, not a cryptographic audit.
- This prototype excludes FX conversion, taxes, freight, returns, rebates and stockout-driven lost sales. It assumes one SKU per transaction and uses an illustrative cost basis. Margin excludes overhead.

## Later work

For the cloud pipeline, load the compressed CSV files into a versioned batch, retain the raw files, and write typed Parquet partitions for the large dated tables. Validate record counts and cent totals against this baseline before publishing a batch. Consider Glue and Athena for the curated dataset.

For a first SageMaker experiment, use 2023–2024 for training, January–June 2025 for validation and July–December 2025 for a held-out rolling monthly test. Compare against seasonal naive forecasts. Only use prices and offers known at forecast time. Exclude realized price, same-month stock receipts, closing inventory and sales from contemporaneous predictors. Bedrock can later summarize approved aggregates with traceable query results. No cloud integration is implemented in this phase.
