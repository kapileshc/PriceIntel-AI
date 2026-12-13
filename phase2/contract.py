"""Batch schemas and reconciliation shared by Glue, Athena, and the local check."""

from itertools import islice

SCHEMAS = {
    "regions": "region:string name:string",
    "products": "sku:string category:string product_name:string unit_cost_cents:bigint base_price_cents:bigint",
    "customers": "customer_id:bigint region:string segment:string",
    "pricing_history": "sku:string region:string month:date list_cents:bigint cost_cents:bigint promotion:int",
    "competitors": "competitor_id:string name:string",
    "competitor_prices": "sku:string region:string month:date competitor_id:string offer_cents:bigint",
    "sales": "transaction_id:bigint sale_date:date sku:string region:string customer_id:bigint "
             "quantity:bigint selling_price_cents:bigint month:date",
    "inventory": "sku:string region:string month:date opening_units:bigint receipts:bigint closing_units:bigint",
    "predictions": "model_version:string sku:string region:string as_of:date target_month:date forecast_units:double",
}
PARTITIONS = "sale_year:int sale_month:int"
CURATED = {
    **SCHEMAS,
    "sales": SCHEMAS["sales"] + " category:string segment:string promotion:int list_cents:bigint "
             "cost_cents:bigint revenue_cents:bigint gross_profit_cents:bigint discount_cents:bigint",
    "monthly_pricing": SCHEMAS["pricing_history"] +
    " category:string market_cents:decimal(20,4) opening_units:bigint receipts:bigint closing_units:bigint "
    "transactions:bigint units:bigint revenue_cents:bigint gross_profit_cents:bigint discount_cents:bigint "
    "realized_cents:double",
}
OFFER = "sku, region, month"
MEASURES = ("transactions", "units", "revenue_cents", "gross_profit_cents", "discount_cents")
FACT_TOTALS = """
    count(*) AS transactions, CAST(coalesce(sum(quantity), 0) AS BIGINT) AS units,
    CAST(coalesce(sum(revenue_cents), 0) AS BIGINT) AS revenue_cents,
    CAST(coalesce(sum(gross_profit_cents), 0) AS BIGINT) AS gross_profit_cents,
    CAST(coalesce(sum(discount_cents), 0) AS BIGINT) AS discount_cents
"""
SLICE_TOTALS = f"""
    {FACT_TOTALS}, count(CASE WHEN selling_price_cents < cost_cents THEN 1 END) AS below_cost_orders
"""
DETAIL = """
    SELECT s.*, p.category, c.segment, h.promotion, h.list_cents, h.cost_cents,
           s.quantity * s.selling_price_cents AS revenue_cents,
           s.quantity * (s.selling_price_cents - h.cost_cents) AS gross_profit_cents,
           s.quantity * (h.list_cents - s.selling_price_cents) AS discount_cents,
           CAST(EXTRACT(YEAR FROM s.sale_date) AS INT) AS sale_year,
           CAST(EXTRACT(MONTH FROM s.sale_date) AS INT) AS sale_month
    FROM sales s
    JOIN pricing_history h ON s.sku = h.sku AND s.region = h.region AND s.month = h.month
    JOIN products p ON s.sku = p.sku
    JOIN customers c ON s.customer_id = c.customer_id AND s.region = c.region
"""
MONTHLY = f"""
    WITH sold AS (
        SELECT {OFFER}, {FACT_TOTALS} FROM sale_fact GROUP BY {OFFER}
    ), quotes AS (
        SELECT {OFFER}, CAST(avg(CAST(offer_cents AS DECIMAL(20,4))) AS DECIMAL(20,4)) AS market_cents
        FROM competitor_prices GROUP BY {OFFER}
    )
    SELECT h.*, p.category, q.market_cents, i.opening_units, i.receipts, i.closing_units,
           {", ".join(f"coalesce(s.{name}, 0) AS {name}" for name in MEASURES)},
           CAST(s.revenue_cents AS DOUBLE) / nullif(s.units, 0) AS realized_cents
    FROM pricing_history h
    JOIN products p ON h.sku = p.sku
    JOIN inventory i ON h.sku = i.sku AND h.region = i.region AND h.month = i.month
    JOIN quotes q ON h.sku = q.sku AND h.region = q.region AND h.month = q.month
    LEFT JOIN sold s ON h.sku = s.sku AND h.region = s.region AND h.month = s.month
"""
KEYS = {
    "regions": ["region", "name"],
    "products": ["sku", "product_name"],
    "customers": ["customer_id"],
    "pricing_history": [OFFER],
    "competitors": ["competitor_id", "name"],
    "competitor_prices": [OFFER + ", competitor_id"],
    "sales": ["transaction_id"],
    "inventory": [OFFER],
    "predictions": ["model_version, sku, region, as_of, target_month"],
    "monthly_pricing": [OFFER],
}
FOREIGN_KEYS = {
    "customers": {"regions": "region"},
    "pricing_history": {"products": "sku", "regions": "region"},
    "competitor_prices": {"pricing_history": OFFER, "competitors": "competitor_id"},
    "sales": {"customers": "customer_id, region", "pricing_history": OFFER},
    "inventory": {"pricing_history": OFFER},
    "predictions": {"products": "sku", "regions": "region"},
}
RULES = {
    "products": "unit_cost_cents <= 0 OR base_price_cents <= unit_cost_cents",
    "customers": "segment NOT IN ('Dealer', 'Fleet', 'Independent')",
    "pricing_history": "EXTRACT(DAY FROM month) <> 1 OR list_cents <= 0 OR cost_cents <= 0 OR promotion NOT IN (0, 1)",
    "competitor_prices": "offer_cents <= 0",
    "sales": "quantity <= 0 OR selling_price_cents <= 0 OR EXTRACT(DAY FROM month) <> 1 "
             "OR EXTRACT(YEAR FROM month) <> EXTRACT(YEAR FROM sale_date) "
             "OR EXTRACT(MONTH FROM month) <> EXTRACT(MONTH FROM sale_date)",
    "inventory": "opening_units < 0 OR receipts < 0 OR closing_units < 0",
    "predictions": "EXTRACT(DAY FROM target_month) <> 1 OR as_of >= target_month OR forecast_units < 0",
}


def fields(schema):
    return [tuple(field.split(":")) for field in schema.split()]


def source_checks(expected):
    """Each statement returns a single number. Batch counts come from the manifest."""
    for table, schema in SCHEMAS.items():
        columns = [name for name, _ in fields(schema)]
        invalid = " OR ".join([f"{name} IS NULL" for name in columns] +
                              ([RULES[table]] if table in RULES else []))
        yield f"{table}_count", f"SELECT count(*) FROM {table}", expected[table]
        yield f"{table}_invalid", f"SELECT count(*) FROM {table} WHERE {invalid}", 0
        for i, key in enumerate(KEYS[table]):
            yield f"{table}_key_{i}", (
                f"SELECT count(*) FROM (SELECT {key} FROM {table} GROUP BY {key} HAVING count(*) > 1) d"
            ), 0
        for parent, key in FOREIGN_KEYS.get(table, {}).items():
            match = " AND ".join(f"c.{name} = p.{name}" for name in key.split(", "))
            yield f"{table}_orphan_{parent}", (
                f"SELECT count(*) FROM {table} c WHERE NOT EXISTS (SELECT 1 FROM {parent} p WHERE {match})"
            ), 0
    yield "quote_coverage", f"""
        WITH counts AS (SELECT {OFFER}, count(*) AS quotes FROM competitor_prices GROUP BY {OFFER})
        SELECT count(*) FROM pricing_history h LEFT JOIN counts q
            ON h.sku = q.sku AND h.region = q.region AND h.month = q.month
        WHERE coalesce(q.quotes, 0) <> {expected['competitors']}
    """, 0
    yield "stock_continuity", """
        SELECT count(*) FROM (
            SELECT opening_units, lag(closing_units, 1, 50) OVER
                (PARTITION BY sku, region ORDER BY month) AS prior
            FROM inventory
        ) i WHERE opening_units <> prior
    """, expected["inventory_discontinuities"]
    months = ", ".join(f"DATE '{month}'" for month in expected["calendar"])
    regions = ", ".join(f"'{region}'" for region in expected["markets"])
    yield "calendar_count", "SELECT count(DISTINCT month) FROM pricing_history", len(expected["calendar"])
    yield "calendar_values", f"SELECT count(*) FROM pricing_history WHERE month NOT IN ({months})", 0
    yield "market_values", f"SELECT count(*) FROM regions WHERE region NOT IN ({regions})", 0


def curated_checks(expected):
    yield "monthly_rows", "SELECT count(*) FROM monthly_pricing", expected["monthly_rows"]
    yield "monthly_keys", f"""
        SELECT count(*) FROM (SELECT {OFFER} FROM monthly_pricing
        GROUP BY {OFFER} HAVING count(*) > 1) d
    """, 0
    yield "stock_balance", """
        SELECT count(*) FROM monthly_pricing
        WHERE opening_units + receipts - units <> closing_units
           OR opening_units IS NULL OR receipts IS NULL OR units IS NULL OR closing_units IS NULL
    """, expected["stock_imbalances"]
    yield "market_price", """
        SELECT count(*) FROM monthly_pricing WHERE market_cents <= 0 OR market_cents IS NULL
    """, expected["invalid_quotes"]
    yield "sales_values", """
        SELECT count(*) FROM sales WHERE selling_price_cents > list_cents
           OR list_cents IS NULL OR cost_cents IS NULL OR category IS NULL OR segment IS NULL
           OR sale_year IS NULL OR sale_month IS NULL
           OR sale_year <> EXTRACT(YEAR FROM sale_date) OR sale_month <> EXTRACT(MONTH FROM sale_date)
           OR revenue_cents IS NULL OR revenue_cents <> quantity * selling_price_cents
           OR gross_profit_cents IS NULL OR gross_profit_cents <> quantity * (selling_price_cents - cost_cents)
           OR discount_cents IS NULL OR discount_cents <> quantity * (list_cents - selling_price_cents)
    """, expected["invalid_sales"]
    # Compare at the reporting grain as well as globally. Drive the grid from pricing history.
    yield "monthly_reconciliation", f"""
        WITH sold AS (SELECT {OFFER}, {FACT_TOTALS} FROM sales GROUP BY {OFFER})
        SELECT count(*) FROM pricing_history h
        FULL OUTER JOIN monthly_pricing m ON h.sku = m.sku AND h.region = m.region AND h.month = m.month
        LEFT JOIN sold s ON h.sku = s.sku AND h.region = s.region AND h.month = s.month
        WHERE h.sku IS NULL OR m.sku IS NULL
           OR {" OR ".join(f"m.{name} IS NULL OR m.{name} <> coalesce(s.{name}, 0)" for name in MEASURES)}
           OR (m.units = 0 AND m.realized_cents IS NOT NULL)
           OR (m.units > 0 AND m.realized_cents IS NULL)
    """, 0


def audit(queries, one_row):
    """Group scalar checks to keep plans and result sets small."""
    queries = iter(queries)
    observed = {}
    while checks := list(islice(queries, 10)):
        sql = "SELECT " + ", ".join(f"({query}) AS {name}" for name, query, _ in checks)
        results = dict(zip((name for name, _, _ in checks), one_row(sql), strict=True))
        compare(results, {name: expected for name, _, expected in checks})
        observed.update(results)
    return observed


def compare(observed, expected):
    differences = [f"{key}: expected {value!r}, got {observed.get(key)!r}"
                   for key, value in expected.items() if observed.get(key) != value]
    if differences:
        raise ValueError("Validation failed: " + "; ".join(differences))


def reconcile(manifest, one_row):
    expected = manifest["expected"]
    checks = audit(curated_checks(expected), one_row)
    totals = {name: expected[f"reconciled_{name}"] for name in MEASURES}
    fact = dict(zip(MEASURES, one_row(f"SELECT {FACT_TOTALS} FROM sales"), strict=True))
    sums = ", ".join(f"coalesce(sum({name}), 0)" for name in MEASURES)
    monthly = dict(zip(MEASURES, one_row(f"SELECT {sums} FROM monthly_pricing"), strict=True))
    compare(fact, totals)
    compare(monthly, totals)
    slice_names = ("transactions", "units", "revenue_cents", "gross_profit_cents", "discount_cents", "below_cost_orders")
    dashboard = dict(zip(slice_names, one_row(f"""
        SELECT {SLICE_TOTALS} FROM sales
        WHERE region = 'IN' AND category = 'Hydraulics' AND sale_year = 2025
    """), strict=True))
    compare(dashboard, manifest["sqlite_slice"])
    return {"checks": checks, "fact": fact, "monthly": monthly, "india_hydraulics_2025": dashboard}
