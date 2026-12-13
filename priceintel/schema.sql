PRAGMA foreign_keys = ON;

CREATE TABLE regions (
    region TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE
) WITHOUT ROWID;
CREATE TABLE products (
    sku TEXT PRIMARY KEY, category TEXT NOT NULL, product_name TEXT NOT NULL UNIQUE,
    unit_cost_cents INTEGER NOT NULL CHECK(unit_cost_cents > 0),
    base_price_cents INTEGER NOT NULL CHECK(base_price_cents > unit_cost_cents)
) WITHOUT ROWID;
CREATE TABLE customers (
    customer_id INTEGER PRIMARY KEY,
    region TEXT NOT NULL REFERENCES regions(region),
    segment TEXT NOT NULL CHECK(segment IN ('Dealer','Fleet','Independent')),
    UNIQUE(customer_id,region)
);
CREATE TABLE pricing_history (
    sku TEXT NOT NULL REFERENCES products(sku),
    region TEXT NOT NULL REFERENCES regions(region),
    month TEXT NOT NULL CHECK(date(month,'start of month') IS month),
    list_cents INTEGER NOT NULL CHECK(list_cents > 0),
    cost_cents INTEGER NOT NULL CHECK(cost_cents > 0),
    promotion INTEGER NOT NULL CHECK(promotion IN (0,1)),
    PRIMARY KEY(sku,region,month)
) WITHOUT ROWID;
CREATE TABLE competitors (
    competitor_id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE
) WITHOUT ROWID;
CREATE TABLE competitor_prices (
    sku TEXT NOT NULL, region TEXT NOT NULL, month TEXT NOT NULL,
    competitor_id TEXT NOT NULL REFERENCES competitors(competitor_id),
    offer_cents INTEGER NOT NULL CHECK(offer_cents > 0),
    PRIMARY KEY(sku,region,month,competitor_id),
    FOREIGN KEY(sku,region,month) REFERENCES pricing_history
) WITHOUT ROWID;
CREATE TABLE sales (
    transaction_id INTEGER PRIMARY KEY,
    sale_date TEXT NOT NULL CHECK(date(sale_date,'+0 days') IS sale_date),
    sku TEXT NOT NULL, region TEXT NOT NULL, customer_id INTEGER NOT NULL,
    quantity INTEGER NOT NULL CHECK(quantity > 0),
    selling_price_cents INTEGER NOT NULL CHECK(selling_price_cents > 0),
    month TEXT GENERATED ALWAYS AS (substr(sale_date,1,7)||'-01') VIRTUAL,
    FOREIGN KEY(customer_id,region) REFERENCES customers(customer_id,region),
    FOREIGN KEY(sku,region,month) REFERENCES pricing_history
);
CREATE TABLE inventory (
    sku TEXT NOT NULL, region TEXT NOT NULL, month TEXT NOT NULL,
    opening_units INTEGER NOT NULL CHECK(opening_units >= 0),
    receipts INTEGER NOT NULL CHECK(receipts >= 0),
    closing_units INTEGER NOT NULL CHECK(closing_units >= 0),
    PRIMARY KEY(sku,region,month),
    FOREIGN KEY(sku,region,month) REFERENCES pricing_history
) WITHOUT ROWID;

-- Reserved for future model outputs. There are no simulated predictions.
CREATE TABLE predictions (
    model_version TEXT NOT NULL, sku TEXT NOT NULL REFERENCES products(sku),
    region TEXT NOT NULL REFERENCES regions(region),
    as_of TEXT NOT NULL CHECK(date(as_of,'+0 days') IS as_of),
    target_month TEXT NOT NULL CHECK(date(target_month,'start of month') IS target_month),
    forecast_units REAL NOT NULL CHECK(forecast_units >= 0),
    CHECK(as_of < target_month),
    PRIMARY KEY(model_version,sku,region,as_of,target_month)
) WITHOUT ROWID;

CREATE VIEW sale_detail AS
SELECT s.*, p.category, c.segment, h.promotion, h.list_cents, h.cost_cents,
       quantity*selling_price_cents AS revenue_cents,
       quantity*(selling_price_cents-cost_cents) AS gross_profit_cents,
       quantity*(list_cents-selling_price_cents) AS discount_cents
FROM sales s JOIN pricing_history h USING(sku,region,month)
JOIN products p USING(sku) JOIN customers c USING(customer_id,region);

-- Aggregate quotes before joining. Joining raw quotes directly doubles sales.
CREATE VIEW monthly_pricing AS
WITH sold AS (
 SELECT sku,region,month,count(*) AS transactions,sum(quantity) AS units,
        sum(quantity*selling_price_cents) AS revenue_cents
 FROM sales GROUP BY sku,region,month
), quotes AS (
 SELECT sku,region,month,avg(offer_cents) AS market_cents
 FROM competitor_prices GROUP BY sku,region,month
)
SELECT h.*, p.category, q.market_cents, i.opening_units,i.receipts,i.closing_units,
       coalesce(s.transactions,0) AS transactions, coalesce(s.units,0) AS units,
       coalesce(s.revenue_cents,0) AS revenue_cents,
       coalesce(s.revenue_cents - s.units*h.cost_cents,0) AS gross_profit_cents,
       coalesce(s.units*h.list_cents - s.revenue_cents,0) AS discount_cents,
       1.0*s.revenue_cents/s.units AS realized_cents
FROM pricing_history h JOIN products p USING(sku)
JOIN inventory i USING(sku,region,month) JOIN quotes q USING(sku,region,month)
LEFT JOIN sold s USING(sku,region,month);
