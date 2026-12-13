"""Fail closed when source data or aggregated results disagree."""
from .generate import FAMILIES, MONTHS, PER_FAMILY, PER_REGION, REGIONS

PRODUCTS = len(FAMILIES)*PER_FAMILY
CELLS = PRODUCTS*len(REGIONS)*len(MONTHS)


def validate(db, expected_sales):
    checks = {}

    def check(name, actual, expected=0):
        if actual != expected:
            raise ValueError(f'{name}: expected {expected!r}, got {actual!r}')
        checks[name] = actual

    def scalar(sql):
        return db.execute(sql).fetchone()[0]

    check('integrity', scalar('PRAGMA integrity_check'), 'ok')
    check('foreign_key_errors', scalar('SELECT count(*) FROM pragma_foreign_key_check'))
    tables = dict(products=PRODUCTS, customers=len(REGIONS)*PER_REGION, regions=len(REGIONS),
                  pricing_history=CELLS, sales=expected_sales, inventory=CELLS,
                  competitors=2, competitor_prices=CELLS*2, predictions=0)
    for table, size in tables.items():
        check(table, scalar(f'SELECT count(*) FROM {table}'), size)
    check('calendar', [r[0] for r in db.execute(
        'SELECT DISTINCT month FROM pricing_history ORDER BY month')], MONTHS)
    check('markets', sorted(r[0] for r in db.execute('SELECT region FROM regions')), sorted(REGIONS))
    check('invalid_sales', scalar("""
        SELECT count(*) FROM sales s JOIN pricing_history h USING(sku,region,month)
        WHERE typeof(quantity)!='integer' OR typeof(selling_price_cents)!='integer'
           OR quantity <= 0 OR selling_price_cents NOT BETWEEN 1 AND list_cents
           OR date(sale_date,'+0 days') IS NOT sale_date"""))
    check('inventory_discontinuities', scalar("""
        SELECT count(*) FROM (
          SELECT opening_units,lag(closing_units,1,50) OVER
          (PARTITION BY sku,region ORDER BY month) AS prior FROM inventory
        ) WHERE opening_units != prior"""))
    # Materialize the aggregate once for repeated reconciliations and reporting.
    db.execute('DROP TABLE IF EXISTS temp.summary')
    db.execute('CREATE TEMP TABLE summary AS SELECT * FROM monthly_pricing')
    check('monthly_rows', scalar('SELECT count(*) FROM summary'), CELLS)
    check('stock_imbalances', scalar("""
        SELECT count(*) FROM summary WHERE opening_units+receipts-units != closing_units"""))
    check('invalid_quotes', scalar('SELECT count(*) FROM summary WHERE market_cents <= 0'))
    detail = db.execute("""
        SELECT count(*),sum(quantity),sum(quantity*selling_price_cents),
               sum(quantity*(selling_price_cents-h.cost_cents)),
               sum(quantity*(h.list_cents-selling_price_cents))
        FROM sales s JOIN pricing_history h USING(sku,region,month)
    """).fetchone()
    aggregate = db.execute("""
        SELECT sum(transactions),sum(units),sum(revenue_cents),sum(gross_profit_cents),
               sum(discount_cents) FROM summary
    """).fetchone()
    for name, actual, expected in zip(('transactions','units','revenue_cents',
                                      'gross_profit_cents','discount_cents'),aggregate,detail):
        check('reconciled_'+name,actual,expected)
    return checks
